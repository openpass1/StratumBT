//! Explorer launches another process per document. Only the owner of the
//! profile lock may start a service or touch the download queue.
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, ensure};

pub fn argument(mut args: impl Iterator<Item = std::ffi::OsString>) -> Result<Option<PathBuf>> {
    let Some(arg) = args.next() else {
        return Ok(None);
    };
    ensure!(args.next().is_none(), "Откройте один файл .torrent за раз");
    let path = PathBuf::from(arg);
    let absolute = std::path::absolute(path)?;
    validate(&absolute)?;
    ensure!(absolute.is_file(), "Файл .torrent недоступен");
    Ok(Some(absolute))
}

fn validate(path: &Path) -> Result<()> {
    ensure!(
        path.is_absolute()
            && path
                .extension()
                .is_some_and(|s| s.eq_ignore_ascii_case("torrent")),
        "Для открытия нужен файл .torrent"
    );
    let text = path.to_str().context("Не удалось прочитать имя файла")?;
    ensure!(!text.contains('\0'), "Недопустимый путь");
    #[cfg(windows)]
    {
        use std::path::{Component, Prefix};
        let Some(Component::Prefix(prefix)) = path.components().next() else {
            anyhow::bail!("Укажите путь к локальному файлу");
        };
        ensure!(
            matches!(prefix.kind(), Prefix::Disk(_) | Prefix::VerbatimDisk(_))
                && !text[prefix.as_os_str().len()..].contains(':'),
            "Откройте локальный файл .torrent"
        );
    }
    Ok(())
}

#[cfg(windows)]
pub mod pipe;

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::OsString;

    #[test]
    fn only_a_single_existing_torrent_is_accepted() -> Result<()> {
        let home = tempfile::tempdir()?;
        let path = home.path().join("Тест с пробелами.ToRrEnT");
        let file = path.clone().into_os_string();
        let other = home.path().join("другой файл.txt");
        std::fs::write(&other, [])?;
        let parse = |args: Vec<OsString>| argument(args.into_iter());
        assert_eq!(parse(vec![])?, None);
        assert!(parse(vec![file.clone()]).is_err());
        std::fs::write(&path, [])?;
        assert_eq!(parse(vec![file.clone()])?, Some(path));
        assert!(parse(vec![other.into_os_string()]).is_err());
        assert!(parse(vec![file.clone(), file]).is_err());
        assert!(parse(vec!["magnet:?xt=invalid".into()]).is_err());
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn rejects_device_network_and_stream_paths() {
        for name in [
            r"\\.\pipe\file.torrent",
            r"\\host\share\file.torrent",
            r"\\?\UNC\host\share\file.torrent",
            r"C:\file:stream.torrent",
        ] {
            assert!(validate(Path::new(name)).is_err());
        }
    }
}
