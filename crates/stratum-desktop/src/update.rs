//! Release discovery is independent of the torrent session. Only an explicit
//! user action can download and install an asset for the current channel.
use std::{io::Write, time::Duration};

use anyhow::{Context, Result, ensure};
use reqwest::Client;
use semver::Version;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use stratum_core::UpdateChannel;

pub const VERSION: &str = env!("CARGO_PKG_VERSION");
const API: &str = "https://api.github.com/repos/openpass1/StratumBT/releases?per_page=100";
const DOWNLOADS: &str = "https://github.com/openpass1/StratumBT/releases/download";
const MAX_SIZE: u64 = 256 * 1024 * 1024;

#[derive(Deserialize)]
struct Release {
    tag_name: String,
    draft: bool,
    prerelease: bool,
    assets: Vec<Asset>,
}

#[derive(Deserialize)]
struct Asset {
    name: String,
    size: u64,
    digest: Option<String>,
}

#[derive(Debug, Clone)]
pub struct Update {
    pub version: Version,
    pub preview: bool,
    size: u64,
    digest: String,
}

fn select(releases: Vec<Release>, channel: UpdateChannel, current: &Version) -> Option<Update> {
    releases
        .into_iter()
        .filter_map(|release| {
            let version = Version::parse(release.tag_name.strip_prefix('v')?).ok()?;
            let preview = release.prerelease || !version.pre.is_empty();
            if release.draft
                || (channel == UpdateChannel::Stable && preview)
                || !version.build.is_empty()
                || version.cmp_precedence(current).is_le()
            {
                return None;
            }
            let asset = release
                .assets
                .into_iter()
                .find(|a| a.name == filename(&version))?;
            let digest = asset.digest?.strip_prefix("sha256:")?.to_ascii_lowercase();
            if digest.len() != 64
                || !digest.bytes().all(|c| c.is_ascii_hexdigit())
                || !(1..=MAX_SIZE).contains(&asset.size)
            {
                return None;
            }
            Some(Update {
                version,
                preview,
                size: asset.size,
                digest,
            })
        })
        .max_by(|a, b| a.version.cmp(&b.version))
}

fn filename(version: &Version) -> String {
    format!("StratumBiT-{version}-windows-x64.exe")
}

fn client() -> Result<Client> {
    Ok(Client::builder()
        .user_agent(concat!("StratumBiT/", env!("CARGO_PKG_VERSION")))
        .https_only(true)
        .connect_timeout(Duration::from_secs(10))
        .build()?)
}

pub async fn check(channel: UpdateChannel) -> Result<Option<Update>> {
    let releases = client()?
        .get(API)
        .timeout(Duration::from_secs(25))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    Ok(select(releases, channel, &Version::parse(VERSION)?))
}

impl Update {
    fn verify(&self, len: u64, hash: Sha256) -> Result<()> {
        ensure!(
            len == self.size && format!("{:x}", hash.finalize()) == self.digest,
            "Размер или SHA-256 не совпадает. Установка отменена"
        );
        Ok(())
    }

    pub async fn download(&self, mut progress: impl FnMut(u8)) -> Result<Package> {
        ensure!(
            cfg!(all(windows, target_arch = "x86_64")),
            "Требуется Windows x64"
        );
        // Construct this URL locally instead of trusting links in release notes.
        let url = format!("{DOWNLOADS}/v{}/{}", self.version, filename(&self.version));
        let mut response = client()?
            .get(url)
            .timeout(Duration::from_secs(300))
            .send()
            .await?
            .error_for_status()?;
        let mut file = tempfile::Builder::new()
            .prefix("stratumbit-")
            .suffix(".exe")
            .tempfile()?;
        let mut hash = Sha256::new();
        let mut len = 0;
        let mut percent = 0;
        while let Some(chunk) = response.chunk().await? {
            len += chunk.len() as u64;
            ensure!(len <= self.size, "Превышен размер пакета");
            file.write_all(&chunk)?;
            hash.update(chunk);
            let next = (len * 100 / self.size) as u8;
            if next != percent {
                progress(next);
                percent = next;
            }
        }
        file.as_file().sync_all()?;
        self.verify(len, hash)?;
        Ok(Package {
            file: file.into_temp_path(),
            release: self.clone(),
        })
    }
}

/// A package can only be obtained from a verified download.
pub struct Package {
    file: tempfile::TempPath,
    release: Update,
}

impl Update {
    fn verify_file(&self, path: &std::path::Path) -> Result<()> {
        let mut file = std::fs::File::open(path)?;
        let mut hash = Sha256::new();
        let size = std::io::copy(&mut file, &mut hash)?;
        self.verify(size, hash)
    }
}

/// The Windows self-replace implementation relocates the running exe before
/// copying its successor. Preserve a second copy until the new process starts.
pub fn install(package: Package) -> Result<()> {
    package.release.verify_file(&package.file)?;
    let exe = std::env::current_exe()?;
    let folder = exe.parent().context("Не найдена папка приложения")?;
    let backup = tempfile::Builder::new()
        .prefix("StratumBiT-")
        .suffix(".previous")
        .tempfile_in(folder)
        .context("Для обновления нужна запись в папку программы")?
        .into_temp_path();
    std::fs::copy(&exe, &backup)?;
    let swap = || -> Result<()> {
        self_replace::self_replace(&package.file).context("Не удалось заменить программу")?;
        package.release.verify_file(&exe)?;
        std::process::Command::new(&exe)
            .spawn()
            .context("Не удалось запустить новую версию")?;
        Ok(())
    };
    if let Err(e) = swap() {
        if let Err(err) = backup.persist(&exe) {
            let path = err
                .path
                .keep()
                .context("Не удалось восстановить программу")?;
            anyhow::bail!("{e:#}. Резервная копия сохранена в {}", path.display());
        }
        return Err(e.context("Предыдущая версия восстановлена"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    fn release(ver: &str) -> Release {
        Release {
            tag_name: format!("v{ver}"),
            draft: false,
            prerelease: false,
            assets: vec![Asset {
                name: filename(&ver.parse().unwrap()),
                size: 3,
                digest: Some(format!("sha256:{:x}", Sha256::digest(b"abc"))),
            }],
        }
    }

    #[test]
    fn channels_filter_drafts_and_compare_numerically_without_downgrades() {
        client().expect("TLS backend is available");
        let feed = || {
            let mut hidden = release("4.0.0");
            hidden.draft = true;
            let mut preview = release("1.11.0");
            preview.prerelease = true;
            let mut wrong = release("3.0.0");
            wrong.assets[0].name = "other.exe".into();
            let mut unverified = release("2.0.0");
            unverified.assets[0].digest = None;
            vec![
                hidden,
                preview,
                wrong,
                unverified,
                release("1.10.0"),
                release("1.9.9"),
                release("1.12.0-rc.2"),
            ]
        };
        let current = Version::new(1, 0, 0);
        let stable = select(feed(), UpdateChannel::Stable, &current).unwrap();
        assert_eq!(stable.version, Version::new(1, 10, 0));
        let pre = select(feed(), UpdateChannel::PreRelease, &current).unwrap();
        assert_eq!(pre.version.to_string(), "1.12.0-rc.2");
        assert!(select(feed(), UpdateChannel::Stable, &pre.version).is_none());
        assert!(select(feed(), UpdateChannel::PreRelease, &pre.version).is_none());
        assert!(select(vec![release("1.12.0")], UpdateChannel::Stable, &pre.version).is_some());
        assert!(stable.verify(3, Sha256::new().chain_update(b"abc")).is_ok());
        assert!(
            stable
                .verify(3, Sha256::new().chain_update(b"abd"))
                .is_err()
        );
        assert!(
            stable
                .verify(2, Sha256::new().chain_update(b"abc"))
                .is_err()
        );
    }

    // Only the isolated copy of the test runner ever replaces itself.
    #[test]
    fn replace_and_restart() -> Result<()> {
        use std::{env, fs, process::Command};
        const COPY: &str = "StratumBiT-update-test.exe";
        let exe = env::current_exe()?;
        if exe.file_name().unwrap() == COPY && env::var_os("STRATUM_UPDATER_CHILD").is_some() {
            let candidate = exe.with_file_name("candidate.exe");
            let bytes = fs::read(&candidate)?;
            let release = Update {
                version: Version::new(1, 2, 3),
                preview: false,
                digest: format!("{:x}", Sha256::digest(&bytes)),
                size: bytes.len() as u64,
            };
            return install(Package {
                file: tempfile::TempPath::try_from_path(candidate)?,
                release,
            });
        }
        let tmp = tempfile::tempdir()?;
        let root = tmp.path();
        let source = root.join("candidate.rs");
        fs::write(
            &source,
            r#"fn main(){ std::fs::write("restarted",b"OK").unwrap(); }"#,
        )?;
        let built = Command::new("rustc")
            .arg(&source)
            .arg("-o")
            .arg(root.join("candidate.exe"))
            .current_dir(root)
            .status()?;
        ensure!(built.success(), "cannot build update fixture");
        let copy = root.join(COPY);
        fs::copy(exe, &copy)?;
        let status = Command::new(copy)
            .args(["--exact", "update::tests::replace_and_restart"])
            .env("STRATUM_UPDATER_CHILD", "yes")
            .current_dir(root)
            .status()?;
        assert!(status.success());
        for _ in 0..100 {
            if fs::read(root.join("restarted")).is_ok_and(|b| b == b"OK") {
                return Ok(());
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        anyhow::bail!("replacement executable did not restart")
    }
}
