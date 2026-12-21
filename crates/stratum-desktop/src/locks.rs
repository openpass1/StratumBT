//! Windows Restart Manager is used for discovery only. No process-control
//! operations, shell commands or elevation are involved.
use anyhow::Result;
use std::path::Path;

#[cfg(windows)]
pub fn users(path: &Path) -> Result<Vec<String>> {
    use anyhow::ensure;
    use restart_manager::{RebootReasons, RestartSession};

    ensure!(path.is_absolute() && path.is_file(), "Файл не найден");
    let mut session = RestartSession::new()?;
    session.register_files([path])?;
    let report = session.affected_applications()?;
    let mut names = Vec::new();
    let mut own = report
        .reboot_reasons()
        .contains(RebootReasons::DETECTED_SELF);
    for app in &report {
        let name = app.display_name().to_string_lossy();
        match app.process() {
            Some(p) if p.pid() == std::process::id() => own = true,
            Some(p) => names.push(format!("{name}   ·   PID {}", p.pid())),
            None => names.push(name.into_owned()),
        }
    }
    names.sort();
    names.dedup();
    if own {
        names.insert(0, format!("Shardis   ·   PID {}", std::process::id()));
    }
    Ok(names)
}

#[cfg(not(windows))]
pub fn users(_path: &Path) -> Result<Vec<String>> {
    anyhow::bail!("Проверка доступна только в Windows")
}

#[cfg(all(test, windows))]
#[test]
fn windows_recognizes_the_running_test_executable() -> Result<()> {
    let own_pid = format!("PID {}", std::process::id());
    let owners = users(&std::env::current_exe()?)?;
    assert!(
        owners.iter().any(|owner| owner.ends_with(&own_pid)),
        "{owners:?}"
    );
    Ok(())
}
