//! One local, randomly named Windows pipe per active profile. The profile
//! holds the rendezvous information, never the document name. A new owner
//! always replaces it, so a crash cannot replay a previous request.
use std::{io::Write, path::Path, time::Duration};

use anyhow::{Context, Result, ensure};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::windows::named_pipe::{ClientOptions, NamedPipeServer, ServerOptions},
    time::{sleep, timeout},
};

const ENDPOINT: &str = "open.session";
const MAX_PATH_BYTES: usize = 128 * 1024;
const WAIT: Duration = Duration::from_secs(10);

// Independent random values identify the pipe, the client and the server.
// A client never sends its path until the server has identified itself.
type Session = [u8; 48];

fn name(session: &Session) -> String {
    format!(
        r"\\.\pipe\Shardis-{}",
        data_encoding::HEXLOWER.encode(&session[..16])
    )
}

pub fn forward(profile: &Path, path: Option<&Path>) -> Result<()> {
    let path = path
        .map_or(Some(""), Path::to_str)
        .context("Недопустимый путь")?;
    ensure!(path.len() <= MAX_PATH_BYTES, "Слишком длинный путь");
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(async {
            timeout(WAIT, async {
                // A concurrent first launch may still be opening its profile.
                loop {
                    let mut session = [0; 48];
                    if let Ok(mut f) = std::fs::File::open(profile.join(ENDPOINT))
                        && std::io::Read::read_exact(&mut f, &mut session).is_ok()
                        && let Ok(mut client) = ClientOptions::new().open(name(&session))
                    {
                        client.write_all(&session[16..32]).await?;
                        let mut reply = [0; 16];
                        client.read_exact(&mut reply).await?;
                        ensure!(reply == session[32..], "Сеанс Shardis изменился");
                        client.write_u32(path.len() as u32).await?;
                        client.write_all(path.as_bytes()).await?;
                        ensure!(client.read_u8().await? == 1, "Окно занято. Повторите попытку позже");
                        return Ok(());
                    }
                    sleep(Duration::from_millis(50)).await;
                }
            })
            .await
            .context("Shardis не ответил. Закройте старую версию через «Выход» в трее и повторите попытку")?
        })
}

async fn receive(
    pipe: &mut NamedPipeServer,
    session: &Session,
    ui: &slint::Weak<crate::App>,
) -> Result<()> {
    let mut client = [0; 16];
    pipe.read_exact(&mut client).await?;
    ensure!(client == session[16..32], "Нет доступа к сеансу");
    pipe.write_all(&session[32..]).await?;
    let len = pipe.read_u32().await? as usize;
    ensure!(len <= MAX_PATH_BYTES, "Слишком длинный путь");
    let mut bytes = vec![0; len];
    pipe.read_exact(&mut bytes).await?;
    let path = String::from_utf8(bytes)?;
    if !path.is_empty() {
        super::validate(Path::new(&path))?;
    }
    let (ack, result) = tokio::sync::oneshot::channel();
    ui.upgrade_in_event_loop(move |app| {
        if !ack.is_closed() {
            let _ = ack.send(app.invoke_open_document(path.into()));
        }
    })?;
    pipe.write_u8(u8::from(result.await?)).await?;
    // The client closes first. DisconnectNamedPipe would otherwise discard
    // an unread acknowledgement.
    let _ = pipe.read_u8().await;
    Ok(())
}

fn publish(profile: &Path) -> Result<(NamedPipeServer, Session)> {
    let mut session = [0; 48];
    getrandom::fill(&mut session).map_err(|_| anyhow::anyhow!("Не удалось создать сеанс"))?;
    let pipe = ServerOptions::new()
        .first_pipe_instance(true)
        .reject_remote_clients(true)
        .create(name(&session))?;
    let mut file = tempfile::NamedTempFile::new_in(profile)?;
    file.write_all(&session)?;
    file.persist(profile.join(ENDPOINT))?;
    Ok((pipe, session))
}

pub fn serve(profile: &Path, ui: slint::Weak<crate::App>) -> Result<tokio::task::JoinHandle<()>> {
    let (mut pipe, mut session) = publish(profile)?;
    let profile = profile.to_owned();
    Ok(tokio::spawn(async move {
        loop {
            if pipe.connect().await.is_ok() {
                let _ = timeout(Duration::from_secs(7), receive(&mut pipe, &session, &ui)).await;
                if pipe.disconnect().is_ok() {
                    continue;
                }
            }
            // A client can vanish while Windows is completing ConnectNamedPipe.
            // Replace a broken endpoint without stopping the download service.
            loop {
                sleep(Duration::from_millis(100)).await;
                if let Ok(next) = publish(&profile) {
                    (pipe, session) = next;
                    break;
                }
                sleep(Duration::from_secs(1)).await;
            }
        }
    }))
}
