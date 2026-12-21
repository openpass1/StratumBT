//! Hold back disk acknowledgements while a real sender keeps uploading.
//! Reaching capacity is synchronized by jobs, not inferred from elapsed time.
use super::{Buffer, CAPACITY, Clock, Job, Session, Storage, Target, V1, Worker, channel, execute};
use crate::{
    picker::Picker,
    pieces::{BLOCK_SIZE, Piece},
    storage::Part,
    wire::{SwarmOptions, SwarmStats},
};
use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};
use std::{
    io::{self, ErrorKind, Write},
    net::{Ipv4Addr, TcpListener},
    sync::{atomic::Ordering, mpsc::RecvTimeoutError},
    thread,
    time::{Duration, Instant},
};
use tempfile::tempfile;

const LIMIT: Duration = Duration::from_secs(8);

#[test]
fn stalled_disk_stops_the_network_at_capacity_then_resumes() -> io::Result<()> {
    pressure(None)
}

#[test]
fn disk_failure_propagates_even_with_a_full_queue() -> io::Result<()> {
    pressure(Some(ErrorKind::StorageFull))
}

#[test]
fn stop_with_unacknowledged_writes_does_not_publish_a_piece() -> io::Result<()> {
    pressure(Some(ErrorKind::Interrupted))
}

fn pressure(failure: Option<ErrorKind>) -> io::Result<()> {
    let count = CAPACITY * 3;
    let size = BLOCK_SIZE as usize;
    let data: Vec<_> = (0..size * count).map(|i| (i % 251) as u8).collect();
    let hashes: Vec<[u8; 20]> = data
        .chunks(size)
        .map(|p| {
            digest(&SHA1_FOR_LEGACY_USE_ONLY, p)
                .as_ref()
                .try_into()
                .unwrap()
        })
        .collect();
    let meta = V1::new([1; 20], data.len() as u64, BLOCK_SIZE, &hashes)?;
    let mut file = tempfile()?;
    file.write_all(&data)?;
    let seed = meta.verify(&mut file)?;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let addr = listener.local_addr()?;
    listener.set_nonblocking(true)?;

    let mut storage = Target::Files(Storage::new(
        meta.length,
        vec![Part {
            len: meta.length,
            selected: true,
            file: tempfile()?,
        }],
    )?);
    let mut snapshot = vec![0; data.len()];
    let pieces = (0..count as u32)
        .map(|index| Some(Piece::new(1, index, BLOCK_SIZE, BLOCK_SIZE).unwrap()))
        .collect();
    let mut have = vec![false; count];
    let mut stats = SwarmStats {
        selected_bytes: meta.length,
        by_peer: vec![0],
        addresses: vec![addr],
        ..Default::default()
    };
    let mut session = Session::new(Picker::new(pieces), &mut have, &mut stats);
    let options = SwarmOptions {
        timeout: LIMIT,
        ..Default::default()
    };
    let clock = Clock {
        options: &options,
        start: Instant::now(),
    };

    let (queue, Worker { jobs, reports }) = channel();
    thread::scope(|scope| -> io::Result<()> {
        let server = scope.spawn(move || {
            loop {
                match listener.accept() {
                    Ok((socket, _)) => {
                        socket.set_nonblocking(false)?;
                        break seed.serve_one(socket);
                    }
                    Err(e)
                        if e.kind() == ErrorKind::WouldBlock && clock.start.elapsed() < LIMIT =>
                    {
                        thread::sleep(Duration::from_millis(1));
                    }
                    Err(e) => break Err(e),
                }
            }
        });
        let network = scope.spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?
                .block_on(session.run(&meta, &clock, &[addr], queue))
        });
        // A worker can take all the jobs off the channel without completing
        // a single one. This must not grant credits for even one more block.
        let mut batch = Vec::new();
        for _ in 0..CAPACITY {
            let job = jobs.recv_timeout(LIMIT).expect("unfinished first batch");
            assert!(matches!(job, Job::Write(..)));
            batch.push(job);
        }
        assert!(matches!(
            jobs.recv_timeout(Duration::from_millis(50)),
            Err(RecvTimeoutError::Timeout)
        ));
        let mut buffer = Buffer::Snapshot(&mut snapshot);
        if let Some(reason) = failure {
            if reason == ErrorKind::Interrupted {
                // Bytes on disk alone do not authorize a HAVE. Stop between
                // the physical writes and the coordinator's acknowledgements.
                for job in batch {
                    execute(meta, job, &mut storage, &mut buffer)?;
                }
                options.stop.store(true, Ordering::Release);
            } else {
                assert!(reports.try_send(Err(reason.into())).is_ok());
            }
            let error = network.join().unwrap().unwrap_err();
            assert_eq!(error.kind(), reason);
            assert!(reports.is_closed());
            assert!(matches!(
                jobs.try_recv(),
                Err(std::sync::mpsc::TryRecvError::Disconnected)
            ));
            // The socket may reset when incoming data is deliberately dropped.
            let _ = server.join().unwrap();
        } else {
            for job in batch.into_iter().chain(jobs) {
                let report = execute(meta, job, &mut storage, &mut buffer)?;
                assert!(reports.try_send(Ok(report)).is_ok());
            }
            network.join().unwrap()?;
            assert_eq!(server.join().unwrap()?, meta.length);
            storage.finish(false)?;
            assert!(snapshot == data);
        }
        Ok(())
    })?;
    assert_eq!(stats.peak_disk_jobs, CAPACITY);
    assert!(have.iter().all(|&valid| valid == failure.is_none()));
    Ok(())
}
