"""Two disjoint partial peers and a fresh receiver for swarm_libtorrent.rs."""

import hashlib
import struct
import sys
from pathlib import Path

import libtorrent as lt
from lt_peer import start, wait


def partial_peer(parity, torrent, pieces, lengths):
    root = Path(f"source{parity}")
    folder = root / "batch"
    folder.mkdir(parents=True)
    have = [i % 2 == parity for i in range(len(pieces))]
    partial = b"".join(
        piece if present else bytes(len(piece)) for present, piece in zip(have, pieces)
    )
    offset = 0
    for i, size in enumerate(lengths):
        (folder / f"{i}.bin").write_bytes(partial[offset : offset + size])
        offset += size

    session, handle = start(root, torrent)
    handle.set_flags(lt.torrent_flags.upload_mode)
    # Throttle until BOTH sources are uploading to the downloader. A fast
    # loopback transfer could otherwise finish between status polls.
    handle.set_upload_limit(32768)
    wait(
        handle,
        lambda: (
            handle.status().state == lt.torrent_status.downloading
            and session.listen_port() > 0
        ),
    )
    if list(handle.status().pieces) != have:
        raise RuntimeError(f"source {parity} failed its initial piece check")
    # The downloader already has piece zero on disk.
    expected = sum(len(p) for i, p in enumerate(pieces) if i and have[i])
    return session, handle, have, expected


def main(port, piece_size, *lengths):
    data = bytes(i % 251 + 1 for i in range(sum(lengths)))
    pieces = [data[i : i + piece_size] for i in range(0, len(data), piece_size)]
    hashes = b"".join(hashlib.sha1(piece).digest() for piece in pieces)
    info = {
        b"name": b"batch",
        b"piece length": piece_size,
        b"pieces": hashes,
        b"files": [
            {b"path": [f"{i}.bin".encode()], b"length": size}
            for i, size in enumerate(lengths)
        ],
    }
    torrent = lt.bencode({b"info": info})
    peers = [partial_peer(i, torrent, pieces, lengths) for i in range(2)]
    ports = struct.pack("!HH", *(s.listen_port() for s, _, _, _ in peers))
    Path("ready.tmp").write_bytes(
        ports + hashlib.sha1(lt.bencode(info)).digest() + hashes
    )
    Path("ready.tmp").rename("ready.bin")

    def both_uploading():
        states = [(h.status(), size) for _, h, _, size in peers]
        return all(
            s.num_peers == 1 and 0 < s.total_payload_upload < size for s, size in states
        )

    wait(peers[0][1], both_uploading)
    for _, handle, _, _ in peers:
        handle.set_upload_limit(0)

    wait(peers[0][1], Path("received").exists)
    for session, handle, have, expected in peers:
        status = handle.status()
        if list(status.pieces) != have or status.total_payload_upload != expected:
            raise RuntimeError(
                "partial source or its upload count changed unexpectedly"
            )
        handle.pause()
        wait(handle, lambda h=handle: h.status().paused)
        session.pause()

    target_folder = Path("target")
    target_folder.mkdir()
    sink, target = start(target_folder, torrent)
    wait(target, lambda: target.status().state == lt.torrent_status.downloading)
    target.connect_peer(("127.0.0.1", port))
    wait(target, lambda: target.status().is_seeding)
    sink.pop_alerts()
    target.flush_cache()
    wait(
        target,
        lambda: any(
            isinstance(a, lt.cache_flushed_alert) and a.handle == target
            for a in sink.pop_alerts()
        ),
    )
    sink.pause()


if __name__ == "__main__":
    main(*map(int, sys.argv[1:]))
