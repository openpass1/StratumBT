"""Two isolated libtorrent sessions. Only Shardis knows both endpoints."""

import hashlib
import sys
from pathlib import Path

import libtorrent as lt
from lt_peer import start, wait


def main(port, reconnect):
    head, tail = b"A" * 16384, b"B" * 12345
    data = head + tail
    info = {
        b"name": b"live.bin",
        b"piece length": len(head),
        b"length": len(data),
        b"pieces": hashlib.sha1(head).digest() + hashlib.sha1(tail).digest(),
    }
    torrent = lt.bencode({b"info": info})
    src, dst = Path("source"), Path("target")
    src.mkdir()
    dst.mkdir()
    (src / "live.bin").write_bytes(data)
    seed, source = start(src, torrent)
    sink, target = start(dst, torrent)
    if reconnect:
        # Keep libtorrent's redundant-connection policy. Only shorten the
        # minimum reconnect delay from 60 s for automated tests.
        sink.apply_settings({"min_reconnect_time": 1})
    else:
        # Version 2.1.3 may close the connection on receiving the final HAVE
        # before recalculating interest. Keep this connection for the test.
        sink.apply_settings({"close_redundant_connections": False})
    print(f"libtorrent {lt.__version__}, allow reconnect = {reconnect}", flush=True)
    wait(source, lambda: source.status().is_seeding and seed.listen_port() > 0)
    wait(target, lambda: target.status().state == lt.torrent_status.downloading)
    Path("ready.tmp").write_bytes(seed.listen_port().to_bytes(2, "big") + torrent)
    Path("ready.tmp").rename("ready.bin")
    target.connect_peer(("127.0.0.1", port))
    wait(target, lambda: list(target.status().pieces) == [True, False])
    if source.status().total_payload_upload or target.status().num_peers != 1:
        raise RuntimeError("expected only the first piece from Shardis")
    Path("first-piece").touch()
    if reconnect:
        wait(target, lambda: target.status().num_peers == 0 or target.status().is_seeding)
        if not target.status().is_seeding:
            if list(target.status().pieces) != [True, False]:
                raise RuntimeError("verified first piece was lost")
            target.connect_peer(("127.0.0.1", port))
    wait(target, lambda: target.status().is_seeding)
    sink.pop_alerts()
    target.flush_cache()
    wait(
        target,
        lambda: any(isinstance(a, lt.cache_flushed_alert) for a in sink.pop_alerts()),
    )
    if (dst / "live.bin").read_bytes() != data:
        raise RuntimeError("downloaded bytes differ")
    if source.status().total_payload_upload != len(tail):
        raise RuntimeError("the source should only send the tail")
    sink.pause()
    seed.pause()


if __name__ == "__main__":
    main(int(sys.argv[1]), sys.argv[2] == "reconnect")
