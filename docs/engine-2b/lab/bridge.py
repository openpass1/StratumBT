"""Loopback-only interoperability test. Usage: python bridge.py PATH_TO_PEER_BRIDGE"""

import hashlib
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import libtorrent as lt

if not __debug__:
    raise SystemExit("Run without -O so byte comparisons are enabled.")


def start(path, fixture):
    session = lt.session(
        {
            "enable_dht": False,
            "alert_mask": lt.alert.category_t.storage_notification,
            "enable_lsd": False,
            "enable_upnp": False,
            "enable_natpmp": False,
            "listen_interfaces": "127.0.0.1:0",
            "outgoing_interfaces": "127.0.0.1",
            "dht_bootstrap_nodes": "",
            "enable_incoming_utp": False,
            "enable_outgoing_utp": False,
            "enable_incoming_tcp": True,
            "enable_outgoing_tcp": True,
            "in_enc_policy": 2,
            "out_enc_policy": 2,
        }
    )
    tp = lt.add_torrent_params()
    tp.ti = lt.torrent_info(str(fixture))
    tp.save_path = str(path)
    tp.flags &= ~(lt.torrent_flags.paused | lt.torrent_flags.auto_managed)
    tp.flags |= lt.torrent_flags.disable_pex
    h = session.add_torrent(tp)
    return session, h


def wait(handle, condition):
    limit = time.monotonic() + 26
    while time.monotonic() < limit:
        if condition():
            return
        s = handle.status()
        if s.errc.value():
            raise RuntimeError(s.errc.message())
        time.sleep(0.06)
    s = handle.status()
    raise RuntimeError("timeout", str(s.state), s.total_done, s.num_peers)


def test(root, exe, n, split, remaining):
    data = bytes(i % 251 for i in range(split + remaining))
    names = ["selected.bin", "skip.bin"]
    files = dict(zip(names, (data[:split], data[split:])))
    piece = 32768
    hashes = b"".join(
        hashlib.sha1(data[i : i + piece]).digest() for i in range(0, len(data), piece)
    )
    info = {
        b"files": [
            {b"length": len(buf), b"path": [name.encode()]}
            for name, buf in files.items()
        ],
        b"name": b"batch",
        b"piece length": piece,
        b"pieces": hashes,
    }
    fixture = root / "fixture.torrent"
    fixture.write_bytes(lt.bencode({b"info": info}))
    src = root / "seed"
    (src / "batch").mkdir(parents=True)
    for name, value in files.items():
        (src / "batch" / name).write_bytes(value)
    seed, h = start(src, fixture)
    wait(h, lambda: h.status().is_seeding and seed.listen_port() > 0)
    proc = subprocess.Popen(
        [exe, str(root), str(seed.listen_port())], stdout=subprocess.PIPE, text=True
    )
    try:
        ready = proc.stdout.readline().strip()
        assert ready.startswith("READY "), (ready, proc.wait(timeout=2))
        _, port, received, resumed = ready.split()
        assert int(received) == int(resumed) == split, ready
        assert (root / "shardis" / names[0]).read_bytes() == files[names[0]]
        assert (root / "shardis" / names[1]).read_bytes() == b"private local sentinel"
        # Ensure the second libtorrent session can get data only from the adapter.
        seed.pause()
        target = root / "destination"
        target.mkdir()
        sink, down = start(target, fixture)
        wait(down, lambda: down.status().state == lt.torrent_status.downloading)
        down.connect_peer(("127.0.0.1", int(port)))
        wait(down, lambda: down.status().is_seeding)
        # A seeding state can precede completion of disk writes in libtorrent.
        sink.pop_alerts()
        down.flush_cache()
        wait(
            down,
            lambda: any(
                isinstance(a, lt.cache_flushed_alert) and a.handle == down
                for a in sink.pop_alerts()
            ),
        )
        for name, expected in files.items():
            assert (target / "batch" / name).read_bytes() == expected
        (root / "ok").touch()
        sent = proc.stdout.readline().strip()
        assert proc.wait(timeout=10) == 0 and sent.startswith("SENT "), sent
        assert (root / "shardis" / names[1]).read_bytes() == b"private local sentinel"
        print(
            n,
            lt.version,
            len(data),
            split,
            remaining,
            len(hashes) // 20,
            received,
            resumed,
            sent.split()[1],
            "ok",
            sep=",",
            flush=True,
        )
        sink.pause()
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()


if __name__ == "__main__":
    print(
        "case,libtorrent,total,selected,skipped,parts,before_stop,after_resume,uploaded,equality",
        flush=True,
    )
    for case, (selected, skipped) in enumerate(
        [(32768 + 777, 16000), (16385, 16383), (65535, 1)], 1
    ):
        with tempfile.TemporaryDirectory() as d:
            test(Path(d), sys.argv[1], case, selected, skipped)
