"""Loopback-only source and destination for wire_libtorrent.rs."""

import hashlib
import sys
import time
from pathlib import Path

import libtorrent as lt


def start(folder, torrent):
    session = lt.session(
        {
            "listen_interfaces": "127.0.0.1:0",
            "outgoing_interfaces": "127.0.0.1",
            "enable_dht": False,
            "dht_bootstrap_nodes": "",
            "enable_lsd": False,
            "enable_upnp": False,
            "enable_natpmp": False,
            "enable_incoming_utp": False,
            "enable_outgoing_utp": False,
            "in_enc_policy": 2,
            "out_enc_policy": 2,
            "alert_mask": lt.alert.category_t.storage_notification,
        }
    )
    params = lt.add_torrent_params()
    params.ti = lt.torrent_info(torrent)
    params.save_path = str(folder.absolute())
    params.flags &= ~(lt.torrent_flags.paused | lt.torrent_flags.auto_managed)
    params.flags |= lt.torrent_flags.disable_pex
    return session, session.add_torrent(params)


def wait(handle, condition):
    limit = time.monotonic() + 25
    while time.monotonic() < limit:
        if condition():
            return
        err = handle.status().errc
        if err.value():
            raise RuntimeError(err.message())
        time.sleep(0.025)
    raise TimeoutError(handle.status().state)


def main(port):
    data = bytes(i % 251 for i in range(10 * 32768 + 24601))
    hashes = b"".join(
        hashlib.sha1(data[i : i + 32768]).digest() for i in range(0, len(data), 32768)
    )
    info = {
        b"name": b"v1.bin",
        b"piece length": 32768,
        b"pieces": hashes,
        b"length": len(data),
    }
    torrent = lt.bencode({b"info": info})
    src, dst = Path("source"), Path("target")
    src.mkdir()
    dst.mkdir()
    (src / "v1.bin").write_bytes(data)
    seed, source = start(src, torrent)
    wait(source, lambda: source.status().is_seeding and seed.listen_port() > 0)
    endpoint = seed.listen_port().to_bytes(2, "big")
    raw = endpoint + hashlib.sha1(lt.bencode(info)).digest() + hashes
    Path("ready.tmp").write_bytes(raw)
    Path("ready.tmp").rename("ready.bin")
    wait(source, Path("received").exists)
    source.pause()
    wait(source, lambda: source.status().paused)
    seed.pause()
    sink, target = start(dst, torrent)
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
    main(int(sys.argv[1]))
