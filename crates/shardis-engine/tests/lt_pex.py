"""Loopback BEP 11 fixture. Only the first libtorrent peer knows the second."""

import hashlib
import struct
from pathlib import Path

import libtorrent as lt
from lt_peer import wait


SIZE = 16384


def partial_peer(folder, torrent, data, expected):
    folder.mkdir()
    (folder / "pex.bin").write_bytes(data)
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
            "allow_multiple_connections_per_ip": True,
            "close_redundant_connections": False,
        }
    )
    params = lt.add_torrent_params()
    params.ti = lt.torrent_info(torrent)
    params.save_path = str(folder.absolute())
    params.flags &= ~(
        lt.torrent_flags.paused
        | lt.torrent_flags.auto_managed
        | lt.torrent_flags.disable_pex
    )
    # Keep the sources disjoint after they connect to each other.
    params.flags |= lt.torrent_flags.upload_mode
    handle = session.add_torrent(params)
    wait(
        handle,
        lambda: (
            handle.status().state == lt.torrent_status.downloading
            and session.listen_port() > 0
        ),
    )
    if list(handle.status().pieces) != expected:
        raise RuntimeError("incorrect initial piece map")
    return session, handle


def main():
    a, b = b"a" * SIZE, b"b" * SIZE
    hashes = hashlib.sha1(a).digest() + hashlib.sha1(b).digest()
    info = {
        b"name": b"pex.bin",
        b"piece length": SIZE,
        b"length": 2 * SIZE,
        b"pieces": hashes,
    }
    torrent = lt.bencode({b"info": info})
    first, source = partial_peer(Path("first"), torrent, a + bytes(SIZE), [True, False])
    second, other = partial_peer(Path("second"), torrent, bytes(SIZE) + b, [False, True])
    source.connect_peer(("127.0.0.1", second.listen_port()))
    wait(source, lambda: source.status().num_peers == other.status().num_peers == 1)
    ports = struct.pack("!HH", first.listen_port(), second.listen_port())
    Path("ready.tmp").write_bytes(ports + hashlib.sha1(lt.bencode(info)).digest() + hashes)
    Path("ready.tmp").rename("ready.bin")
    wait(source, Path("received").exists)
    for session, handle in [(first, source), (second, other)]:
        if handle.status().total_payload_upload != SIZE:
            raise RuntimeError("unexpected source upload count")
        session.pause()


if __name__ == "__main__":
    main()
