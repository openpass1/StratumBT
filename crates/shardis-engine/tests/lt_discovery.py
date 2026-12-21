"""Loopback HTTP tracker and v1 seed. Rust receives only the magnet URI."""

import hashlib
import random
import struct
import sys
import time
from http.server import BaseHTTPRequestHandler
from pathlib import Path
from socketserver import TCPServer
from urllib.parse import parse_qs, quote, urlsplit

import libtorrent as lt
from lt_peer import start, wait

NAME = "discovery.bin"
PIECE = 64 * 1024
LENGTH = 64 * 1024 * 1024 + 12345


def fixture(folder):
    # Keep both the generator and the receiver independent of payload size.
    rng = random.Random(42)
    hashes = bytearray()
    with (folder / NAME).open("xb") as file:
        for offset in range(0, LENGTH, PIECE):
            block = rng.randbytes(min(PIECE, LENGTH - offset))
            file.write(block)
            hashes.extend(hashlib.sha1(block).digest())
    info = {
        b"name": NAME.encode(),
        b"piece length": PIECE,
        b"pieces": bytes(hashes),
        b"length": LENGTH,
    }
    encoded = lt.bencode(info)
    if len(encoded) <= 16384:
        raise RuntimeError("expected multiple BEP 9 metadata blocks")
    return lt.bencode({b"info": info}), hashlib.sha1(encoded).digest()


def announce(info_hash, listen_port, seed_port):
    events = []
    peer_id = None

    class Tracker(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_GET(self):
            nonlocal peer_id
            url = urlsplit(self.path)
            # Preserve the raw bytes of info_hash and peer_id.
            params = parse_qs(url.query, encoding="latin-1", strict_parsing=True)
            identity = params["peer_id"][0].encode("latin-1")
            event = "started" if not events else "stopped"
            if (
                url.path != "/announce"
                or params["info_hash"] != [info_hash.decode("latin-1")]
                or params["port"] != [str(listen_port)]
                or params["event"] != [event]
                or params["compact"] != ["1"]
                or (event == "started" and params["left"] != ["1"])
                or len(identity) != 20
                or (peer_id is not None and peer_id != identity)
            ):
                self.send_error(400, "Invalid announce")
                return
            peer_id = identity
            events.append(event)
            compact = struct.pack("!4BH", 127, 0, 0, 1, seed_port)
            body = lt.bencode({b"interval": 1800, b"peers": compact})
            self.send_response(200)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    # TCPServer binds a numeric address without a hostname or DNS lookup.
    with TCPServer(("127.0.0.1", 0), Tracker) as tracker:
        tracker.timeout = 30
        url = f"http://127.0.0.1:{tracker.server_address[1]}/announce"
        uri = f"magnet:?xt=urn:btih:{info_hash.hex()}&tr={quote(url, safe='')}"
        Path("magnet.tmp").write_text(uri, encoding="ascii")
        Path("magnet.tmp").rename("magnet.txt")
        for event in ("started", "stopped"):
            tracker.handle_request()
            if not events or events[-1] != event:
                raise RuntimeError(f"missing valid {event} announce")


def main(port):
    folder = Path("source")
    folder.mkdir()
    torrent, info_hash = fixture(folder)
    session, handle = start(folder, torrent)
    wait(handle, lambda: handle.status().is_seeding and session.listen_port() > 0)
    announce(info_hash, port, session.listen_port())
    deadline = time.monotonic() + 120
    while not Path("received").exists():
        if time.monotonic() > deadline:
            raise TimeoutError("download did not complete")
        time.sleep(0.025)
    if handle.status().total_payload_upload < LENGTH:
        raise RuntimeError("seed did not send the full file")
    session.pause()


if __name__ == "__main__":
    main(int(sys.argv[1]))
