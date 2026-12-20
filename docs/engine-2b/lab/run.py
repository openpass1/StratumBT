"""Reproduce the Shardis 2B experiments in a temporary copy of the Cargo workspace."""

import argparse
import importlib.util
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[2]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--interop", action="store_true", help="also run the two-way libtorrent test"
    )
    parser.add_argument(
        "--output", type=Path, help="new directory for CSVs, defaults to stdout only"
    )
    args = parser.parse_args()
    if args.interop and importlib.util.find_spec("libtorrent") is None:
        parser.error("install Python bindings for libtorrent 2.1.3 to use --interop")
    if args.output:
        args.output.mkdir(parents=True, exist_ok=False)
    with tempfile.TemporaryDirectory(prefix="shardis-research-") as directory:
        root = Path(directory)
        for f in ["Cargo.toml", "Cargo.lock"]:
            shutil.copyfile(PROJECT / f, root / f)
        for d in ["crates", "vendor"]:
            shutil.copytree(PROJECT / d, root / d)
        examples = root / "crates" / "stratum-desktop" / "examples"
        examples.mkdir(exist_ok=True)
        cargo = ["cargo", "build", "--locked", "-p", "shardis"]
        targets = ["hash_pause", "metainfo_boundaries", "restart"]
        if args.interop:
            targets.append("peer_bridge")
        for example in targets:
            src = example + ".rs"
            shutil.copyfile(HERE / src, examples / src)
            cargo += ["--example", example]
        target = Path(os.environ.get("CARGO_TARGET_DIR", root / "target")).resolve()
        subprocess.run(cargo + ["--target-dir", str(target)], cwd=root, check=True)

        def binary(example):
            return str(
                target
                / "debug"
                / "examples"
                / (example + (".exe" if os.name == "nt" else ""))
            )

        def record(name, cmd):
            text = subprocess.run(
                cmd,
                cwd=root,
                check=True,
                text=True,
                stdout=subprocess.PIPE,
                timeout=240,
            ).stdout
            print(name, text, sep="\n", flush=True)
            if args.output:
                (args.output / (name + ".csv")).write_text(text, encoding="utf-8")

        record("metadata", [binary("metainfo_boundaries")])
        record("reads", [binary("hash_pause"), "reads"])
        record("restart", [binary("restart")])
        if args.interop:
            record(
                "bridge",
                [sys.executable, str(HERE / "bridge.py"), binary("peer_bridge")],
            )
        record("pause", [binary("hash_pause")])


if __name__ == "__main__":
    main()
