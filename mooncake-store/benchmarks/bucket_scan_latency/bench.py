"""Build or run the Store bucket read-latency fixture (Linux)."""

import argparse
import ctypes
import json
import os
import shlex
import subprocess
from pathlib import Path


def build(build_dir, library):
    entries = json.loads((build_dir / "compile_commands.json").read_text())
    entry = next(x for x in entries if x["file"].endswith("/storage_backend.cpp"))
    args = entry.get("arguments") or shlex.split(entry["command"])
    # Keep compiler, defines and include paths. Remove the original input and
    # flags that belong to CMake's object and dependency outputs.
    flags = []
    skip = False
    for arg in args:
        if skip:
            skip = False
        elif arg in ("-o", "-MF", "-MT", "-MQ"):
            skip = True
        elif arg not in (
            "-c",
            "-MD",
            "-MMD",
            "-MP",
            entry["file"],
        ) and not arg.endswith("/storage_backend.cpp"):
            flags.append(arg)
    source = Path(__file__).resolve().with_name("scanbench.cpp")
    subprocess.run(
        [
            *flags,
            "-fPIC",
            "-shared",
            str(source),
            "-o",
            str(library.resolve()),
            "-pthread",
        ],
        cwd=entry["directory"],
        check=True,
    )


def run(library, seconds, seed, rate, large_writes, output):
    from mooncake import _store

    root = Path(os.environ["MOONCAKE_OFFLOAD_FILE_STORAGE_PATH"])
    if not root.is_dir() or any(p.name != "probe_tree" for p in root.iterdir()):
        raise SystemExit(
            "Use a fresh Store directory containing only the probe_tree fixture"
        )
    if seconds < 1 or seconds > 3600:
        raise SystemExit("--seconds must be between 1 and 3600")
    if rate < 1 or rate > 10000:
        raise SystemExit("--read-rate must be between 1 and 10000 batches/s")
    if any(Path(str(output) + ext).exists() for ext in (".csv", ".json")):
        raise SystemExit("Select a fresh output prefix")
    output.parent.mkdir(parents=True, exist_ok=True)
    ctypes.CDLL(_store.__file__, mode=ctypes.RTLD_GLOBAL)
    bench = ctypes.CDLL(str(library.resolve())).bench
    bench.argtypes = [
        ctypes.c_int,
        ctypes.c_int,
        ctypes.c_int,
        ctypes.c_int,
        ctypes.c_char_p,
    ]
    bench.restype = ctypes.c_int
    return bench(seconds, seed, rate, int(large_writes), os.fsencode(output))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="mode", required=True)
    make = sub.add_parser("build")
    make.add_argument("build_dir", type=Path)
    make.add_argument("library", type=Path)
    tree = sub.add_parser("fixture")
    tree.add_argument("path", type=Path, help="new probe_tree directory")
    test = sub.add_parser("run")
    test.add_argument("library", type=Path)
    test.add_argument("output", type=Path, help="new prefix for .csv and .json files")
    test.add_argument("--seed", type=int, default=41)
    test.add_argument("--read-rate", type=int, default=350, help="offered batches/s")
    test.add_argument(
        "--large-writes",
        action="store_true",
        help="use 2 x 384 keys/s at 88 KiB instead of 24 x 64 at 44 KiB",
    )
    test.add_argument("--seconds", type=int, default=120)
    args = parser.parse_args()
    if args.mode == "build":
        build(args.build_dir, args.library)
    elif args.mode == "fixture":
        args.path.mkdir(parents=True, exist_ok=False)
        for n in range(96):
            folder = args.path / str(n)
            folder.mkdir()
            for i in range(1000):
                (folder / str(i)).touch()
    else:
        return run(
            args.library,
            args.seconds,
            args.seed,
            args.read_rate,
            args.large_writes,
            args.output,
        )


if __name__ == "__main__":
    raise SystemExit(main())
