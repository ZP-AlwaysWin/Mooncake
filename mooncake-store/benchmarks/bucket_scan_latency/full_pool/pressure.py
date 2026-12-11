"""Build and run the full-quota integration harness against the installed Mooncake binary."""

import argparse
import ctypes
import json
import os
from pathlib import Path
import shlex
import subprocess


def build(build_dir, output):
    commands = json.loads((build_dir / "compile_commands.json").read_text())
    entry = next(e for e in commands if e["file"].endswith("/storage_backend.cpp"))
    arguments = iter(entry.get("arguments") or shlex.split(entry["command"]))
    flags = []
    for flag in arguments:
        if flag in {"-o", "-MF", "-MT", "-MQ"}:
            next(arguments)
        elif flag not in {
            "-c",
            "-MD",
            "-MMD",
            "-MP",
            entry["file"],
        } and not flag.endswith("/storage_backend.cpp"):
            flags.append(flag)
    subprocess.run(
        [
            *flags,
            "-fPIC",
            "-shared",
            str(Path(__file__).resolve().with_name("full.cpp")),
            "-o",
            str(output.resolve()),
            "-pthread",
        ],
        cwd=entry["directory"],
        check=True,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    b = sub.add_parser("build")
    b.add_argument("build_dir", type=Path)
    b.add_argument("library", type=Path)
    r = sub.add_parser("run")
    r.add_argument("library", type=Path)
    r.add_argument("output", type=Path)
    r.add_argument("--seed", type=int, required=True)
    r.add_argument("--seconds-per-stage", type=int, required=True)
    r.add_argument("--scatter", action="store_true")
    args = parser.parse_args()
    if args.action == "build":
        build(args.build_dir, args.library)
        return 0
    if args.seconds_per_stage < 1:
        parser.error("seconds must be positive")
    if args.scatter:
        os.environ["FULL_SCATTER"] = "1"
    from mooncake import _store

    ctypes.CDLL(_store.__file__, mode=ctypes.RTLD_GLOBAL)
    lib = ctypes.CDLL(str(args.library.resolve()))
    call = lib.run
    call.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.c_char_p]
    call.restype = ctypes.c_int
    return call(args.seconds_per_stage, args.seed, os.fsencode(args.output))


if __name__ == "__main__":
    raise SystemExit(main())
