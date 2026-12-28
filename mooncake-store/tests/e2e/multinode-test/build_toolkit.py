#!/usr/bin/env python3
"""Build the toolkit wheel.

Three steps:
  1. copy the skill (single source of truth) from the repo's
     ``.claude/skills/mooncake-store-multinode-test/`` into
     ``mooncake_store_multinode_test/skill/`` (generated and gitignored);
  2. stage the extended product benchmark (single source of truth at
     ``mooncake-store/benchmarks/store_kv_bench.py``) into
     ``mooncake_store_multinode_test/bench/`` for the wheel build only, then
     remove it from the source tree (generated and gitignored);
  3. build the wheel into ``dist/`` with ``pip wheel``.

Usage:
    python3 build_toolkit.py [--skill-dir PATH] [--bench-file PATH]
"""
import argparse
import os
import shutil
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
PKG_DIR = os.path.join(HERE, "mooncake_store_multinode_test")
SKILL_NAME = "mooncake-store-multinode-test"
SKILL_FILES = ["SKILL.md", "reference.md"]
SKILL_DIRS = ["examples"]
BENCH_REL = os.path.join("mooncake-store", "benchmarks", "store_kv_bench.py")


def find_skill_dir():
    """Walk up from HERE looking for .claude/skills/<SKILL_NAME>/SKILL.md."""
    d = os.path.abspath(HERE)
    while True:
        cand = os.path.join(d, ".claude", "skills", SKILL_NAME)
        if os.path.isfile(os.path.join(cand, "SKILL.md")):
            return cand
        parent = os.path.dirname(d)
        if parent == d:
            return None
        d = parent


def find_bench_file():
    """Walk up from HERE looking for mooncake-store/benchmarks/store_kv_bench.py."""
    d = os.path.abspath(HERE)
    while True:
        cand = os.path.join(d, BENCH_REL)
        if os.path.isfile(cand):
            return cand
        parent = os.path.dirname(d)
        if parent == d:
            return None
        d = parent


def copy_skill(skill_dir):
    dst = os.path.join(PKG_DIR, "skill")
    shutil.rmtree(dst, ignore_errors=True)
    os.makedirs(dst, exist_ok=True)
    for name in SKILL_FILES:
        src = os.path.join(skill_dir, name)
        if os.path.isfile(src):
            shutil.copy2(src, os.path.join(dst, name))
    for name in SKILL_DIRS:
        src = os.path.join(skill_dir, name)
        if os.path.isdir(src):
            shutil.copytree(src, os.path.join(dst, name))


def stage_bench(bench_file):
    dst = os.path.join(PKG_DIR, "bench")
    shutil.rmtree(dst, ignore_errors=True)
    os.makedirs(dst, exist_ok=True)
    with open(os.path.join(dst, "__init__.py"), "w", encoding="utf-8") as f:
        f.write("")
    shutil.copy2(bench_file, os.path.join(dst, "store_kv_bench.py"))
    return dst


def _display_path(path):
    try:
        return os.path.relpath(path, HERE)
    except ValueError:
        return os.path.abspath(path)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--skill-dir", default=None,
                    help="path to the repo skill dir (default: auto-detect)")
    ap.add_argument("--bench-file", default=None,
                    help="path to mooncake-store/benchmarks/store_kv_bench.py "
                         "(default: auto-detect from repo layout)")
    args = ap.parse_args()

    skill_dir = args.skill_dir or find_skill_dir()
    if not skill_dir:
        sys.exit("skill source not found; pass --skill-dir")
    bench_file = args.bench_file or find_bench_file()
    if not bench_file:
        sys.exit("bench source not found; pass --bench-file")
    copy_skill(skill_dir)
    print("skill  -> %s" % _display_path(skill_dir))
    print("bench  <- %s" % _display_path(bench_file))

    bench_stage = os.path.join(PKG_DIR, "bench")
    dist = os.path.join(HERE, "dist")
    os.makedirs(dist, exist_ok=True)
    cmd = [sys.executable, "-m", "pip", "wheel", ".", "--no-deps",
           "--no-build-isolation", "-w", dist]
    try:
        stage_bench(bench_file)
        rc = subprocess.call(cmd, cwd=HERE)
    finally:
        shutil.rmtree(bench_stage, ignore_errors=True)
    sys.exit(rc)


if __name__ == "__main__":
    sys.exit(main())
