#!/usr/bin/env python3
"""Build the toolkit wheel.

Two steps:
  1. copy the skill (single source of truth) from the repo's
     ``.claude/skills/mooncake-store-multinode-test/`` into
     ``mooncake_store_multinode_test/skill/`` (generated and gitignored);
  2. build the wheel into ``dist/`` with ``pip wheel``.

Usage:
    python3 build_toolkit.py [--skill-dir PATH]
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


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--skill-dir", default=None,
                    help="path to the repo skill dir (default: auto-detect)")
    args = ap.parse_args()

    skill_dir = args.skill_dir or find_skill_dir()
    if not skill_dir:
        sys.exit("skill source not found; pass --skill-dir")
    copy_skill(skill_dir)
    print("skill  -> %s" % os.path.relpath(skill_dir, HERE))

    dist = os.path.join(HERE, "dist")
    os.makedirs(dist, exist_ok=True)
    cmd = [sys.executable, "-m", "pip", "wheel", ".", "--no-deps",
           "--no-build-isolation", "-w", dist]
    rc = subprocess.call(cmd, cwd=HERE)
    sys.exit(rc)


if __name__ == "__main__":
    sys.exit(main())
