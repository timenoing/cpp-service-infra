#!/usr/bin/env python3
"""打包工作树并生成可追踪的 run_id。

用法：
    python3 spot.py info [--repo DIR]
    python3 spot.py pack [--out PATH] [--repo DIR] [--include-build] [--include-bin]

run_id 形如：
    20261206-4aff3a1-d3f9c1e2
    <日期>-<git 短 HEAD>-<脏指纹 8 位>

要点：
  - 用 tar 打**工作树**，不是 git archive，untracked 文件（如
    test3c_figure8.py）不会丢；
  - 脏指纹覆盖 `git diff HEAD --binary` 和所有 untracked 文件内容，
    同一 commit 的不同改动不会得到同一个 run_id；
  - 默认排除 .git / build / bin / __pycache__ / dist 等，方便云端重新编译。
"""

import argparse
import hashlib
import json
import os
import pathlib
import subprocess
import sys
import tarfile
import time

EXCLUDE_DIRS = {
    ".git", "build", "bin", "__pycache__", ".cache", ".idea",
    ".vscode", "dist", "node_modules", ".mypy_cache", ".pytest_cache",
}
EXCLUDE_SUFFIXES = (".pyc", ".pyo", ".o", ".a", ".so", ".tar.gz", ".tgz")


def _git(repo, *args):
    try:
        return subprocess.run(
            ["git", *args], cwd=str(repo), capture_output=True,
            check=False).stdout
    except OSError:
        return b""


def _hash_file(path, h, chunk=1 << 20):
    with open(path, "rb") as f:
        while True:
            b = f.read(chunk)
            if not b:
                break
            h.update(b)


def fingerprint(repo):
    """返回 (run_id, meta)。"""
    head_raw = _git(repo, "rev-parse", "--short=7", "HEAD").strip()
    head = head_raw.decode() if head_raw else "nogit"
    branch_raw = _git(repo, "rev-parse", "--abbrev-ref", "HEAD").strip()
    branch = branch_raw.decode() if branch_raw else "nogit"

    diff = _git(repo, "diff", "HEAD", "--binary")
    untracked = [p for p in _git(
        repo, "ls-files", "--others", "--exclude-standard", "-z"
    ).split(b"\0") if p]

    h = hashlib.sha1()
    h.update(diff)
    for raw in sorted(untracked):
        rel = raw.decode("utf-8", "surrogateescape")
        h.update(b"\0" + raw + b"\0")
        try:
            _hash_file(pathlib.Path(repo) / rel, h)
        except OSError:
            h.update(b"<unreadable>")
    dirty = h.hexdigest()[:8]

    status = _git(repo, "status", "--porcelain")
    changed = sum(1 for line in status.splitlines() if line[:2].strip())

    run_id = "%s-%s-%s" % (time.strftime("%Y%m%d"), head, dirty)
    meta = {
        "run_id": run_id,
        "date": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "head": head,
        "branch": branch,
        "dirty": dirty,
        "changed_files": changed,
        "untracked_files": len(untracked),
        "repo": str(repo),
    }
    return run_id, meta


def pack(repo, out, include_build=False, include_bin=False):
    run_id, meta = fingerprint(repo)
    out = pathlib.Path(out).expanduser().resolve() if out else \
        pathlib.Path.cwd() / ("raft-%s.tar.gz" % run_id)
    out.parent.mkdir(parents=True, exist_ok=True)

    skip_dirs = set(EXCLUDE_DIRS)
    if include_build:
        skip_dirs.discard("build")
    if include_bin:
        skip_dirs.discard("bin")

    stats = {"files": 0, "bytes": 0}

    def filt(ti):
        p = pathlib.Path(ti.name)
        if set(p.parts) & skip_dirs:
            return None
        if p.name.endswith(EXCLUDE_SUFFIXES):
            return None
        if (repo.parent / p).resolve() == out:
            return None
        if ti.isfile():
            stats["files"] += 1
            stats["bytes"] += ti.size
        return ti

    with tarfile.open(out, "w:gz") as tf:
        tf.add(str(repo), arcname=repo.name, filter=filt, recursive=True)

    sidecar = out.with_name(out.name + ".json")
    meta.update({"archive": str(out), "files": stats["files"],
                 "bytes": stats["bytes"]})
    sidecar.write_text(json.dumps(meta, ensure_ascii=False, indent=2),
                       encoding="utf-8")

    print("run_id:   %s" % run_id)
    print("head:     %s (%s)" % (meta["head"], meta["branch"]))
    print("dirty:    %s (%d changed, %d untracked)"
          % (meta["dirty"], meta["changed_files"], meta["untracked_files"]))
    print("packed:   %s (%.1f KB, %d files)"
          % (out, out.stat().st_size / 1024.0, stats["files"]))
    print("manifest: %s" % sidecar)
    return 0


def info(repo):
    run_id, meta = fingerprint(repo)
    print("run_id:   %s" % run_id)
    print("head:     %s (%s)" % (meta["head"], meta["branch"]))
    print("dirty:    %s (%d changed, %d untracked)"
          % (meta["dirty"], meta["changed_files"], meta["untracked_files"]))
    print("repo:     %s" % meta["repo"])
    return 0


def _repo_root(arg):
    if arg:
        return pathlib.Path(arg).expanduser().resolve()
    return pathlib.Path(__file__).resolve().parent


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = ap.add_subparsers(dest="cmd", required=True)

    p_info = sub.add_parser("info", help="只打印 run_id / 指纹")
    p_info.add_argument("--repo", default=None)

    p_pack = sub.add_parser("pack", help="打包工作树")
    p_pack.add_argument("--repo", default=None)
    p_pack.add_argument("--out", default=None,
                        help="输出 tar.gz 路径；默认 ./raft-<run_id>.tar.gz")
    p_pack.add_argument("--include-build", action="store_true",
                        help="把 build/ 一起打进去（默认排除）")
    p_pack.add_argument("--include-bin", action="store_true",
                        help="把 bin/ 一起打进去（默认排除）")

    args = ap.parse_args(argv)
    repo = _repo_root(args.repo)
    if not repo.is_dir():
        print("repo 不存在: %s" % repo, file=sys.stderr)
        return 2
    if args.cmd == "info":
        return info(repo)
    return pack(repo, args.out, args.include_build, args.include_bin)


if __name__ == "__main__":
    sys.exit(main())
