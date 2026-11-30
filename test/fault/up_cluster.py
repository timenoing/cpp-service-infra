#!/usr/bin/env python3
"""启动/停止一个本地持久化 Raft 集群。

用法:
  python3 up_cluster.py up     [--nodes 3] [--base 7000] [--dir /tmp/raft-demo]
  python3 up_cluster.py status [--nodes 3] [--base 7000]
  python3 up_cluster.py down   [--dir /tmp/raft-demo]
"""

import argparse
import json
import os
import pathlib
import signal
import socket
import struct
import subprocess
import sys
import time

ROOT = pathlib.Path(__file__).resolve().parents[2]
BIN = ROOT / "bin"
HOST = "127.0.0.1"
OP_STATUS = 5


def recv_exact(s, n):
    buf = b""
    while len(buf) < n:
        chunk = s.recv(n - len(buf))
        if not chunk:
            raise EOFError("connection closed")
        buf += chunk
    return buf


def query(port, timeout=0.2):
    try:
        with socket.create_connection((HOST, port), timeout=timeout) as s:
            s.settimeout(timeout)
            body = struct.pack(">II", 0, 0) + bytes([OP_STATUS])
            s.sendall(struct.pack(">I", len(body)) + body)
            size = struct.unpack(">I", recv_exact(s, 4))[0]
            if size == 0 or size > (1 << 20):
                return None
            return json.loads(recv_exact(s, size).decode())
    except (OSError, EOFError, ValueError):
        return None


def wait_until(pred, timeout, step=0.05):
    end = time.time() + timeout
    while time.time() < end:
        if pred():
            return True
        time.sleep(step)
    return False


def port_busy(port):
    with socket.socket() as s:
        s.settimeout(0.1)
        return s.connect_ex((HOST, port)) == 0


def pid_alive(pid):
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


def cmd_up(a):
    logdir = pathlib.Path(a.dir)
    pidfile = logdir / "pids.json"
    if pidfile.exists():
        sys.exit("已有集群记录 %s，先执行 down" % pidfile)

    logdir.mkdir(parents=True, exist_ok=True)
    busy = [p for p in range(a.base, a.base + a.nodes + 1) if port_busy(p)]
    if busy:
        sys.exit("端口被占用: %s" % busy)

    env = dict(os.environ,
               RAFT_DATA_DIR=str(logdir / "data"),
               RAFT_PORT_BASE=str(a.base))
    procs = []

    def spawn(argv, logname):
        f = open(logdir / logname, "ab", buffering=0)
        p = subprocess.Popen(argv, stdout=f, stderr=subprocess.STDOUT,
                             env=env, start_new_session=True)
        f.close()
        procs.append(p)
        return p

    router = spawn([str(BIN / "raft_router"), str(a.nodes)], "router.log")
    nodes = [spawn([str(BIN / "raft_node"), str(i), str(a.nodes)],
                   "node%d.log" % i)
             for i in range(1, a.nodes + 1)]

    ready = wait_until(
        lambda: router.poll() is None and
                all(query(a.base + i) for i in range(1, a.nodes + 1)),
        10.0)
    if not ready:
        for p in procs:
            try:
                os.kill(p.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
        sys.exit("集群没起来，日志在 %s" % logdir)

    pidfile.write_text(json.dumps({
        "router": router.pid,
        "nodes": [p.pid for p in nodes],
        "base": a.base,
        "n": a.nodes,
    }))

    print("up: dir=%s base=%d nodes=%d" % (logdir, a.base, a.nodes))
    print("router log: %s" % (logdir / "router.log"))
    for i in range(1, a.nodes + 1):
        print("node%d log : %s" % (i, logdir / ("node%d.log" % i)))
        print("node%d disk: %s"
              % (i, logdir / "data" / ("node%d" % i) / "raftlog"))
    print()
    print("下一步:")
    print("  python3 put_and_watch.py put hello world")
    print("  python3 put_and_watch.py put --count 5 --prefix demo")
    print("  python3 put_and_watch.py watch --dir %s" % logdir)
    print("  python3 up_cluster.py down --dir %s" % logdir)


def cmd_down(a):
    logdir = pathlib.Path(a.dir)
    pidfile = logdir / "pids.json"
    if not pidfile.exists():
        print("没有 pids.json，无需停止")
        return

    info = json.loads(pidfile.read_text())
    pids = list(info.get("nodes", [])) + [info.get("router")]
    pids = [p for p in pids if p]

    for pid in pids:
        try:
            os.kill(pid, signal.SIGCONT)
        except ProcessLookupError:
            pass
        try:
            os.kill(pid, signal.SIGTERM)
        except ProcessLookupError:
            pass

    end = time.time() + 5.0
    while time.time() < end and any(pid_alive(p) for p in pids):
        time.sleep(0.1)

    for pid in pids:
        if pid_alive(pid):
            try:
                os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass

    pidfile.unlink()
    print("down: %s" % logdir)


def cmd_status(a):
    for i in range(1, a.nodes + 1):
        st = query(a.base + i)
        if not st:
            print("node%d: down" % i)
            continue
        print("node%d: role=%-9s term=%-4d last=%-4d commit=%-4d"
              % (i, st.get("role"), st.get("term"),
                 st.get("last_log_index"), st.get("commit_index")))


def main():
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)

    up = sub.add_parser("up")
    up.add_argument("--nodes", type=int, default=3)
    up.add_argument("--base", type=int, default=7000)
    up.add_argument("--dir", default="/tmp/raft-demo")
    up.set_defaults(fn=cmd_up)

    down = sub.add_parser("down")
    down.add_argument("--dir", default="/tmp/raft-demo")
    down.set_defaults(fn=cmd_down)

    st = sub.add_parser("status")
    st.add_argument("--nodes", type=int, default=3)
    st.add_argument("--base", type=int, default=7000)
    st.set_defaults(fn=cmd_status)

    a = ap.parse_args()
    a.fn(a)


if __name__ == "__main__":
    main()
