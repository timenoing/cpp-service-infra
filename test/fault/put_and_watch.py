#!/usr/bin/env python3
"""往集群里放数据，并观察每个节点的落盘 raftlog。

用法:
  python3 put_and_watch.py repl
  python3 put_and_watch.py net --delay 30
  python3 put_and_watch.py net --drop 0.1 --delay 20
  python3 put_and_watch.py net --reset
  python3 put_and_watch.py put hello world
  python3 put_and_watch.py put --count 20 --prefix demo
  python3 put_and_watch.py watch --dir /tmp/raft-demo --interval 0.5
  python3 put_and_watch.py watch --once
"""

import argparse
import json
import pathlib
import socket
import struct
import sys
import time

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from raftlog import read_log          # noqa: E402

HOST = "127.0.0.1"
OP_STATUS = 5
OP_PROPOSE = 6
OP_SET_IMPAIR = 0xF0
OP_RESET = 0xF3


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


def statuses(base, nodes):
    return {i: query(base + i) for i in range(1, nodes + 1)}


def find_leader(base, nodes, timeout=5.0):
    end = time.time() + timeout
    while time.time() < end:
        st = statuses(base, nodes)
        leaders = [(i, s) for i, s in st.items()
                   if s and s.get("role") == "leader"]
        if len(leaders) == 1:
            return leaders[0]
        time.sleep(0.05)
    return None, None


def send_propose(port, data):
    body = struct.pack(">II", 0, 0) + bytes([OP_PROPOSE]) + data.encode()
    with socket.create_connection((HOST, port), timeout=1.0) as s:
        s.sendall(struct.pack(">I", len(body)) + body)


def send_control(base, op, body=b""):
    payload = struct.pack(">II", 0, 0) + bytes([op]) + body
    with socket.create_connection((HOST, base), timeout=1.0) as s:
        s.settimeout(1.0)
        s.sendall(struct.pack(">I", len(payload)) + payload)
        try:
            recv_exact(s, 4)
        except (OSError, EOFError):
            pass


def cmd_net(a):
    if a.reset:
        send_control(a.base, OP_RESET)
        print("network reset")
        return
    if not 0.0 <= a.drop <= 1.0:
        raise SystemExit("drop 必须在 0..1")
    send_control(a.base, OP_SET_IMPAIR,
                 struct.pack(">II", int(round(a.drop * 1000)), a.delay))
    print("impairment: drop=%.1f%% delay=0..%dms"
          % (a.drop * 100.0, a.delay))


def put_one(base, nodes, data, timeout=3.0):
    for _ in range(4):
        lead, st = find_leader(base, nodes)
        if lead is None:
            time.sleep(0.2)
            continue
        before = st["last_log_index"]
        send_propose(base + lead, data)
        ok = wait_until(
            lambda: (query(base + lead) or {}).get("last_log_index", -1) > before,
            timeout)
        if ok:
            st2 = query(base + lead) or {}
            return lead, st2.get("last_log_index"), st2.get("last_log_term")
        time.sleep(0.1)
    raise RuntimeError("提案没进日志: %r" % data)


def disk_path(logdir, i):
    return pathlib.Path(logdir) / "data" / ("node%d" % i) / "raftlog"


def show_once(logdir, base, nodes, tail):
    st = statuses(base, nodes)
    print("time=%s" % time.strftime("%H:%M:%S"))
    print("%-6s %-9s %-5s %-6s %-6s %-8s %s"
          % ("node", "role", "term", "mem", "commit", "disk", "last entries"))
    for i in range(1, nodes + 1):
        s = st.get(i) or {}
        role = s.get("role", "down")
        term = s.get("term", "-")
        mem = s.get("last_log_index", "-")
        commit = s.get("commit_index", "-")
        path = disk_path(logdir, i)
        try:
            entries = read_log(path)
            disk = len(entries)
            size = path.stat().st_size
            shown = entries[-tail:] if tail > 0 else []
            last = "  ".join("%d:%s" % (idx, msg.decode("utf-8", "replace"))
                             for idx, _term, msg in shown)
            detail = "size=%d  %s" % (size, last)
        except FileNotFoundError:
            disk = "-"
            detail = "no file yet"
        except (AssertionError, OSError) as e:
            disk = "?"
            detail = "partial/error: %s" % e

        print("%-6s %-9s %-5s %-6s %-6s %-8s %s"
              % ("node%d" % i, role, term, mem, commit, disk, detail))
    print()


def cmd_put(a):
    if a.messages:
        items = list(a.messages)
    else:
        items = ["%s-%d" % (a.prefix, k) for k in range(a.count)]

    for data in items:
        lead, idx, term = put_one(a.base, a.nodes, data)
        print("put %-16s -> node%d index=%s term=%s"
              % (repr(data), lead, idx, term))
        if a.interval:
            time.sleep(a.interval)


def cmd_repl(a):
    print("输入消息回车即投入 leader；:q 退出，:status 看节点，:watch 看一次落盘")
    while True:
        try:
            line = input("msg> ")
        except (EOFError, KeyboardInterrupt):
            print()
            return
        text = line.strip()
        if not text:
            continue
        if text in (":q", ":quit", "quit", "exit"):
            return
        if text == ":status":
            for i in range(1, a.nodes + 1):
                st = query(a.base + i)
                if not st:
                    print("node%d: down" % i)
                else:
                    print("node%d: role=%-9s term=%-4d last=%-4d commit=%-4d"
                          % (i, st.get("role"), st.get("term"),
                             st.get("last_log_index"), st.get("commit_index")))
            continue
        if text == ":watch":
            show_once(a.dir, a.base, a.nodes, 5)
            continue
        try:
            lead, idx, term = put_one(a.base, a.nodes, text)
        except Exception as e:
            print("  失败: %s" % e)
            continue
        print("  -> node%d index=%s term=%s" % (lead, idx, term))


def cmd_watch(a):
    while True:
        show_once(a.dir, a.base, a.nodes, a.tail)
        if a.once:
            return
        time.sleep(a.interval)


def main():
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)

    put = sub.add_parser("put")
    put.add_argument("messages", nargs="*")
    put.add_argument("--count", type=int, default=1)
    put.add_argument("--prefix", default="msg")
    put.add_argument("--interval", type=float, default=0.3)
    put.add_argument("--nodes", type=int, default=3)
    put.add_argument("--base", type=int, default=7000)
    put.set_defaults(fn=cmd_put)

    net = sub.add_parser("net")
    net.add_argument("--drop", type=float, default=0.0)
    net.add_argument("--delay", type=int, default=0)
    net.add_argument("--reset", action="store_true")
    net.add_argument("--base", type=int, default=7000)
    net.set_defaults(fn=cmd_net)

    repl = sub.add_parser("repl")
    repl.add_argument("--nodes", type=int, default=3)
    repl.add_argument("--base", type=int, default=7000)
    repl.add_argument("--dir", default="/tmp/raft-demo")
    repl.set_defaults(fn=cmd_repl)

    watch = sub.add_parser("watch")
    watch.add_argument("--dir", default="/tmp/raft-demo")
    watch.add_argument("--nodes", type=int, default=3)
    watch.add_argument("--base", type=int, default=7000)
    watch.add_argument("--interval", type=float, default=0.5)
    watch.add_argument("--tail", type=int, default=5)
    watch.add_argument("--once", action="store_true")
    watch.set_defaults(fn=cmd_watch)

    a = ap.parse_args()
    a.fn(a)


if __name__ == "__main__":
    main()
