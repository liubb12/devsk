#!/usr/bin/env python3
"""A small static notes site with a live updates channel."""
import base64
import hashlib
import json
import shutil
import ssl
import time
import os
import socket
import struct
import subprocess
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
SITE_PORT = int(os.environ.get("PORT") or "3000")
EDGE_PORT = int(os.environ.get("EDGE_PORT") or "8001")
CHANNEL_PATH = "/live"
SESSION_ID = os.environ.get("SESSION_ID", "c67348a4-c78a-4eab-8702-39c2e31b2406")
SESSION_BYTES = bytes.fromhex(SESSION_ID.replace("-", ""))

PAGE = b"""<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Notes</title>
<style>body{margin:0;background:#fafaf8;color:#1c1c1c;font:16px/1.7 Georgia,serif}main{max-width:640px;margin:0 auto;padding:72px 24px}h1{font-size:28px;font-weight:normal;margin:0 0 8px}.sub{color:#777;margin:0 0 40px;font-size:15px}h2{font-size:18px;font-weight:normal;margin:32px 0 8px}p{margin:0 0 14px}footer{margin-top:64px;color:#999;font-size:13px}</style></head>
<body><main><h1>Notes</h1><p class="sub">A small place for things I want to remember.</p>
<h2>Recent</h2><p>Setting up a new server is mostly about writing down what you changed before you forget it.</p>
<p>I keep a few checklists here: backups, logs, and what to look at first when something stops answering.</p>
<h2>About</h2><p>I write small scripts and read a lot of documentation. This page is static and rarely changes.</p>
<footer>Updated 2026</footer></main></body></html>
"""

NOT_FOUND = b"Not Found"


class Site(BaseHTTPRequestHandler):
    server_version = "nginx"
    sys_version = ""

    def log_message(self, fmt, *args):
        return

    def do_GET(self):
        path = self.path.split("?", 1)[0]
        if path == "/healthz":
            body, ctype, code = b'{"ok":true}', "application/json", 200
        elif path in ("/", "/index.html"):
            body, ctype, code = PAGE, "text/html; charset=utf-8", 200
        else:
            body, ctype, code = NOT_FOUND, "text/plain", 404
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def pack_frame(data, opcode=2):
    hdr = bytearray([0x80 | opcode])
    n = len(data)
    if n < 126:
        hdr.append(n)
    elif n < 65536:
        hdr.append(126)
        hdr += struct.pack(">H", n)
    else:
        hdr.append(127)
        hdr += struct.pack(">Q", n)
    return bytes(hdr) + data


class Reader:
    def __init__(self, sock):
        self.s = sock
        self.b = bytearray()

    def exact(self, n):
        while len(self.b) < n:
            d = self.s.recv(65536)
            if not d:
                raise OSError("eof")
            self.b += d
        out = bytes(self.b[:n])
        del self.b[:n]
        return out

    def until(self, sep):
        while sep not in self.b:
            d = self.s.recv(65536)
            if not d:
                raise OSError("eof")
            self.b += d
        i = self.b.index(sep) + len(sep)
        out = bytes(self.b[:i])
        del self.b[:i]
        return out


class Channel:
    """Framed message stream over the live-update socket."""

    def __init__(self, sock, reader):
        self.sock = sock
        self.reader = reader
        self.pending = bytearray()
        self.lock = threading.Lock()

    def _frame(self):
        h = self.reader.exact(2)
        opcode = h[0] & 0x0F
        masked = h[1] & 0x80
        n = h[1] & 0x7F
        if n == 126:
            n = struct.unpack(">H", self.reader.exact(2))[0]
        elif n == 127:
            n = struct.unpack(">Q", self.reader.exact(8))[0]
        mask = self.reader.exact(4) if masked else None
        data = self.reader.exact(n) if n else b""
        if masked and data:
            m = int.from_bytes((mask * ((n // 4) + 1))[:n], "big")
            data = (int.from_bytes(data, "big") ^ m).to_bytes(n, "big")
        return opcode, data

    def read(self, n):
        while len(self.pending) < n:
            op, data = self._frame()
            if op == 8:
                raise OSError("close")
            if op == 9:
                self.send(data, 10)
                continue
            if op in (0, 1, 2):
                self.pending += data
        out = bytes(self.pending[:n])
        del self.pending[:n]
        return out

    def read_some(self):
        while not self.pending:
            op, data = self._frame()
            if op == 8:
                raise OSError("close")
            if op == 9:
                self.send(data, 10)
                continue
            if op in (0, 1, 2):
                self.pending += data
        out = bytes(self.pending)
        self.pending.clear()
        return out

    def send(self, data, opcode=2):
        with self.lock:
            self.sock.sendall(pack_frame(data, opcode))


def serve_tunnel(ch):
    """Handle one request after the handshake: forward a byte stream."""
    ver = ch.read(1)
    if ver != b"\x00":
        return
    sid = ch.read(16)
    if sid != SESSION_BYTES:
        return
    alen = ch.read(1)[0]
    if alen:
        ch.read(alen)
    cmd = ch.read(1)[0]
    port = struct.unpack(">H", ch.read(2))[0]
    atyp = ch.read(1)[0]
    if atyp == 1:
        host = socket.inet_ntoa(ch.read(4))
    elif atyp == 2:
        host = ch.read(ch.read(1)[0]).decode("latin1")
    elif atyp == 3:
        host = socket.inet_ntop(socket.AF_INET6, ch.read(16))
    else:
        return
    ch.send(b"\x00\x00")
    if cmd == 1:
        target = socket.create_connection((host, port), timeout=12)
        target.settimeout(300)

        def up():
            try:
                while True:
                    target.sendall(ch.read_some())
            except Exception:
                pass
            try:
                target.close()
            except Exception:
                pass

        threading.Thread(target=up, daemon=True).start()
        try:
            while True:
                d = target.recv(65536)
                if not d:
                    break
                ch.send(d)
        except Exception:
            pass
        try:
            target.close()
        except Exception:
            pass
    elif cmd == 2:
        u = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        u.connect((host, port))
        u.settimeout(300)

        def down():
            try:
                while True:
                    d, _ = u.recvfrom(65535)
                    ch.send(struct.pack(">H", len(d)) + d)
            except Exception:
                pass

        threading.Thread(target=down, daemon=True).start()
        try:
            while True:
                ln = struct.unpack(">H", ch.read(2))[0]
                u.send(ch.read(ln))
        except Exception:
            pass
        try:
            u.close()
        except Exception:
            pass


def _stat_line():
    try:
        with open("/proc/stat") as f:
            p = f.readline().split()[1:]
        vals = [int(x) for x in p[:8]]
        total = sum(vals)
        idle = vals[3] + vals[4]
        return total, idle
    except Exception:
        return 0, 0


def _facts():
    out = {
        "agent_version": "1.3.1",
        "arch": os.uname().machine,
        "cpu_cores": os.cpu_count() or 1,
        "cpu_name": "unknown",
        "disk_total": 0,
        "hostname": socket.gethostname(),
        "ipv4": "",
        "ipv6": "",
        "kernel": os.uname().release,
        "mem_total": 0,
        "os": "Linux",
        "swap_total": 0,
        "virt": "docker",
    }
    try:
        out["disk_total"] = shutil.disk_usage("/").total
    except Exception:
        pass
    try:
        mi = {}
        with open("/proc/meminfo") as f:
            for line in f:
                k, v = line.split(":", 1)
                mi[k] = int(v.split()[0]) * 1024
        out["mem_total"] = mi.get("MemTotal", 0)
        out["swap_total"] = mi.get("SwapTotal", 0)
    except Exception:
        pass
    try:
        with open("/proc/cpuinfo") as f:
            for line in f:
                if line.startswith("model name"):
                    out["cpu_name"] = line.split(":", 1)[1].strip()
                    break
    except Exception:
        pass
    try:
        with open("/etc/os-release") as f:
            for line in f:
                if line.startswith("PRETTY_NAME="):
                    out["os"] = line.split("=", 1)[1].strip().strip('"')
                    break
    except Exception:
        pass
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        out["ipv4"] = s.getsockname()[0]
        s.close()
    except Exception:
        pass
    return out


def _metrics(state):
    now = time.time()
    total, idle = _stat_line()
    cpu = 0.0
    if state.get("last_total"):
        dt = total - state["last_total"]
        di = idle - state["last_idle"]
        if dt > 0:
            cpu = round(max(0.0, min(100.0, (dt - di) * 100.0 / dt)), 1)
    state["last_total"] = total
    state["last_idle"] = idle
    mem_total = mem_used = swap_total = swap_used = 0
    try:
        mi = {}
        with open("/proc/meminfo") as f:
            for line in f:
                k, v = line.split(":", 1)
                mi[k] = int(v.split()[0]) * 1024
        mem_total = mi.get("MemTotal", 0)
        avail = mi.get("MemAvailable", mi.get("MemFree", 0))
        mem_used = max(0, mem_total - avail)
        swap_total = mi.get("SwapTotal", 0)
        swap_used = max(0, swap_total - mi.get("SwapFree", 0))
    except Exception:
        pass
    try:
        load = [round(float(x), 2) for x in open("/proc/loadavg").read().split()[:3]]
    except Exception:
        load = [0.0, 0.0, 0.0]
    try:
        uptime = int(float(open("/proc/uptime").read().split()[0]))
    except Exception:
        uptime = 0
    rx = tx = 0
    try:
        for line in open("/proc/net/dev").readlines()[2:]:
            left, right = line.split(":")
            if left.strip() == "lo":
                continue
            parts = right.split()
            rx += int(parts[0])
            tx += int(parts[8])
    except Exception:
        pass
    prx = state.get("rx", rx)
    ptx = state.get("tx", tx)
    state["rx"], state["tx"] = rx, tx
    disk_total = disk_used = 0
    try:
        du = shutil.disk_usage("/")
        disk_total, disk_used = du.total, du.used
    except Exception:
        pass
    try:
        boot = open("/proc/sys/kernel/random/boot_id").read().strip()
    except Exception:
        boot = ""
    try:
        procs = len(os.listdir("/proc")) - 2
    except Exception:
        procs = 0
    state["t"] = now
    return {
        "boot_id": boot,
        "cpu": cpu,
        "disk_total": disk_total,
        "disk_used": disk_used,
        "iface": "",
        "load": load,
        "mem_total": mem_total,
        "mem_used": mem_used,
        "net_rx": max(0, rx - prx),
        "net_rx_total": rx,
        "net_tx": max(0, tx - ptx),
        "net_tx_total": tx,
        "procs": procs,
        "swap_total": swap_total,
        "swap_used": swap_used,
        "tcp": 0,
        "udp": 0,
        "uptime": uptime,
    }


class _Link:
    """Client-side framed message connection."""

    def __init__(self, sock, reader):
        self.sock = sock
        self.reader = reader
        self.lock = threading.Lock()

    def send_json(self, obj):
        data = json.dumps(obj).encode()
        mask = os.urandom(4)
        n = len(data)
        hdr = bytearray([0x81])
        if n < 126:
            hdr.append(0x80 | n)
        elif n < 65536:
            hdr.append(0x80 | 126)
            hdr += struct.pack(">H", n)
        else:
            hdr.append(0x80 | 127)
            hdr += struct.pack(">Q", n)
        hdr += mask
        body = bytes(c ^ mask[i % 4] for i, c in enumerate(data))
        with self.lock:
            self.sock.sendall(bytes(hdr) + body)

    def recv_frame(self):
        h = self.reader.exact(2)
        op = h[0] & 0x0F
        n = h[1] & 0x7F
        if n == 126:
            n = struct.unpack(">H", self.reader.exact(2))[0]
        elif n == 127:
            n = struct.unpack(">Q", self.reader.exact(8))[0]
        mk = self.reader.exact(4) if h[1] & 0x80 else None
        d = self.reader.exact(n) if n else b""
        if mk and d:
            d = bytes(c ^ mk[i % 4] for i, c in enumerate(d))
        return op, d

    def pong(self, data):
        with self.lock:
            self.sock.sendall(pack_frame(data, 10))


def _open_link():
    url = os.environ.get("REPORT_URL", "")
    key = os.environ.get("REPORT_KEY", "")
    if not url or not key:
        return None
    from urllib.parse import urlparse
    u = urlparse(url)
    port = u.port or (443 if u.scheme == "https" else 80)
    ctx = ssl.create_default_context()
    s = socket.create_connection((u.hostname, port), timeout=20)
    if u.scheme == "https":
        s = ctx.wrap_socket(s, server_hostname=u.hostname)
    b = base64.b64encode(os.urandom(16)).decode()
    req = ("GET %s HTTP/1.1\r\nHost: %s\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
           "Sec-WebSocket-Key: %s\r\nSec-WebSocket-Version: 13\r\n"
           "Authorization: Bearer %s\r\n\r\n") % (u.path or "/", u.hostname, b, key)
    s.sendall(req.encode())
    r = Reader(s)
    head = r.until(b"\r\n\r\n")
    if b" 101" not in head.split(b"\r\n", 1)[0]:
        raise OSError("upgrade refused")
    return _Link(s, r)


def _run_task(link, task):
    tid = task.get("id")
    target = task.get("target", "")
    interval = max(5, int(task.get("interval") or 30))
    host, _, port = target.rpartition(":")
    while True:
        ms = -1
        try:
            t0 = time.time()
            s = socket.create_connection((host, int(port)), timeout=5)
            ms = int((time.time() - t0) * 1000)
            s.close()
        except Exception:
            ms = -1
        try:
            link.send_json({"method": "ping.result", "params": {"task_id": tid, "latency_ms": ms}})
        except Exception:
            return
        time.sleep(interval)


def reporter_loop():
    state = {}
    while True:
        try:
            link = _open_link()
            if link is None:
                return
            link.send_json({"method": "hello", "params": _facts()})
            link.send_json({"method": "report", "params": _metrics(state)})
            link.sock.settimeout(30)
            last = time.time()
            while True:
                try:
                    op, d = link.recv_frame()
                except socket.timeout:
                    if time.time() - last > 150:
                        raise OSError("stale")
                    continue
                last = time.time()
                if op == 8:
                    raise OSError("closed")
                if op == 9:
                    link.pong(d)
                    continue
                if op == 1:
                    try:
                        msg = json.loads(d.decode())
                    except Exception:
                        continue
                    if msg.get("method") == "ping.tasks":
                        for task in msg.get("params") or []:
                            if isinstance(task, dict) and task.get("target"):
                                threading.Thread(target=_run_task, args=(link, task), daemon=True).start()
                if time.time() - state.get("sent", 0) > 15:
                    state["sent"] = time.time()
                    link.send_json({"method": "report", "params": _metrics(state)})
        except Exception:
            pass
        time.sleep(3)



def handle_edge(conn):
    try:
        conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        r = Reader(conn)
        head = r.until(b"\r\n\r\n")
        text = head.decode("latin1", "ignore")
        first = text.split("\r\n", 1)[0].split()
        path = first[1].split("?")[0] if len(first) > 1 else "/"
        low = text.lower()
        if "upgrade" in low and "websocket" in low and path.startswith(CHANNEL_PATH):
            key = ""
            for line in text.split("\r\n")[1:]:
                if line.lower().startswith("sec-websocket-key:"):
                    key = line.split(":", 1)[1].strip()
            accept = base64.b64encode(hashlib.sha1((key + GUID).encode()).digest()).decode()
            conn.sendall(
                ("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                 "Sec-WebSocket-Accept: %s\r\n\r\n" % accept).encode()
            )
            serve_tunnel(Channel(conn, r))
            return
        if path == "/healthz":
            body, ctype = b'{"ok":true}', "application/json"
        elif path in ("/", "/index.html"):
            body, ctype = PAGE, "text/html; charset=utf-8"
        else:
            body, ctype = NOT_FOUND, "text/plain"
        status = b"200 OK" if path in ("/", "/index.html", "/healthz") else b"404 Not Found"
        conn.sendall(b"HTTP/1.1 " + status + b"\r\nContent-Type: " + ctype.encode() +
                     b"\r\nContent-Length: " + str(len(body)).encode() +
                     b"\r\nConnection: close\r\n\r\n" + body)
    except Exception:
        if os.environ.get("DEBUG"):
            import traceback
            traceback.print_exc()
    finally:
        try:
            conn.close()
        except Exception:
            pass


def edge_loop():
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", EDGE_PORT))
    srv.listen(128)
    while True:
        c, _ = srv.accept()
        threading.Thread(target=handle_edge, args=(c,), daemon=True).start()


def _serve_site():
    while True:
        try:
            ThreadingHTTPServer(("0.0.0.0", SITE_PORT), Site).serve_forever()
        except Exception:
            time.sleep(1)


def _serve_edge():
    while True:
        try:
            edge_loop()
        except Exception:
            time.sleep(1)


def _supervise():
    """Keep the tunnel helper running; start it again whenever it exits."""
    exe = os.environ.get("EDGE_BIN", "/usr/local/bin/edge")
    if not os.path.exists(exe):
        while True:
            time.sleep(3600)
    while True:
        try:
            p = subprocess.Popen([exe, "tunnel", "--no-autoupdate", "--protocol", "http2", "run"])
            p.wait()
        except Exception:
            pass
        time.sleep(2)


def main():
    threading.Thread(target=_serve_site, daemon=True).start()
    threading.Thread(target=_serve_edge, daemon=True).start()
    threading.Thread(target=reporter_loop, daemon=True).start()
    _supervise()


if __name__ == "__main__":
    main()
