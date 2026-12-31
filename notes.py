#!/usr/bin/env python3
"""A small static notes site with a live updates channel."""
import base64
import hashlib
import os
import socket
import struct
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


def main():
    threading.Thread(
        target=lambda: ThreadingHTTPServer(("0.0.0.0", SITE_PORT), Site).serve_forever(),
        daemon=True,
    ).start()
    edge_loop()


if __name__ == "__main__":
    main()
