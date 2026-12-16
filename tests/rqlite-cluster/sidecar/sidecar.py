#!/usr/bin/env python3
"""Test sidecar for the stalwart-rqlite leader notifier.

Receives the JSON notifications Stalwart POSTs when this node gains or
loses rqlite leadership, records every one of them, and moves a floating
IP (VIP) onto or off this node's network interface.

Environment:
  LISTEN     address to listen on (default 127.0.0.1:9000)
  VIP        floating IP with prefix, e.g. 172.30.0.100/24 (optional)
  VIP_DEV    interface for the VIP (default eth0)
  AUTH       expected Authorization header value (optional)
  EVENT_LOG  file that receives one JSON line per notification
"""

import json
import os
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

LISTEN = os.environ.get("LISTEN", "127.0.0.1:9000")
VIP = os.environ.get("VIP", "")
VIP_DEV = os.environ.get("VIP_DEV", "eth0")
AUTH = os.environ.get("AUTH", "")
EVENT_LOG = os.environ.get("EVENT_LOG", "/state/events.jsonl")

lock = threading.Lock()


def run(*args):
    result = subprocess.run(args, capture_output=True, text=True)
    return result.returncode, (result.stdout + result.stderr).strip()


def set_vip(is_leader):
    if not VIP:
        return "no-vip"
    if is_leader:
        code, out = run("ip", "addr", "add", VIP, "dev", VIP_DEV)
        if code != 0 and "File exists" not in out and "already assigned" not in out:
            return f"add-failed: {out}"
        # Gratuitous ARP so neighbours update their caches right away.
        run("arping", "-U", "-c", "2", "-I", VIP_DEV, VIP.split("/")[0])
        return "added"
    code, out = run("ip", "addr", "del", VIP, "dev", VIP_DEV)
    if code != 0 and "Cannot assign" not in out and "not found" not in out:
        return f"del-failed: {out}"
    return "removed"


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        if AUTH and self.headers.get("Authorization") != AUTH:
            self.send_response(401)
            self.end_headers()
            return
        length = int(self.headers.get("Content-Length") or 0)
        try:
            event = json.loads(self.rfile.read(length))
        except ValueError:
            self.send_response(400)
            self.end_headers()
            return

        with lock:
            # Notifications are sent one at a time per node, so the latest
            # one always wins. (Sequence numbers restart with Stalwart.)
            vip = set_vip(bool(event.get("isLeader")))
            record = {"received": time.time(), "vip": vip, **event}
            with open(EVENT_LOG, "a") as fh:
                fh.write(json.dumps(record) + "\n")
            print(json.dumps(record), flush=True)

        self.send_response(204)
        self.end_headers()

    def log_message(self, *args):
        pass


def main():
    host, port = LISTEN.rsplit(":", 1)
    os.makedirs(os.path.dirname(EVENT_LOG), exist_ok=True)
    print(f"sidecar listening on {LISTEN}, vip={VIP or '-'}", flush=True)
    ThreadingHTTPServer((host, int(port)), Handler).serve_forever()


if __name__ == "__main__":
    sys.exit(main())
