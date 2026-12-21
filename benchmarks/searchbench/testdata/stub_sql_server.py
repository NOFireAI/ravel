#!/usr/bin/env python3
"""A stand-in for ravel-server's /api/v1/sql, for searchbench.test.sh.

    stub_sql_server.py DIR

Binds 127.0.0.1 on a free port and writes the port to DIR/port. Every POST
to /api/v1/sql is recorded: its body to DIR/request-<n>.json and its
Authorization header to DIR/auth-<n>.txt, n counting from 1. The answer is
DIR/response.json with the status code in DIR/status (200 when absent), both
read per request so a test can change them between calls. With DIR/delay, every
statement but SELECT 1 is answered that many seconds late. Any other path or
method is 404.
"""

import http.server
import json
import os
import sys
import time

DIR = sys.argv[1]


class Handler(http.server.BaseHTTPRequestHandler):
    count = 0

    def log_message(self, *_args):
        pass

    def do_POST(self):
        if self.path != "/api/v1/sql":
            self.send_error(404)
            return
        body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
        Handler.count += 1
        with open(os.path.join(DIR, f"request-{Handler.count}.json"), "wb") as f:
            f.write(body)
        with open(os.path.join(DIR, f"auth-{Handler.count}.txt"), "w") as f:
            f.write(self.headers.get("Authorization", ""))
        try:
            with open(os.path.join(DIR, "status")) as f:
                status = int(f.read().strip())
        except FileNotFoundError:
            status = 200
        with open(os.path.join(DIR, "response.json"), "rb") as f:
            payload = f.read()
        delay = os.path.join(DIR, "delay")
        if os.path.exists(delay) and json.loads(body).get("query") != "SELECT 1":
            with open(delay) as f:
                time.sleep(float(f.read()))
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        try:
            self.wfile.write(payload)
        except (BrokenPipeError, ConnectionResetError):
            pass  # the client gave up during the delay


def main():
    server = http.server.HTTPServer(("127.0.0.1", 0), Handler)
    tmp = os.path.join(DIR, "port.tmp")
    with open(tmp, "w") as f:
        f.write(str(server.server_address[1]))
    os.replace(tmp, os.path.join(DIR, "port"))
    server.serve_forever()


if __name__ == "__main__":
    main()
