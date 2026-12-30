"""Recording reverse proxy: forwards to Tempo, appends one JSON line per exchange."""
import base64, json, sys, urllib.request, urllib.error
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
UP, OUT = sys.argv[1], sys.argv[2]
KEEP = ("accept", "content-type", "x-scope-orgid", "user-agent", "accept-encoding")
class H(BaseHTTPRequestHandler):
    def do_GET(self):
        hdrs = {k: v for k, v in self.headers.items() if k.lower() not in ("host", "accept-encoding")}
        req = urllib.request.Request(UP + self.path, headers=hdrs)
        try:
            r = urllib.request.urlopen(req, timeout=30); st = r.status
        except urllib.error.HTTPError as e:
            r = e; st = e.code
        body = r.read(); ct = r.headers.get("Content-Type", "")
        rec = {"method": "GET", "path": self.path,
               "request_headers": {k: v for k, v in self.headers.items() if k.lower() in KEEP},
               "status": st, "response_content_type": ct}
        if "json" in ct or ct.startswith("text"):
            rec["response_body"] = body.decode("utf-8", "replace")
        else:
            rec["response_body_base64"] = base64.b64encode(body).decode()
        with open(OUT, "a") as f: f.write(json.dumps(rec) + "\n")
        self.send_response(st)
        if ct: self.send_header("Content-Type", ct)
        self.send_header("Content-Length", str(len(body))); self.end_headers(); self.wfile.write(body)
    def log_message(self, *a): pass
ThreadingHTTPServer(("0.0.0.0", int(sys.argv[3])), H).serve_forever()
