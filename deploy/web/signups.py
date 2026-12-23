import os
import re
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT = Path("/data")
KEY = re.compile(r"/signups/\d{4}-\d{2}-\d{2}/[A-Za-z0-9][A-Za-z0-9.-]*\.json")
MAX_BYTES = 2048


class Handler(BaseHTTPRequestHandler):
    def do_PUT(self):
        length = self.headers.get("Content-Length", "")
        if not length.isdigit() or int(length) > MAX_BYTES:
            self.send_error(413)
            return
        path = self.path.split("?", 1)[0]
        if not KEY.fullmatch(path):
            self.send_error(400)
            return
        body = self.rfile.read(int(length))
        dest = ROOT / path.lstrip("/")
        dest.parent.mkdir(parents=True, exist_ok=True)
        try:
            with open(dest, "xb") as f:
                f.write(body)
        except FileExistsError:
            self.send_error(409)
            return
        self.send_response(200)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def refuse(self):
        self.send_error(405)

    do_GET = do_HEAD = do_POST = do_DELETE = do_PATCH = do_OPTIONS = refuse


ThreadingHTTPServer(("0.0.0.0", int(os.environ.get("PORT", "8000"))), Handler).serve_forever()
