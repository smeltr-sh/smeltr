"""Takes what a smeltr HTTP destination sends and writes each record to a SQLite
table, keyed by its id.

The destination sends lines of JSON, one record per line. This answers 200 only once
every record is written, so smeltr counts nothing as delivered that is not. A record
sent twice replaces the first copy.

    TOKEN=... python3 write_alerts.py 8090 alerts.db
"""

import json
import os
import sqlite3
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

TOKEN = os.environ["TOKEN"]


class Intake(BaseHTTPRequestHandler):
    def do_POST(self):
        if self.headers.get("Authorization") != "Bearer " + TOKEN:
            return self.answer(401, "no token, or the wrong one")
        length = int(self.headers["Content-Length"])
        lines = self.rfile.read(length).splitlines()
        try:
            records = [json.loads(line) for line in lines]
            rows = [(record["id"], json.dumps(record)) for record in records]
        except (ValueError, KeyError, TypeError) as e:
            # The destination splits the request until the record at fault is
            # alone, and refuses only it.
            return self.answer(400, f"a record is not JSON with an id: {e}")
        try:
            with sqlite3.connect(DATABASE, timeout=5) as db:
                db.executemany(
                    "INSERT OR REPLACE INTO alerts (id, record) VALUES (?, ?)", rows
                )
        except sqlite3.OperationalError as e:
            # Not now: the destination waits and sends the request again.
            return self.answer(503, f"the database is busy: {e}")
        self.answer(200, "written")

    def answer(self, status, text):
        body = text.encode()
        self.send_response(status)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


if __name__ == "__main__":
    port, DATABASE = int(sys.argv[1]), sys.argv[2]
    with sqlite3.connect(DATABASE) as db:
        db.execute(
            "CREATE TABLE IF NOT EXISTS alerts (id TEXT PRIMARY KEY, record TEXT)"
        )
    ThreadingHTTPServer(("", port), Intake).serve_forever()
