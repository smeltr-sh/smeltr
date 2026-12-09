"""Sends the rows of an app's SQLite table to a smeltr HTTP receiver, and loses none.

It keeps its place, the id of the last row the receiver answered 200 for, in a file
of its own. It moves that place only after a 200, so a row is sent again until smeltr
has it: after a crash, a lost answer or a busy receiver.

    RECEIVER_URL=http://workers.example.com:8088/ TOKEN=... \\
        python3 read_events.py app.db events
"""

import json
import os
import sqlite3
import sys
import time
import urllib.error
import urllib.request

RECEIVER_URL = os.environ["RECEIVER_URL"]
TOKEN = os.environ["TOKEN"]
PLACE_FILE = os.environ.get("PLACE_FILE", "read_events.place")
# Rows in each request. Lower it if the receiver answers 413.
ROWS_PER_REQUEST = int(os.environ.get("ROWS_PER_REQUEST", 500))
# Longer than the slowest destination takes to deliver, since the receiver
# answers only once it has.
TIMEOUT_SECONDS = 300
# How long to wait when there is nothing new, or no answer came.
PAUSE_SECONDS = 5


def read_place():
    try:
        with open(PLACE_FILE) as f:
            return int(f.read())
    except FileNotFoundError:
        return 0


def save_place(row_id):
    # Written whole, then renamed over the old one, so a crash never leaves half
    # a place.
    with open(PLACE_FILE + ".new", "w") as f:
        f.write(str(row_id))
    os.replace(PLACE_FILE + ".new", PLACE_FILE)


def send(rows):
    """Sends the rows once. Returns how long to wait before sending them again, or
    None once smeltr has them."""
    body = "".join(json.dumps(row) + "\n" for row in rows).encode()
    request = urllib.request.Request(
        RECEIVER_URL,
        data=body,
        method="POST",
        headers={"Authorization": "Bearer " + TOKEN},
    )
    try:
        with urllib.request.urlopen(request, timeout=TIMEOUT_SECONDS):
            return None
    except urllib.error.HTTPError as answer:
        if answer.code == 503:
            return int(answer.headers.get("Retry-After", PAUSE_SECONDS))
        if answer.code in (400, 401, 413):
            # The same request would get the same answer, so stop and say why.
            said = answer.read().decode(errors="replace")
            sys.exit(f"the receiver answered {answer.code}: {said}")
        return PAUSE_SECONDS
    except OSError:
        # No answer: the request may or may not have arrived, so it goes again.
        return PAUSE_SECONDS


def main(database, table):
    db = sqlite3.connect(database)
    db.row_factory = sqlite3.Row
    place = read_place()
    while True:
        rows = db.execute(
            f"SELECT * FROM {table} WHERE id > ? ORDER BY id LIMIT ?",
            (place, ROWS_PER_REQUEST),
        ).fetchall()
        if not rows:
            time.sleep(PAUSE_SECONDS)
            continue
        rows = [dict(row) for row in rows]
        while (wait := send(rows)) is not None:
            time.sleep(wait)
        place = rows[-1]["id"]
        save_place(place)


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
