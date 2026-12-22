"""Hourly snapshot of all live Kick streams (official Kick API) into a compact SQLite history.

    python3 collect.py history.sqlite

Needs KICK_CLIENT_ID and KICK_CLIENT_SECRET in the environment. Standard library only.
"""
import json
import os
import re
import sqlite3
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

API = "https://api.kick.com/public"
AUTH = "https://id.kick.com/oauth/token"
UA = "kick-live-history/1.0"
TTL_DAYS = 60            # how long history is kept
MIN_VIEWERS = 5          # smaller streams are not stored
MAX_PAGES = 200
INFO_DAYS = 7            # channel details are refreshed this often
INFO_MAX = 20000         # channels per run
INFO_SECONDS = 900       # time budget for channel details

SCHEMA = """
CREATE TABLE IF NOT EXISTS channels(id INTEGER PRIMARY KEY, slug TEXT UNIQUE, lang TEXT, title TEXT,
  descr TEXT, subs INTEGER, info_ts INTEGER);
CREATE TABLE IF NOT EXISTS cats(id INTEGER PRIMARY KEY, name TEXT UNIQUE);
CREATE TABLE IF NOT EXISTS sessions(ch INTEGER, started INTEGER, seen INTEGER, n INTEGER, total INTEGER,
  peak INTEGER, last INTEGER, PRIMARY KEY(ch, started)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS session_cats(ch INTEGER, started INTEGER, cat INTEGER, n INTEGER,
  PRIMARY KEY(ch, started, cat)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS snaps(ts INTEGER PRIMARY KEY, live INTEGER);
PRAGMA user_version=1;
"""


class ApiError(Exception):
    def __init__(self, msg, code=0):
        super().__init__(msg)
        self.code = code


_token = None


def token():
    global _token
    if not _token:
        body = urllib.parse.urlencode({"grant_type": "client_credentials", "client_id": os.environ["KICK_CLIENT_ID"],
                                       "client_secret": os.environ["KICK_CLIENT_SECRET"]}).encode()
        req = urllib.request.Request(AUTH, body, {"Content-Type": "application/x-www-form-urlencoded", "User-Agent": UA})
        for attempt in range(4):
            try:
                with urllib.request.urlopen(req, timeout=30) as r:
                    _token = json.load(r)["access_token"]
                    break
            except urllib.error.HTTPError as e:
                if attempt == 3 or (e.code < 500 and e.code != 429):
                    raise ApiError(f"Kick did not issue a token (HTTP {e.code})", e.code) from None
            except OSError as e:
                if attempt == 3:
                    raise ApiError(f"Kick is not responding: {type(e).__name__}") from None
            time.sleep(3 * (attempt + 1))
    return _token


def api(path, params):
    global _token
    url = f"{API}{path}?" + urllib.parse.urlencode(params)
    for attempt in range(6):
        last = attempt == 5
        req = urllib.request.Request(url, headers={"Authorization": f"Bearer {token()}", "Accept": "application/json",
                                                   "User-Agent": UA})
        pause = 2.0 * (attempt + 1)
        try:
            with urllib.request.urlopen(req, timeout=60) as r:
                return json.load(r)
        except urllib.error.HTTPError as e:
            if e.code == 401 and attempt == 0:
                _token = None
                continue
            if last or (e.code < 500 and e.code != 429):
                raise ApiError(f"Kick API error on {path} (HTTP {e.code})", e.code) from None
            try:
                pause = max(pause, float(e.headers.get("Retry-After") or 0))
            except ValueError:
                pass
        except (OSError, ValueError) as e:
            if last:
                raise ApiError(f"Kick is not responding on {path}: {type(e).__name__}") from None
        time.sleep(min(pause, 60))


def epoch(iso, default):
    try:
        t = datetime.fromisoformat((iso or "").replace("Z", "+00:00"))
        t = t if t.tzinfo else t.replace(tzinfo=timezone.utc)
        return int(t.timestamp()) if t.year > 2000 else default
    except ValueError:
        return default


def live_streams():
    streams, cursor = {}, None
    for _ in range(MAX_PAGES):
        d = api("/v2/livestreams", [("limit", 1000)] + ([("cursor", cursor)] if cursor else []))
        data = d.get("data") or []
        for s in data:
            streams[s.get("id")] = s
        nxt = (d.get("pagination") or {}).get("next_cursor")
        if not data or not nxt or nxt == cursor:
            break
        cursor = nxt
    return list(streams.values())


def add_session(con, slug, lang, title, started, seen, n, total, peak, last, cats):
    con.execute("INSERT INTO channels(slug, lang, title) VALUES(?,?,?) ON CONFLICT(slug) DO UPDATE SET"
                " lang=CASE WHEN excluded.lang<>'' THEN excluded.lang ELSE lang END, title=excluded.title",
                (slug, lang, title))
    ch = con.execute("SELECT id FROM channels WHERE slug=?", (slug,)).fetchone()[0]
    con.execute("INSERT INTO sessions VALUES(?,?,?,?,?,?,?) ON CONFLICT(ch, started) DO UPDATE SET"
                " seen=max(seen, excluded.seen), n=n+excluded.n, total=total+excluded.total,"
                " peak=max(peak, excluded.peak), last=excluded.last", (ch, started, seen, n, total, peak, last))
    for name, k in cats:
        con.execute("INSERT OR IGNORE INTO cats(name) VALUES(?)", (name,))
        cat = con.execute("SELECT id FROM cats WHERE name=?", (name,)).fetchone()[0]
        con.execute("INSERT INTO session_cats VALUES(?,?,?,?) ON CONFLICT(ch, started, cat) DO UPDATE SET"
                    " n=n+excluded.n", (ch, started, cat, k))


def record(con, streams, now):
    kept = 0
    with con:
        for s in streams:
            slug = ((s.get("channel") or {}).get("slug") or "").lower()
            v = int(s.get("viewer_count") or 0)
            if not slug or v < MIN_VIEWERS:
                continue
            kept += 1
            cat = (s.get("category") or {}).get("name")
            lang = re.split(r"[-_]", s.get("language_code") or "")[0].upper()
            # without a start time the current day keeps repeated snapshots in one session
            started = epoch(s.get("started_at"), now - now % 86400)
            add_session(con, slug, lang, (s.get("title") or "")[:200], started, now, 1, v, v, v,
                        [(cat, 1)] if cat else [])
        con.execute("INSERT OR REPLACE INTO snaps VALUES(?,?)", (now, len(streams)))
    return kept


def cleanup(con, now):
    old = now - TTL_DAYS * 86400
    with con:
        con.execute("DELETE FROM session_cats WHERE (ch, started) IN (SELECT ch, started FROM sessions WHERE seen<?)", (old,))
        con.execute("DELETE FROM sessions WHERE seen<?", (old,))
        con.execute("DELETE FROM channels WHERE id NOT IN (SELECT ch FROM sessions)")
        con.execute("DELETE FROM snaps WHERE ts<?", (old,))


def update_info(con, now):
    """Channel description and subscriber count, for new channels and those not refreshed for a week."""
    todo = [r[0] for r in con.execute(
        "SELECT slug FROM channels WHERE info_ts IS NULL OR info_ts<? ORDER BY info_ts IS NOT NULL, info_ts LIMIT ?",
        (now - INFO_DAYS * 86400, INFO_MAX))]
    t0, done = time.time(), 0

    def load(chunk):
        try:
            return api("/v1/channels", [("slug", s) for s in chunk]).get("data") or []
        except ApiError as e:
            if e.code not in (400, 404):
                raise
            if len(chunk) == 1:
                return []
            mid = len(chunk) // 2              # one bad slug must not lose the whole batch
            return load(chunk[:mid]) + load(chunk[mid:])

    for i in range(0, len(todo), 50):
        if time.time() - t0 > INFO_SECONDS:
            break
        chunk = todo[i:i + 50]
        try:
            found = {(c.get("slug") or "").lower(): c for c in load(chunk)}
        except ApiError as e:                  # the snapshot itself is already saved
            print(f"::warning::channel details stopped: {e}")
            break
        with con:
            for slug in chunk:
                c = found.get(slug) or {}
                descr = re.sub(r"\s+", " ", c.get("channel_description") or "").strip()[:600]
                con.execute("UPDATE channels SET descr=?, subs=?, info_ts=? WHERE slug=?",
                            (descr, c.get("active_subscribers_count"), now, slug))
        done += len(chunk)
    return done, len(todo)


def main(path):
    con = sqlite3.connect(path)
    con.executescript(SCHEMA)
    t0 = time.time()
    streams = live_streams()
    if len(streams) < 500:                     # Kick always has thousands: do not record a broken answer
        raise ApiError(f"only {len(streams)} live streams returned, snapshot skipped")
    now = int(time.time())
    kept = record(con, streams, now)
    print(f"snapshot: {len(streams)} live, {kept} stored, {time.time() - t0:.0f} s", flush=True)
    done, todo = update_info(con, now)
    cleanup(con, now)
    con.execute("VACUUM")
    ch, ss, sn = (con.execute(f"SELECT count(*) FROM {t}").fetchone()[0] for t in ("channels", "sessions", "snaps"))
    con.close()
    print(f"details: {done} of {todo}; history: {ch} channels, {ss} streams, {sn} snapshots; {time.time() - t0:.0f} s")
    with open("status.json", "w", encoding="utf-8") as f:
        json.dump({"updated": now, "live": len(streams), "channels": ch, "streams": ss, "snapshots": sn}, f)


if __name__ == "__main__":
    try:
        main(sys.argv[1])
    except ApiError as err:
        sys.exit(f"::error::{err}")
