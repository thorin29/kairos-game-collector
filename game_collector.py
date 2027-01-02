#!/usr/bin/env python3
"""
Kairos game-time collector — v5 (pushes to Kairos).

Sources feed one coalescing session engine:
  * Xbox (Home Assistant Xbox integration, WebSocket)
  * Steam (direct Steam Web API poll) — for Steam-primary kids
  * Ally (handheld/desktop PC app usage, via a Family Safety "applications"
    sensor in Home Assistant) — allowlisted GAME apps only

The daily total each kid is credited is their actual GAME-session time (in_game +
now_playing, with coalescing and an 8-minute Xbox reconnect bridge). Xbox-Network
"online" presence is recorded too but kept only as a diagnostic — a kid who is
merely online with no game running counts zero. It also reads each kid's profile
status (gamerscore, Game Pass, gamerpic from Xbox; Microsoft spending balance from
Family Safety sensors).

On a schedule it computes the RESOLVED per-person daily rollups (Steam-primary
merge applied) + status and POSTs them to Kairos's ingest endpoint. Kairos owns
the durable history; this container is just the collector.

Env:
  HA_URL, HA_TOKEN                      Home Assistant (Xbox)
  STEAM_API_KEY, STEAM_IDS             Steam (e.g. STEAM_IDS="Name=765...")
  KAIROS_URL                           e.g. https://kairos.example.com
  GAMETIME_INGEST_TOKEN                shared secret (same value set on Kairos)
  GAMEPASS_HOSTS                       accounts that sign in on another child's
                                       console to share Game Pass. When such an
                                       account's Xbox session lies inside another
                                       child's session of the same title, it is
                                       the passenger and is not credited. Comma
                                       separated.
  SHARED_TOL_SEC (60)                  how close two sessions must be to count as
                                       the same console session.
  NOT_GAME_APPS                        denylist for the "ally" PC source: browsers,
                                       launchers, OS/vendor utilities. Everything
                                       NOT listed is treated as a game. Comma
                                       separated; a built-in default covers the
                                       usual Windows/vendor set and is EXTENDED
                                       (not replaced) by this value.
  GAME_APPS                            optional DISPLAY-NAME map for the ally
                                       source, e.g. "runtime=GameX" to show a
                                       runtime process under the game's name. It
                                       no longer gates what is credited.
  ALLY_MIN_NEW_APP_MIN (5)             a newly seen app must reach this many
                                       minutes before it is reported for review.
  ALLY_GAME_GAP_MIN (12)               ally reconnect bridge; wider than Xbox's 8
                                       because two frozen polls span ~10 min.
  APP_MAX_GAP_MIN (15)                 ignore an app delta reported after a longer
                                       gap — it cannot be located in time.
  DB_PATH (./game_playtime.db), TZ_NAME (America/Chicago), ONLY (comma names)

Modes:
  --summary                            today's resolved totals + the ally review list
  --backfill <spec> [--dry-run]        recompute stored days under the CURRENT rules
                                       and re-push them, correcting history recorded
                                       before a fix. <spec> is YYYY-MM-DD, a range
                                       YYYY-MM-DD:YYYY-MM-DD, or N (the last N days,
                                       ending yesterday). Limited to what SQLite
                                       still holds (RETAIN_DAYS).

  --replay-ha DAY [--dry-run]          rebuild a day's Xbox sessions from Home
                                       Assistant's history (about 10 days back),
                                       replace them in SQLite, then --backfill it.

Usage: run live | --summary | --selftest
"""
from __future__ import annotations
import asyncio, json, os, re, signal, sqlite3, sys, urllib.parse, urllib.request
from datetime import date, datetime, timezone, timedelta
try:
    from zoneinfo import ZoneInfo
except Exception:
    ZoneInfo = None
try:
    import websockets
except Exception:
    websockets = None

UNSET = {"", "none", "unknown", "unavailable"}
COLLECTOR_VERSION = "5.10.0"
COALESCE_GAP = timedelta(minutes=5)
# How long a game session stays reconnectable after the game signal drops. If the
# SAME game is confirmed again within this window, the two pieces are joined and
# the gap between them is counted as play (evidence-based: the kid was in the game
# before and after). If it does NOT come back, the session is finalized at the drop
# and NO extra time is added. Xbox presence for a PC/console can blink offline for
# several minutes mid-game, so the Xbox *game* window is wider than the online-
# diagnostic window; Steam reports the title directly and keeps the tighter default
# so a real Steam break isn't swallowed. Tune the Xbox game window via env.
XBOX_GAME_GAP = timedelta(minutes=int(os.environ.get("XBOX_GAME_GAP_MIN", "8")))
# The ally source polls a cumulative daily counter every ~5 min. Two consecutive
# frozen polls are a ~10 min gap, so an 8-minute bridge would false-split a live
# session; 12 covers it. Deliberately looser than Xbox and documented as such.
ALLY_GAME_GAP = timedelta(minutes=int(os.environ.get("ALLY_GAME_GAP_MIN", "12")))
# A delta reported after a longer silence cannot be placed in time (the device was
# off, or the collector/HA was down), so it is dropped rather than invented.
APP_MAX_GAP = timedelta(minutes=int(os.environ.get("APP_MAX_GAP_MIN", "15")))
# A newly seen app must reach this before it is worth reporting for review.
ALLY_MIN_NEW_APP = float(os.environ.get("ALLY_MIN_NEW_APP_MIN", "5"))
# Two accounts signed in on ONE console report identical presence transitions, so
# their sessions match to the second. Two children genuinely playing the same game
# on two different consoles start and stop independently and will not.
SHARED_TOL = float(os.environ.get("SHARED_TOL_SEC", "60"))
# 5.9.0: credited stretches of one game this close together are one session.
SEGMENT_JOIN = 60
FLUSH_INTERVAL = 20
# 5.5.0: every this often, Home Assistant's current Xbox states are read again
# and anything the collector still holds open that HA no longer shows is
# closed at the moment HA changed it (see Client._reconcile_loop).
RECONCILE_INTERVAL = 300
# 5.6.0: the Xbox integration can freeze — its sensors keep their last values
# but stop refreshing, so a game looks like it is still running. Each account's
# status sensor ("Last seen 12m ago: Home") rewords itself on a schedule while
# the integration is alive; these are how late each wording may be before the
# integration is declared frozen (see stale_since and Client._watchdog_loop).
STATUS_LATE = {"m": timedelta(minutes=3), "h": timedelta(minutes=65),
               "d": timedelta(hours=24, minutes=10)}
WATCHDOG_INTERVAL = 60
RELOAD_RETRY = timedelta(minutes=30)
STEAM_POLL = 60
PUSH_INTERVAL = 300   # push rollups+status to Kairos every 5 min
# 5.10.0: after an account signs out, Xbox presence keeps repeating its last
# game for hours (flipping between "Fortnite" and "Last seen 3h ago" every poll).
# A sign-out blocks that title until it's shown steadily (real play that carried
# on) or hasn't shown at all for a while (the repeat has stopped).
SIGNOUT_STEADY = timedelta(minutes=10)
SIGNOUT_QUIET = timedelta(minutes=20)
# A last-seen time first read at startup counts as a sign-out this recent.
SIGNOUT_STARTUP = timedelta(hours=12)
DEFAULT_DB = os.path.join(os.path.dirname(os.path.abspath(__file__)), "game_playtime.db")


def parse_ts(s):
    if not s:
        return datetime.now(timezone.utc)
    try:
        dt = datetime.fromisoformat(str(s).replace("Z", "+00:00"))
    except ValueError:
        return datetime.now(timezone.utc)
    return (dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)).astimezone(timezone.utc)


def parse_dt(s):
    """A real timestamp or None (never "now", unlike parse_ts): a last-seen
    sensor reading "unknown" must not look like a sign-out."""
    try:
        dt = datetime.fromisoformat(str(s).replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return None
    return (dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)).astimezone(timezone.utc)


_LAST_SEEN = re.compile(r"^Last seen (\d+)(m|h|d) ago")


def status_deadline(text, changed):
    """When an Xbox status wording must have changed by, or None if it needn't.

    "Last seen 12m ago" ticks every minute, "Last seen 6h ago" every hour,
    "Last seen 3d ago" every day. "Online", "Home", a game title or "Offline"
    can legitimately sit unchanged for hours, so they set no deadline.
    """
    m = _LAST_SEEN.match(str(text or ""))
    return changed + STATUS_LATE[m.group(2)] if m else None


def stale_since(seen, now):
    """If the Xbox integration has frozen, the last moment it was alive; else None.

    `seen` maps each status entity to (last_changed, text). The integration
    refreshes every account together, so ONE wording that is overdue means the
    whole integration has stopped. Its last sign of life is the latest change
    across all accounts — nothing it reports after that can be trusted.
    """
    if any((d := status_deadline(t, c)) is not None and now > d for c, t in seen.values()):
        return max(c for c, _ in seen.values())
    return None


def _mins(a, b):
    return round(max(0.0, (b - a).total_seconds() / 60.0), 2)


def _norm(v):
    if v is None:
        return None
    s = str(v).strip()
    return None if s.lower() in UNSET else s


def _tri(state):
    s = str(state).strip().lower()
    return True if s == "on" else (False if s == "off" else None)


def _to_int(v):
    v = _norm(v)
    if v is None:
        return None
    try:
        return int(float(str(v).replace(",", "")))
    except ValueError:
        return None


def fmt_balance(v):
    """Normalize a Family Safety balance state to a USD display string."""
    v = _norm(v)
    if v is None:
        return None
    m = re.search(r"-?\d+(\.\d+)?", str(v).replace(",", ""))
    if not m:
        return str(v)
    return f"${float(m.group()):.2f}"


# ---------------------------------------------------------------- coalescer
class Coalescer:
    def __init__(self, on_emit, gap=COALESCE_GAP):
        self.on_emit = on_emit
        self.gap = gap
        # open:    friend -> (label, start, meta)
        # pending: friend -> (label, start, end, meta)
        # `meta` (e.g. the platform a game is on) is captured when the session opens
        # and travels with THAT session — it is never overwritten mid-session or by a
        # later different session, and a bridge keeps the original session's meta.
        self.open: dict[str, tuple] = {}
        self.pending: dict[str, tuple] = {}

    def start(self, friend, label, ts, meta=None):
        o = self.open.get(friend)
        if o and o[0] == label:
            return
        if o:
            self.stop(friend, ts)
        p = self.pending.get(friend)
        if p:
            if p[0] == label and (ts - p[2]) <= self.gap:
                self.open[friend] = (p[0], p[1], p[3]); del self.pending[friend]; return
            self._flush(friend)
        self.open[friend] = (label, ts, meta)

    def stop(self, friend, ts):
        o = self.open.pop(friend, None)
        if o:
            if friend in self.pending:
                self._flush(friend)
            self.pending[friend] = (o[0], o[1], ts, o[2])

    def flush_expired(self, now):
        for friend in list(self.pending):
            if (now - self.pending[friend][2]) > self.gap:
                self._flush(friend)

    def flush_all(self, now):
        for friend in list(self.open):
            self.stop(friend, now)
        for friend in list(self.pending):
            self._flush(friend)

    def _flush(self, friend):
        p = self.pending.pop(friend, None)
        if p:
            self.on_emit(friend, p[0], p[1], p[2], p[3])


# ---------------------------------------------------------------- engine
class Engine:
    def __init__(self, on_online, on_game, use_last_online=True, label=None, game_gap=COALESCE_GAP,
                 signout=False, on_block=None):
        self.on_online_cb = on_online
        self.on_game_cb = on_game
        self.label = label          # set (e.g. "xbox") to log state transitions
        self._diag_last: dict[str, str] = {}
        self.use_last_online = use_last_online
        self.last_online: dict[str, datetime] = {}
        self.np: dict[str, str | None] = {}
        self.plat: dict[str, str | None] = {}
        self.ig: dict[str, bool | None] = {}
        self.online: dict[str, bool] = {}   # authoritative ONLINE-sensor state
        self.oc = Coalescer(self._emit_online)                # online: default gap
        self.gc = Coalescer(self._emit_game, gap=game_gap)    # game: reconnect window
        # 5.10.0 (Xbox): a sign-out ends the game there and blocks its title
        # while presence keeps repeating it. friend -> (title, signed out at).
        self.signout = signout
        self.on_block = on_block            # persist a block change (friend, title|None, at)
        self.lo_max: dict[str, datetime] = {}
        self.blocked: dict[str, tuple] = {}
        self.steady: dict[str, datetime] = {}      # recordable since (ignoring a block)
        self.title_seen: dict[str, datetime] = {}  # blocked title last shown

    def _emit_online(self, friend, label, start, end, meta=None):
        if self.use_last_online:
            lo = self.last_online.get(friend)
            if lo and start <= lo <= end:
                end = lo
        self.on_online_cb(friend, start, end, _mins(start, end))

    def _emit_game(self, friend, title, start, end, meta=None):
        # `meta` is the platform captured when THIS session opened, so it can't be
        # overwritten by a later different game/device.
        self.on_game_cb(friend, title, start, end, _mins(start, end), meta)

    def set_online(self, friend, is_on, ts):
        self.online[friend] = bool(is_on)
        if is_on:
            self.oc.start(friend, "online", ts); self._recompute(friend, ts)
        else:
            self.oc.stop(friend, ts); self.gc.stop(friend, ts)

    def set_in_game(self, friend, tri, ts):
        self.ig[friend] = tri; self._recompute(friend, ts)

    def set_now_playing(self, friend, value, ts, platform=None):
        self.np[friend] = _norm(value)
        if platform is not None:
            self.plat[friend] = platform
        self._recompute(friend, ts)

    def set_last_online(self, friend, dt, ts=None):
        if dt:
            self.last_online[friend] = dt
        if not (self.signout and dt):
            return
        prev = self.lo_max.get(friend)
        # The sensor flips between the new time and an old cached one: only a
        # time later than any seen is a sign-out.
        if prev is not None and dt <= prev:
            return
        self.lo_max[friend] = dt
        if prev is None:
            # First reading (startup): a sign-out only if recent and a title is
            # still showing, i.e. presence may be repeating it right now.
            title = self.np.get(friend)
            if ts and title and ts - dt <= SIGNOUT_STARTUP:
                self._block(friend, title, dt)
            return
        self._signed_out(friend, dt, ts or dt)

    def _signed_out(self, friend, at, ts):
        """The account signed out at `at`: its game ends there, with no bridge,
        and the title is blocked while presence repeats it."""
        title = None
        o = self.gc.open.pop(friend, None)
        if o:
            title = o[0]
            if at > o[1]:
                self.on_game_cb(friend, o[0], o[1], at, _mins(o[1], at), o[2])
            # Opened after the sign-out: only the repeat, nothing to keep.
        p = self.gc.pending.pop(friend, None)
        if p:
            title = title or p[0]
            end = min(p[2], at)
            if end > p[1]:
                self.on_game_cb(friend, p[0], p[1], end, _mins(p[1], end), p[3])
        title = title or self.np.get(friend)
        if title:
            self._block(friend, title, at)
            if self.label:
                print(f"  [{self.label}] {friend:<14} signed out at {at:%H:%M:%S}Z — "
                      f"\"{title}\" is only presence repeating now", flush=True)
        self.steady.pop(friend, None)
        self._recompute(friend, ts)

    def _block(self, friend, title, at):
        self.blocked[friend] = (title, at)
        self.title_seen[friend] = at
        if self.on_block:
            self.on_block(friend, title, at)

    def _unblock(self, friend, why, now, start=None):
        title, _ = self.blocked.pop(friend)
        self.title_seen.pop(friend, None)
        if self.on_block:
            self.on_block(friend, None, None)
        if self.label:
            print(f"  [{self.label}] {friend:<14} \"{title}\" counts again ({why})", flush=True)
        if start is not None:
            self.gc.start(friend, title, start, self.plat.get(friend))
        self._recompute(friend, now)

    def _recompute(self, friend, ts):
        # The ONLINE sensor is the only thing that may count Xbox time. now_playing
        # / in_game only decide WHICH game while already online, so a stale
        # now_playing can never manufacture Xbox time when online says off.
        title = self.np.get(friend); ig = self.ig.get(friend)
        recording = self.online.get(friend) is True and title is not None and ig is not False
        b = self.blocked.get(friend)
        if b:
            if recording and title != b[0]:
                self._unblock(friend, "a different game", ts)
                return
            if title == b[0]:
                self.title_seen[friend] = ts
            if recording:
                self.steady.setdefault(friend, ts)
            else:
                self.steady.pop(friend, None)
            recording = False
        if recording:
            # Capture the device on the session as it opens; the coalescer keeps it
            # with that session so a later game/device can't relabel it.
            self.gc.start(friend, title, ts, self.plat.get(friend))
        else:
            # Stop at the drop and hold it pending. If the SAME game returns within
            # the reconnect window the coalescer rejoins the pieces and counts the
            # gap; if it never returns, the session finalizes here with nothing added.
            self.gc.stop(friend, ts)
        self._diag(friend, title, ig, recording)

    def _diag(self, friend, title, ig, recording):
        """Log a deduped state line per friend so a dropped game is explainable."""
        if not self.label:
            return
        online = self.online.get(friend); plat = self.plat.get(friend)
        b = self.blocked.get(friend)
        if recording:
            verdict = f"recording {title}"
        elif b and title == b[0]:
            # One line per block, not one per flip of the repeat.
            verdict = f"not recording (signed out {b[1]:%H:%M}Z; presence repeating)"
            if self._diag_last.get(friend, "").endswith(verdict):
                return
        elif online is not True:
            verdict = "not recording (account offline)"
        elif title is None:
            verdict = "not recording (no now_playing title)"
        elif ig is False:
            verdict = "not recording (in_game off)"
        else:
            verdict = "not recording"
        o = "on" if online is True else ("off" if online is False else "?")
        g = "on" if ig is True else ("off" if ig is False else "?")
        line = (f"[{self.label}] {friend:<14} online={o} in_game={g} "
                f"now_playing={title or 'None'} platform={plat or 'None'} -> {verdict}")
        if self._diag_last.get(friend) != line:
            self._diag_last[friend] = line
            print("  " + line, flush=True)

    def flush(self, now):
        self.oc.flush_expired(now); self.gc.flush_expired(now)
        for friend in list(self.blocked):
            since = self.steady.get(friend)
            if since is not None and now - since >= SIGNOUT_STEADY:
                # Shown steadily: real play that carried on, counted from then.
                self._unblock(friend, "shown steadily", now, start=since)
            elif since is None and now - self.title_seen.get(friend, now) >= SIGNOUT_QUIET:
                self._unblock(friend, "the repeat stopped", now)

    def flush_all(self, now):
        self.oc.flush_all(now); self.gc.flush_all(now)

    def suspend(self, now):
        # For a TRANSIENT loss of the source (e.g. the HA WebSocket dropping): stop
        # open sessions into PENDING at `now` but do NOT flush pending. If the same
        # game is confirmed again within the reconnect window the coalescer rejoins
        # the pieces; if the outage outlasts the window the normal flush loop expires
        # them. Unlike flush_all (a deliberate exit), this preserves the bridge.
        # `now` may be in the past (5.6.0: a frozen integration's last sign of
        # life); a session that opened after it ends where it began, never before.
        for c in (self.oc, self.gc):
            for friend in list(c.open):
                c.stop(friend, max(now, c.open[friend][1]))

    def live_online(self, now):
        """In-progress online sessions not yet written: open ones end at `now`,
        pending (recently closed, awaiting the coalesce flush) keep their end."""
        out = [(f, st, now) for f, (lbl, st, meta) in self.oc.open.items()]
        out += [(f, st, en) for f, (lbl, st, en, meta) in self.oc.pending.items()]
        return out

    def live_games(self, now):
        # Each row carries the platform captured on that session (the 4th tuple slot).
        out = [(f, title, st, now, meta) for f, (title, st, meta) in self.gc.open.items()]
        out += [(f, title, st, en, meta) for f, (title, st, en, meta) in self.gc.pending.items()]
        return out


# ---------------------------------------------------------------- storage
class Store:
    def __init__(self, path):
        self.db = sqlite3.connect(path)
        self.db.executescript(
            """CREATE TABLE IF NOT EXISTS online_sessions(
                 id INTEGER PRIMARY KEY AUTOINCREMENT, friend TEXT, source TEXT DEFAULT 'xbox',
                 start_utc TEXT, end_utc TEXT, minutes REAL);
               CREATE TABLE IF NOT EXISTS game_sessions(
                 id INTEGER PRIMARY KEY AUTOINCREMENT, friend TEXT, source TEXT DEFAULT 'xbox',
                 game TEXT, start_utc TEXT, end_utc TEXT, minutes REAL);
               CREATE TABLE IF NOT EXISTS app_review(
                 app TEXT PRIMARY KEY, friend TEXT, first_seen_utc TEXT, minutes REAL);
               CREATE TABLE IF NOT EXISTS device_days(
                 friend TEXT, day TEXT, minutes REAL, PRIMARY KEY(friend, day));
               CREATE TABLE IF NOT EXISTS xbox_signout(
                 friend TEXT PRIMARY KEY, last_seen_utc TEXT, title TEXT, at_utc TEXT);"""
        )
        for t in ("online_sessions", "game_sessions"):
            try:
                self.db.execute(f"ALTER TABLE {t} ADD COLUMN source TEXT DEFAULT 'xbox'")
            except sqlite3.OperationalError:
                pass
        # Additive: which platform a game session ran on (e.g. "PC" vs a console),
        # captured live from the Xbox presence attribute. Existing rows stay NULL.
        try:
            self.db.execute("ALTER TABLE game_sessions ADD COLUMN platform TEXT")
        except sqlite3.OperationalError:
            pass
        self.db.commit()

    def add_online(self, friend, source, s, e, m):
        self.db.execute("INSERT INTO online_sessions(friend,source,start_utc,end_utc,minutes) VALUES(?,?,?,?,?)",
                        (friend, source, s.isoformat(), e.isoformat(), m)); self.db.commit()

    def add_game(self, friend, source, game, s, e, m, platform=None):
        self.db.execute("INSERT INTO game_sessions(friend,source,game,start_utc,end_utc,minutes,platform) VALUES(?,?,?,?,?,?,?)",
                        (friend, source, game, s.isoformat(), e.isoformat(), m, platform)); self.db.commit()

    def note_app(self, app, friend, minutes, now):
        """Record an app credited as a game that was never explicitly classified,
        so `--summary` can surface it for review instead of it hiding in a total."""
        self.db.execute(
            "INSERT INTO app_review(app,friend,first_seen_utc,minutes) VALUES(?,?,?,?) "
            "ON CONFLICT(app) DO UPDATE SET minutes=max(minutes,excluded.minutes)",
            (app, friend, now.isoformat(), minutes)); self.db.commit()

    def app_review_rows(self):
        return self.db.execute(
            "SELECT app,friend,first_seen_utc,minutes FROM app_review ORDER BY minutes DESC").fetchall()

    def online_rows(self):
        return self.db.execute("SELECT friend,source,start_utc,end_utc,minutes FROM online_sessions").fetchall()

    def set_device_day(self, friend, day, minutes):
        """A child's device screen time for a local day (5.8.0): the most it
        has read, so a later lower reading (a sensor reset) never shrinks it."""
        self.db.execute(
            "INSERT INTO device_days(friend,day,minutes) VALUES(?,?,?) "
            "ON CONFLICT(friend,day) DO UPDATE SET minutes=MAX(minutes, excluded.minutes)",
            (friend, day, float(minutes)))
        self.db.commit()

    def put_device_day(self, friend, day, minutes):
        """Set a day's device screen time outright (--screen-time)."""
        self.db.execute("INSERT OR REPLACE INTO device_days(friend,day,minutes) VALUES(?,?,?)",
                        (friend, day, float(minutes)))
        self.db.commit()

    def device_minutes(self, day):
        return {f: m for f, m in self.db.execute(
            "SELECT friend, minutes FROM device_days WHERE day=?", (day,)).fetchall()}

    # 5.10.0: the latest sign-out per account and the title it blocks, so a
    # restart neither forgets the block nor takes an old sign-out for a new one.
    def set_last_seen(self, friend, dt):
        self.db.execute("INSERT INTO xbox_signout(friend,last_seen_utc) VALUES(?,?) "
                        "ON CONFLICT(friend) DO UPDATE SET last_seen_utc=excluded.last_seen_utc",
                        (friend, dt.isoformat())); self.db.commit()

    def set_block(self, friend, title, at):
        self.db.execute("INSERT INTO xbox_signout(friend,title,at_utc) VALUES(?,?,?) "
                        "ON CONFLICT(friend) DO UPDATE SET title=excluded.title, at_utc=excluded.at_utc",
                        (friend, title, at.isoformat() if at else None)); self.db.commit()

    def signouts(self):
        return self.db.execute("SELECT friend,last_seen_utc,title,at_utc FROM xbox_signout").fetchall()

    def replace_xbox_games(self, day_start, day_end, rows):
        """--replay-ha: a day's Xbox game sessions, recomputed from HA's history."""
        self.db.execute("DELETE FROM game_sessions WHERE source='xbox' AND start_utc>=? AND start_utc<?",
                        (day_start.isoformat(), day_end.isoformat()))
        for friend, game, a, b, m, plat in rows:
            self.db.execute("INSERT INTO game_sessions(friend,source,game,start_utc,end_utc,minutes,platform) "
                            "VALUES(?,?,?,?,?,?,?)", (friend, "xbox", game, a.isoformat(), b.isoformat(), m, plat))
        self.db.commit()

    def game_rows(self):
        return self.db.execute("SELECT friend,source,game,start_utc,end_utc,minutes,platform FROM game_sessions").fetchall()

    def prune(self, days: int) -> int:
        """Delete sessions older than `days` and reclaim space. The local DB is
        only a buffer (Kairos keeps the real history), so old rows aren't needed
        once pushed. Called on the event-loop thread, where the connection lives."""
        cutoff = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()
        n = 0
        for table in ("online_sessions", "game_sessions"):
            cur = self.db.execute(f"DELETE FROM {table} WHERE start_utc < ?", (cutoff,))
            n += max(0, cur.rowcount)
        self.db.commit()
        try:
            self.db.execute("VACUUM")   # actually shrink the file (must be outside a txn)
        except Exception:
            pass
        return n


# ---------------------------------------------------------------- resolver + rollups
# Source precedence for overlapping minutes. The UNION total is unaffected by
# these numbers (a shared minute is counted once either way); they only decide
# which source/title is credited with a minute that two sources both claim.
# "ally" sits lowest: it is app-OPEN time at ~5-minute resolution, so a confirmed
# Steam or Xbox session covering the same minute should own it.
_PRIO = {"steam": 2, "xbox": 1, "ally": 0}


def resolve_precedence(intervals, segments=None):
    """Totals from overlapping sessions: each moment goes to the highest-priority
    session covering it. `segments` (a list, 5.9.0) collects those winning
    stretches as (start, end, game, source, platform), merged where one runs
    straight into the next for the same game and source: the day's sessions as
    credited, for start and end times."""
    pts = sorted(set([i[0] for i in intervals] + [i[1] for i in intervals]))
    per_game, per_source, per_game_plat, total = {}, {}, {}, 0.0
    for a, b in zip(pts, pts[1:]):
        if b <= a:
            continue
        cov = [i for i in intervals if i[0] <= a and i[1] >= b]
        if not cov:
            continue
        win = max(cov, key=lambda i: i[3])
        mins = (b - a).total_seconds() / 60.0
        g = win[2]
        per_game[g] = per_game.get(g, 0.0) + mins
        src = win[4] if len(win) > 4 else None      # source of the WINNING interval
        if src is not None:
            per_source[src] = per_source.get(src, 0.0) + mins
        per_game_plat[g] = win[5] if len(win) > 5 else None   # platform of the winner
        total += mins
        if segments is not None:
            plat = win[5] if len(win) > 5 else None
            last = segments[-1] if segments else None
            if last and last[2] == g and last[3] == src and (a - last[1]).total_seconds() <= SEGMENT_JOIN:
                segments[-1] = (last[0], b, g, src, last[4] or plat)
            else:
                segments.append((a, b, g, src, plat))
    return total, per_game, per_source, per_game_plat


_shared_logged: set = set()


def _drop_shared_console_duplicates(games, share_hosts, tz):
    """Remove the passenger's copy of a session played on someone else's console.

    Game Pass sharing requires the owning account to be signed in on the console
    the other child plays on. Xbox then reports BOTH accounts as in that title,
    so the collector sees two identical sessions and credits the time twice. HA
    exposes no `is_primary`, `title_id` or console identity to tell them apart.

    What it can tell is that the two are the same console session: same title,
    same source, and the host's session inside the other child's (within
    `SHARED_TOL` at each end). The host account is signed in only while the
    other child plays, so its presence can't outlast theirs.

    The passenger is named by GAMEPASS_HOSTS. Without that config nothing is
    dropped: guessing which child really played would be inventing data, so the
    duplicate is logged and both are left credited.
    """
    if not share_hosts:
        return games
    # 5.10.0: the host's session is a copy when it sits INSIDE another child's
    # session of the same title. The host is often signed in after the game
    # starts, or drops out before it ends, so matching start AND end (5.8.1)
    # let those copies through.
    xb = [(friend, r) for friend, rows in games.items() for r in rows if r[0] == "xbox"]
    for friend, row in xb:
        if friend not in share_hosts:
            continue
        _, game, _, s_dt, e_dt = row
        player = next((f for f, r in xb if f not in share_hosts and r[1] == game
                       and (r[3] - s_dt).total_seconds() <= SHARED_TOL
                       and (e_dt - r[4]).total_seconds() <= SHARED_TOL), None)
        if player is None:
            continue
        games[friend] = [r for r in games[friend] if r is not row]
        tag = (game, friend)
        if tag not in _shared_logged:
            _shared_logged.add(tag)
            print(f"  [=] {friend} not credited for \"{game}\": inside {player}'s session — "
                  f"signed in on their console to share Game Pass", flush=True)
    return games
    # Group sessions pairwise: same title, start AND end each within SHARED_TOL.
    # (Rounding both times into SHARED_TOL buckets split a pair that straddled a
    # bucket edge — 12:00:29 and 12:00:31 — so a passenger copy could survive.)
    xb = [(friend, r) for friend, rows in games.items() for r in rows if r[0] == "xbox"]
    groups = []
    for friend, r in xb:
        _, game, _, s_dt, e_dt = r
        for g in groups:
            _, g_game, _, g_s, g_e = g[0][1]
            if (g_game == game and abs((s_dt - g_s).total_seconds()) <= SHARED_TOL
                    and abs((e_dt - g_e).total_seconds()) <= SHARED_TOL):
                g.append((friend, r))
                break
        else:
            groups.append([(friend, r)])
    # Every group on its own (5.8.1): keyed by title alone, a later session of
    # the same game replaced an earlier one, so most pairs were never checked.
    for hits in groups:
        key = (hits[0][1][1],)
        friends = {f for f, _ in hits}
        if len(friends) < 2:
            continue
        players = friends - share_hosts
        if not players:
            continue                  # every account is a host: cannot resolve
        for friend, row in hits:
            if friend in share_hosts:
                games[friend] = [r for r in games[friend] if r is not row]
                tag = (key[0], friend)
                if tag not in _shared_logged:
                    _shared_logged.add(tag)
                    print(f"  [=] {friend} not credited for \"{key[0]}\": identical session to "
                          f"{sorted(players)[0]} — signed in on their console to share Game Pass",
                          flush=True)
    return games


def _cap_ally(games, device, cuts=None):
    """Ally time can't pass the device's own screen time (5.8.0).

    Ally minutes are per-app counters, which keep ticking while a game is merely
    left running — Minecraft left open on the Ally from mid-afternoon to the next
    morning credited 17 h. The device's screen time only counts while it's in
    use, and a child can't play longer than that. So each day's ally sessions
    keep their minutes in time order until the screen time is used up; the rest
    (the end of the day, where a game left open sits) is cut. Xbox and Steam
    sessions are confirmed play and are never cut. No screen time for the day
    (days before it was recorded): nothing is cut. A figure of 0 (5.8.2) means
    the device wasn't used, so all of that day's ally time goes.
    """
    for friend, rows in games.items():
        budget = device.get(friend)
        if budget is None:
            continue                  # no figure for the day: nothing to cut
        # 0 is a real figure (5.8.2): the device wasn't used, so no ally time.
        budget = max(0.0, budget)
        ally = sorted((r for r in rows if r[0] == "ally"), key=lambda r: r[3])
        if not ally:
            continue
        left = budget * 60.0
        kept, covered_to = [], None
        for (source, game, plat, s_dt, e_dt) in ally:
            a = s_dt if covered_to is None else max(s_dt, covered_to)
            if left <= 0:
                break
            new_secs = max(0.0, (e_dt - a).total_seconds())
            if new_secs <= left:
                kept.append((source, game, plat, s_dt, e_dt))
                left -= new_secs
            else:
                end = a + timedelta(seconds=left)
                if end > s_dt:
                    kept.append((source, game, plat, s_dt, end))
                    if cuts is not None:
                        # 5.9.0: shown as "cut at screen time"; 5.9.1: with when
                        # the game was really closed, so the times aren't made up.
                        cuts[(friend, end)] = e_dt
                left = 0
            covered_to = e_dt if covered_to is None else max(covered_to, e_dt)
        games[friend] = [r for r in rows if r[0] != "ally"] + kept
    return games


def compute_daily(store, tz, steam_friends, extra_online=None, extra_games=None,
                  share_hosts=None, day=None, not_games=None):
    """Resolved per-person totals + game breakdown for one local day.

    `day` (a `date`) targets an earlier day held in SQLite; the default is today.
    Everything is derived from the stored sessions under the CURRENT rules, so a
    day recomputed later picks up fixes made since it was recorded — which is
    what `--backfill` relies on.

    `extra_online`/`extra_games` carry in-progress sessions the collector holds in
    memory but hasn't written yet, so a kid who is still playing shows their
    current time instead of 0. Those rows are never in the DB, so no double count.
    """
    today = (day or datetime.now(tz).date()).isoformat()

    def today_iso(iso):
        return parse_ts(iso).astimezone(tz).date().isoformat() == today

    def today_dt(dt):
        return dt.astimezone(tz).date().isoformat() == today

    # 5.8.0: a session is credited to each day only for the part inside that
    # local day. Before, a session counted whole on the day it started, so one
    # left running overnight put 17 h on one day and a day could pass 24 h.
    d0 = datetime.fromisoformat(today).replace(tzinfo=tz)
    day_start = d0.astimezone(timezone.utc)
    day_end = (d0 + timedelta(days=1)).astimezone(timezone.utc)

    def clip(s_dt, e_dt):
        a, b = max(s_dt, day_start), min(e_dt, day_end)
        return (a, b) if b > a else None

    online = {}
    for friend, source, s, e, m in store.online_rows():
        if source == "xbox" and today_iso(s):
            online[friend] = online.get(friend, 0.0) + m
    for friend, source, s_dt, e_dt in (extra_online or []):
        if source == "xbox" and today_dt(s_dt):
            online[friend] = online.get(friend, 0.0) + _mins(s_dt, e_dt)
    games = {}
    deny = not_games or set()
    raw = {}
    for friend, source, game, s, e, m, plat in store.game_rows():
        if source == "ally" and is_not_game(game, deny):
            continue        # recorded before this app was denied: drop it at read time
        raw.setdefault(friend, []).append((source, game, plat, parse_ts(s), parse_ts(e)))
    for friend, source, game, s_dt, e_dt, plat in (extra_games or []):
        raw.setdefault(friend, []).append((source, game, plat, s_dt, e_dt))
    # Shared-console copies are matched on the sessions as recorded, then the
    # survivors are cut to the day.
    raw = _drop_shared_console_duplicates(raw, share_hosts or set(), tz)
    for friend, rows in raw.items():
        for (source, game, plat, s_dt, e_dt) in rows:
            c = clip(s_dt, e_dt)
            if c:
                games.setdefault(friend, []).append((source, game, plat, c[0], c[1]))
    cuts = {}
    games = _cap_ally(games, store.device_minutes(today) if hasattr(store, "device_minutes") else {}, cuts)
    # 5.9.0: the end of an in-progress session (held in memory) is "now".
    live_ends = {(friend, e_dt) for friend, _src, _g, _s, e_dt, _p in (extra_games or [])}

    out = {}
    for friend in set(online) | set(games):
        rows = games.get(friend, [])
        segs = []
        if friend in steam_friends:
            intervals = [(s, e, g, _PRIO.get(src, 1), src, plat) for (src, g, plat, s, e) in rows]
            tot, per, psrc, pplat = resolve_precedence(intervals, segs)
        else:
            # Xbox time is actual gameplay, not account-online presence. Xbox
            # Network "online" can be a PC Xbox app, Game Pass, or lingering
            # presence with no game running, so a kid who is merely online must
            # log 0. Total = union of the kid's Xbox game sessions (the same
            # basis Steam-primary uses); online_sessions stay for diagnostics.
            intervals = [(s, e, g, _PRIO.get(src, 1), src, plat)
                         for (src, g, plat, s, e) in rows if src in ("xbox", "ally")]
            tot, per, psrc, pplat = resolve_precedence(intervals, segs)
        # Sources and per-game platform both come from the WINNERS of the precedence
        # merge, not from every source/row that shared a title. So a Steam game that
        # also surfaces under Xbox presence at the same instant shows Steam only with
        # no Xbox device attached; a genuinely separate Xbox/Game Pass game shows Xbox.
        sources = sorted(sc for sc, mn in psrc.items() if round(mn) > 0)
        out[friend] = {
            "friend": friend, "date": today, "minutes": round(tot),
            "games": [{"game": g, "minutes": round(mn), "platform": pplat.get(g)} for g, mn in per.items() if round(mn) > 0],
            "sources": sources,
            # 5.9.0: the day's sessions as credited (after Game Pass copies,
            # the day cut and the Ally cap), for start and end times.
            "sessions": [_session_out(friend, a, b, g, src, plat, cuts, live_ends) for (a, b, g, src, plat) in segs
                         if _mins(a, b) >= 1],
        }
    return out


def _iso(dt):
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _session_out(friend, a, b, game, source, platform, cuts, live_ends):
    out = {"game": game, "source": source, "platform": platform,
           "start": _iso(a), "end": _iso(b), "minutes": round(_mins(a, b))}
    if source == "ally" and (friend, b) in cuts:
        # 5.9.1: which of the open minutes were play isn't known, so the session
        # also carries when the game was closed: Kairos shows the window it was
        # open, with `minutes` as the time counted.
        out["capped"] = True
        out["openEnd"] = _iso(cuts[(friend, b)])
    if (friend, b) in live_ends:
        out["live"] = True
    return out


# ---------------------------------------------------------------- client
class Client:
    def __init__(self, ha_url, ha_token, store, tz, only, steam_key, steam_ids, kairos_url,
                 ingest_token, game_apps=None, not_games=None, share_hosts=None):
        self.ws_url = (ha_url.rstrip("/").replace("https://", "wss://").replace("http://", "ws://")
                       + "/api/websocket") if ha_url else None
        self.ha_url = ha_url.rstrip("/") if ha_url else None
        self.st: dict[str, str] = {}                     # Xbox status sensor -> friend
        self.st_seen: dict[str, tuple] = {}              # entity -> (last_changed, text)
        self.stalled: datetime | None = None             # last sign of life while frozen
        # 5.7.0: health sent with every push, so Kairos can tell the owner when
        # something upstream needs fixing (see Client._health).
        self.started_at = datetime.now(timezone.utc)
        self.ha_down_since: datetime | None = self.started_at   # until the first snapshot
        self.on_raw: dict[str, str] = {}                 # Xbox online entity -> raw HA state
        self.xbox_down_since: datetime | None = None
        self.steam_fail_since: datetime | None = None
        self.steam_error: str | None = None
        self._last_reload: datetime | None = None
        self.ha_token, self.store, self.tz, self.only = ha_token, store, tz, only
        self.steam_key, self.steam_ids = steam_key, steam_ids
        self.kairos_url = kairos_url.rstrip("/") if kairos_url else None
        self.ingest_token = ingest_token
        self.share_hosts = share_hosts or set()
        self._id = 0
        self.on: dict[str, str] = {}; self.ig: dict[str, str] = {}
        self.np: dict[str, str] = {}; self.lo: dict[str, str] = {}
        self.gs: dict[str, str] = {}; self.gp: dict[str, str] = {}; self.bal: dict[str, str] = {}
        self.appsens: dict[str, str] = {}          # Family Safety applications sensor -> friend
        self.scrsens: dict[str, str] = {}          # Family Safety screen-time sensor -> friend
        self.scr_minutes: dict[str, float] = {}    # friend -> device screen minutes today
        self._ally_warned: dict[str, str] = {}     # friend -> date already warned for
        self.game_apps = game_apps or {}           # lowercased app name -> display title
        self.not_games = not_games or set()        # lowercased app names never credited
        self._app_reported: set[str] = set()       # apps already reported for review
        self._app_new: dict[str, float] = {}       # app -> minutes today (review queue)
        self._app_prev: dict[str, dict[str, float]] = {}   # friend -> app -> last minutes
        self._app_seen: dict[str, datetime] = {}           # friend -> last applications event
        self.status: dict[str, dict] = {}
        self.xbox = Engine(self._mk_online("xbox"), self._mk_game("xbox"), use_last_online=True, label="xbox",
                           game_gap=XBOX_GAME_GAP, signout=True, on_block=self.store.set_block)
        for friend, seen, title, at in self.store.signouts():
            if parse_dt(seen):
                self.xbox.lo_max[friend] = parse_dt(seen)
            if title and parse_dt(at):
                self.xbox.blocked[friend] = (title, parse_dt(at))
                self.xbox.title_seen[friend] = datetime.now(timezone.utc)
        self.steam = Engine(self._mk_online("steam"), self._mk_game("steam"), use_last_online=False)
        self.ally = Engine(self._mk_online("ally"), self._mk_game("ally"),
                           use_last_online=False, label="ally", game_gap=ALLY_GAME_GAP)

    def _set_status(self, friend, key, val):
        if val is not None:
            self.status.setdefault(friend, {})[key] = val

    def _mk_online(self, source):
        def cb(friend, s, e, m):
            self.store.add_online(friend, source, s, e, m)
            tag = {"xbox": "on xbox ", "steam": "on steam", "ally": "on ally "}.get(source, source)
            print(f"  \u25a0 {tag} {friend:<14} {s.astimezone(self.tz):%H:%M}\u2192{e.astimezone(self.tz):%H:%M}  {m:>5.1f} min", flush=True)
        return cb

    def _mk_game(self, source):
        def cb(friend, game, s, e, m, platform=None):
            self.store.add_game(friend, source, game, s, e, m, platform)
            src = "" if source == "xbox" else f" ({source})"
            print(f"    \u00b7 game   {friend:<14} {game+src:<26} {s.astimezone(self.tz):%H:%M}\u2192{e.astimezone(self.tz):%H:%M}  {m:>5.1f} min", flush=True)
        return cb

    async def _cmd(self, ws, payload):
        self._id += 1; payload["id"] = self._id
        await ws.send(json.dumps(payload))
        while True:
            m = json.loads(await ws.recv())
            if m.get("id") == self._id and m.get("type") == "result":
                if not m.get("success"):
                    raise RuntimeError(m.get("error"))
                return m["result"]

    async def run(self):
        if websockets is None:
            sys.exit("Missing dependency: pip install websockets")
        print(f"[+] kairos-game-collector v{COLLECTOR_VERSION}", flush=True)
        self._stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            try:
                loop.add_signal_handler(sig, self._stop.set)
            except (NotImplementedError, RuntimeError):
                pass  # signal handlers aren't available on every platform
        bg = [asyncio.create_task(self._flush_loop()),
              asyncio.create_task(self._prune_loop())]
        if self.ha_url and self.ha_token:
            bg.append(asyncio.create_task(self._reconcile_loop()))
            bg.append(asyncio.create_task(self._watchdog_loop()))
        if self.steam_key and self.steam_ids:
            bg.append(asyncio.create_task(self._steam_loop()))
            print(f"[+] Steam enabled for: {sorted(self.steam_ids)} (Steam-primary)", flush=True)
        if self.kairos_url and self.ingest_token:
            bg.append(asyncio.create_task(self._push_loop()))
            print(f"[+] Kairos push enabled -> {self.kairos_url}/api/v1/game-time/ingest", flush=True)
        try:
            await self._serve()               # runs until SIGTERM/SIGINT sets _stop
        finally:
            for t in bg:
                t.cancel()
            # Let the cancellations settle (their still-running HTTP calls are bounded
            # by the short per-request timeouts, not by this await).
            await asyncio.gather(*bg, return_exceptions=True)
            await self._graceful_shutdown()

    async def _serve(self):
        if not self.ws_url:
            await self._stop.wait()
            return
        backoff = 2
        while not self._stop.is_set():
            try:
                async with websockets.connect(self.ws_url, max_size=8_000_000) as ws:
                    await self._auth(ws); await self._discover(ws); await self._snapshot(ws)
                    backoff = 2
                    listen = asyncio.ensure_future(self._listen(ws))
                    stopw = asyncio.ensure_future(self._stop.wait())
                    done, pending = await asyncio.wait({listen, stopw}, return_when=asyncio.FIRST_COMPLETED)
                    for t in pending:
                        t.cancel()
                        try:
                            await t
                        except BaseException:
                            pass
                    if listen in done:
                        listen.result()       # re-raise a socket error to reconnect
            except Exception as e:
                if self._stop.is_set():
                    break
                # A dropped HA socket is transient: suspend open Xbox sessions into
                # pending (bridgeable) rather than committing them, so if HA
                # reconnects and the same game is still running within the reconnect
                # window it rejoins seamlessly. A longer outage lets the pending
                # expire normally, ending the session at the disconnect with no
                # invented time.
                now_s = datetime.now(timezone.utc)
                self.xbox.suspend(now_s); self.ally.suspend(now_s)
                if self.ha_down_since is None:
                    self.ha_down_since = now_s
                print(f"[!] HA disconnected: {e} — retry in {backoff}s", flush=True)
                try:
                    await asyncio.wait_for(self._stop.wait(), timeout=backoff)
                except asyncio.TimeoutError:
                    pass
                backoff = min(backoff * 2, 60)

    async def _graceful_shutdown(self):
        # On a normal Docker stop/restart/update (SIGTERM) or Ctrl-C (SIGINT):
        # 1) finalize every open/pending session INTO SQLite at the shutdown time.
        #    A deliberate restart is not a presence blip, so it does NOT enter the
        #    8-minute reconnect bridge — the session simply ends here and is saved.
        now = datetime.now(timezone.utc)
        try:
            self.xbox.flush_all(now); self.steam.flush_all(now); self.ally.flush_all(now)
        except Exception as e:
            print(f"[!] shutdown flush failed: {e}", flush=True)
        # 2) one best-effort push so Kairos reflects the just-finalized totals right
        #    away. SQLite is the safety net: a failed or slow push must never block
        #    shutdown or alter the persisted rows — the restarted collector will send
        #    them on its next cycle. Bounded under Docker's default stop grace.
        if self.kairos_url and self.ingest_token:
            try:
                # The HTTP op itself must use a short timeout — an outer wait_for
                # can stop *waiting* but can't kill the worker thread, and
                # asyncio.run() blocks on that thread at exit. 5s keeps us well
                # inside Docker's stop grace; the wait_for is a second guard.
                resp = await asyncio.wait_for(
                    asyncio.to_thread(self._post, self._build_payload(), 5), timeout=7)
                print(f"[+] final push on shutdown: matched={resp.get('matched')}", flush=True)
            except Exception as e:
                print(f"[!] final push skipped ({e}); sessions are safe in SQLite", flush=True)
        print("[+] graceful shutdown complete", flush=True)

    def _last_seen(self, friend, dt, ts):
        before = self.xbox.lo_max.get(friend)
        self.xbox.set_last_online(friend, dt, ts)
        if self.xbox.lo_max.get(friend) != before:
            self.store.set_last_seen(friend, self.xbox.lo_max[friend])

    async def _flush_loop(self):
        while True:
            await asyncio.sleep(FLUSH_INTERVAL)
            now = datetime.now(timezone.utc)
            self.xbox.flush(now); self.steam.flush(now); self.ally.flush(now)

    async def _reconcile_loop(self):
        """Close what Home Assistant no longer shows (5.5.0).

        The collector learns of changes only from HA's state_changed events. A
        child's Xbox online sensor went to "unknown" and no event reached the
        collector, so it kept a Fortnite session open from 12:17 PM and pushed
        9 h 24 m for the day. Every RECONCILE_INTERVAL the current states are
        read over HA's REST API; an account the collector holds as online whose
        online sensor isn't "on", or whose now_playing is unset, is updated as if
        the event had arrived, timed at HA's last_changed so no time is added
        after HA changed. Reads run in a thread; the engine is only touched here
        on the event loop.
        """
        while True:
            await asyncio.sleep(RECONCILE_INTERVAL)
            try:
                states = await asyncio.to_thread(self._ha_states)
            except Exception as e:
                print(f"[!] reconcile: couldn't read HA states: {e}", flush=True)
                continue
            for eid, friend in self.on.items():
                st = states.get(eid)
                if st is None or self.xbox.online.get(friend) is not True:
                    continue
                if str(st.get("state", "")).lower() != "on":
                    ts = parse_ts(st.get("last_changed"))
                    print(f"  [reconcile] {friend}: HA online is {st.get('state')!r} since {ts.isoformat()} "
                          f"but no event arrived — closing at that time", flush=True)
                    self.xbox.set_online(friend, False, ts)
            for eid, friend in self.np.items():
                st = states.get(eid)
                if st is None or self.xbox.np.get(friend) is None:
                    continue
                if _norm(st.get("state")) is None:
                    ts = parse_ts(st.get("last_changed"))
                    print(f"  [reconcile] {friend}: HA now_playing is {st.get('state')!r} since {ts.isoformat()} "
                          f"— clearing at that time", flush=True)
                    self.xbox.set_now_playing(friend, None, ts)

    def _track_xbox_down(self, ts):
        """All Xbox accounts "unavailable" = the integration itself is down
        (an expired sign-in, or HA unloaded it), not just everyone offline."""
        down = bool(self.on_raw) and all(v.lower() == "unavailable" for v in self.on_raw.values())
        if not down:
            self.xbox_down_since = None
        elif self.xbox_down_since is None:
            self.xbox_down_since = ts

    def _health(self) -> dict:
        """What Kairos needs to tell the owner something is broken (5.7.0).

        Each part is "ok", "off" (not set up) or a problem with the time it
        started; Kairos decides how long a problem must last before it
        notifies, so the collector only reports.
        """
        iso = lambda t: t.isoformat() if t else None
        if not self.ws_url:
            ha = {"state": "off"}
        elif self.ha_down_since is not None:
            ha = {"state": "down", "since": iso(self.ha_down_since)}
        else:
            ha = {"state": "ok"}
        if not self.on:
            xbox = {"state": "off"}
        elif self.stalled is not None:
            xbox = {"state": "frozen", "since": iso(self.stalled)}
        elif self.xbox_down_since is not None:
            xbox = {"state": "down", "since": iso(self.xbox_down_since)}
        else:
            xbox = {"state": "ok"}
        if not (self.steam_ids and self.steam_key):
            steam = {"state": "off"}
        elif self.steam_fail_since is not None:
            steam = {"state": "failing", "since": iso(self.steam_fail_since), "error": self.steam_error}
        else:
            steam = {"state": "ok"}
        return {"version": COLLECTOR_VERSION, "startedAt": iso(self.started_at),
                "ha": ha, "xbox": xbox, "steam": steam}

    async def _watchdog_loop(self):
        """Catch a frozen Xbox integration (5.6.0).

        On 20 Dec 2026 HA's Xbox integration stopped refreshing at 1:06 PM and
        stayed frozen until 9:54 PM: every sensor kept its last value, so one
        child "stayed" in Fortnite for nine hours and later play by others was
        never seen. The sensors' last_reported does not move while values are
        unchanged, so it can't tell alive from frozen; the status wording can
        (see stale_since). When frozen: open Xbox sessions end at the last sign
        of life (suspend, so the reconnect bridge still applies if the same
        game is confirmed promptly), and the integration is reloaded — the
        reload sends every sensor through unavailable and back, so real play
        that is still going reopens from fresh data. Retried every
        RELOAD_RETRY while it stays frozen.
        """
        while True:
            await asyncio.sleep(WATCHDOG_INTERVAL)
            now = datetime.now(timezone.utc)
            if self.stalled is None:
                since = stale_since(self.st_seen, now)
                if since is None:
                    continue
                self.stalled = since
                print(f"[!] Xbox integration in HA has frozen — no refresh since "
                      f"{since.astimezone(self.tz):%H:%M:%S}. Ending open Xbox sessions there "
                      f"and reloading it.", flush=True)
                self.xbox.suspend(since)
            if self._last_reload is not None and now - self._last_reload < RELOAD_RETRY:
                continue
            self._last_reload = now
            try:
                await asyncio.to_thread(self._reload_xbox)
                print("[+] asked HA to reload the Xbox integration", flush=True)
            except Exception as e:
                print(f"[!] couldn't reload the Xbox integration ({e}); reload it in HA → "
                      f"Settings → Devices & services → Xbox. Will retry.", flush=True)

    def _reload_xbox(self):
        eid = next(iter(self.st), None) or next(iter(self.on), None)
        if not eid:
            raise RuntimeError("no Xbox entity known")
        req = urllib.request.Request(
            f"{self.ha_url}/api/services/homeassistant/reload_config_entry",
            data=json.dumps({"entity_id": eid}).encode(), method="POST",
            headers={"Authorization": f"Bearer {self.ha_token}", "Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=60) as r:
            r.read()

    def _ha_states(self) -> dict:
        req = urllib.request.Request(f"{self.ha_url}/api/states",
                                     headers={"Authorization": f"Bearer {self.ha_token}"})
        with urllib.request.urlopen(req, timeout=15) as r:
            return {s["entity_id"]: s for s in json.loads(r.read().decode())}

    async def _prune_loop(self):
        try:
            days = max(1, int(os.getenv("RETAIN_DAYS", "14")))
        except ValueError:
            days = 14
        while True:
            try:
                removed = self.store.prune(days)   # DB op on the event-loop thread
                if removed:
                    print(f"[+] pruned {removed} old session(s) (keeping {days}d)", flush=True)
            except Exception as e:
                print(f"[!] prune failed: {e}", flush=True)
            await asyncio.sleep(24 * 3600)

    async def _auth(self, ws):
        assert json.loads(await ws.recv())["type"] == "auth_required"
        await ws.send(json.dumps({"type": "auth", "access_token": self.ha_token}))
        if json.loads(await ws.recv())["type"] != "auth_ok":
            raise RuntimeError("auth failed — check HA_TOKEN")
        print(f"[+] connected to {self.ws_url}", flush=True)

    async def _discover(self, ws):
        ents = await self._cmd(ws, {"type": "config/entity_registry/list"})
        devs = await self._cmd(ws, {"type": "config/device_registry/list"})
        dev_name = {d["id"]: (d.get("name_by_user") or d.get("name") or d["id"]) for d in devs}
        for d in (self.on, self.ig, self.np, self.lo, self.gs, self.gp, self.bal, self.st):
            d.clear()
        for e in ents:
            eid = e["entity_id"]; tk = e.get("translation_key")
            if e.get("platform") == "xbox" and not e.get("disabled_by"):
                friend = dev_name.get(e.get("device_id"), eid.split(".")[-1])
                if self.only and friend not in self.only:
                    continue
                if tk == "online" and eid.startswith("binary_sensor."):
                    self.on[eid] = friend
                elif tk == "in_game" and eid.startswith("binary_sensor."):
                    self.ig[eid] = friend
                elif tk == "has_game_pass" and eid.startswith("binary_sensor."):
                    self.gp[eid] = friend
                elif tk == "now_playing" and eid.startswith("sensor."):
                    self.np[eid] = friend
                elif tk == "last_online" and eid.startswith("sensor."):
                    self.lo[eid] = friend
                elif eid.startswith("sensor.") and (tk == "status" or eid.endswith("_status")):
                    self.st[eid] = friend
                elif tk == "gamer_score" and eid.startswith("sensor."):
                    self.gs[eid] = friend
        friends = sorted(set(self.on.values()) | set(self.np.values()))
        # Family Safety balance sensors (different integration) mapped by first name.
        for e in ents:
            eid = e["entity_id"]
            if eid.endswith("_balance") and "family_safety" in eid:
                for friend in friends:
                    if friend.split()[0].lower() in eid:
                        self.bal[eid] = friend
                        break
        # Family Safety "applications" sensors (different integration) by first name.
        self.appsens.clear(); self.scrsens.clear()
        for e in ents:
            eid = e["entity_id"]
            if "family_safety" not in eid:
                continue
            if eid.endswith("_applications"):
                target = self.appsens
            elif eid.endswith("_screen_time"):
                # The child's own screen-time figure (device time). Used only as a
                # ceiling check on the ally source — never as credited time.
                target = self.scrsens
            else:
                continue
            for friend in friends:
                if friend.split()[0].lower() in eid:
                    target[eid] = friend
                    break
        print(f"[+] tracking {len(friends)} Xbox friend(s): {friends}", flush=True)
        if self.bal:
            print(f"[+] Family Safety balance for: {sorted(set(self.bal.values()))}", flush=True)
        if self.appsens:
            print(f"[+] ally PC app usage for: {sorted(set(self.appsens.values()))} "
                  f"({len(self.not_games)} app(s) denylisted as non-games)", flush=True)

    async def _snapshot(self, ws):
        states = {s["entity_id"]: s for s in await self._cmd(ws, {"type": "get_states"})}
        now = datetime.now(timezone.utc)
        for eid, friend in self.np.items():          # titles first: a sign-out reads them
            self.xbox.np[friend] = _norm(states.get(eid, {}).get("state"))
        for eid, friend in self.lo.items():
            self._last_seen(friend, parse_dt(states.get(eid, {}).get("state")), now)
        self.st_seen = {eid: (parse_ts(states[eid].get("last_changed")), states[eid].get("state"))
                        for eid in self.st if eid in states}
        self.on_raw = {eid: str(states.get(eid, {}).get("state")) for eid in self.on}
        self._track_xbox_down(now)
        self.ha_down_since = None
        for eid, friend in self.ig.items():
            self.xbox.ig[friend] = _tri(states.get(eid, {}).get("state"))
        for eid, friend in self.np.items():
            st = states.get(eid, {})
            self.xbox.np[friend] = _norm(st.get("state"))
            self.xbox.plat[friend] = (st.get("attributes") or {}).get("platform")
        for eid, friend in self.on.items():
            self.xbox.set_online(
                friend, str(states.get(eid, {}).get("state", "")).lower() == "on", now,
            )
        for friend in set(self.np.values()):
            self.xbox._recompute(friend, now)
        # status
        for eid, friend in self.gs.items():
            self._set_status(friend, "gamerscore", _to_int(states.get(eid, {}).get("state")))
        for eid, friend in self.gp.items():
            self._set_status(friend, "hasGamePass", _tri(states.get(eid, {}).get("state")))
        for eid, friend in self.bal.items():
            self._set_status(friend, "msBalance", fmt_balance(states.get(eid, {}).get("state")))
        for eid, friend in self.scrsens.items():
            try:
                self.scr_minutes[friend] = float(states.get(eid, {}).get("state"))
                self.store.set_device_day(friend, now.astimezone(self.tz).date().isoformat(), self.scr_minutes[friend])
            except (TypeError, ValueError):
                pass
        for eid, friend in self.appsens.items():
            # Baseline only: _on_apps infers nothing until it has a prior sample.
            self._on_apps(friend, (states.get(eid, {}).get("attributes") or {}).get("applications"), now)
        for eid, friend in list(self.on.items()) + list(self.np.items()):
            pic = states.get(eid, {}).get("attributes", {}).get("entity_picture")
            if pic and str(pic).startswith("http") and "gamerpic" not in self.status.get(friend, {}):
                self._set_status(friend, "gamerpic", pic)

    async def _listen(self, ws):
        await self._cmd(ws, {"type": "subscribe_events", "event_type": "state_changed"})
        print("[+] watching… (Ctrl-C to stop)\n", flush=True)
        async for raw in ws:
            m = json.loads(raw)
            if m.get("type") != "event":
                continue
            d = m["event"]["data"]; eid = d.get("entity_id")
            ts = parse_ts(m["event"].get("time_fired"))
            new = (d.get("new_state") or {}).get("state")
            if eid in self.st:
                self.st_seen[eid] = (ts, new)
                if self.stalled is not None and str(new).lower() not in UNSET:
                    print(f"[+] Xbox integration is updating again (frozen since "
                          f"{self.stalled.astimezone(self.tz):%H:%M:%S})", flush=True)
                    self.stalled = None
            elif eid in self.on:
                self.on_raw[eid] = str(new)
                self._track_xbox_down(ts)
                self.xbox.set_online(self.on[eid], str(new).lower() == "on", ts)
            elif eid in self.ig:
                self.xbox.set_in_game(self.ig[eid], _tri(new), ts)
            elif eid in self.np:
                plat = ((d.get("new_state") or {}).get("attributes") or {}).get("platform")
                self.xbox.set_now_playing(self.np[eid], new, ts, plat)
            elif eid in self.lo:
                self._last_seen(self.lo[eid], parse_dt(new), ts)
            elif eid in self.gs:
                self._set_status(self.gs[eid], "gamerscore", _to_int(new))
            elif eid in self.gp:
                self._set_status(self.gp[eid], "hasGamePass", _tri(new))
            elif eid in self.bal:
                self._set_status(self.bal[eid], "msBalance", fmt_balance(new))
            elif eid in self.scrsens:
                try:
                    self.scr_minutes[self.scrsens[eid]] = float(new)
                    # 5.8.0: kept per day, so ally time is capped at it (and on backfill).
                    self.store.set_device_day(self.scrsens[eid], ts.astimezone(self.tz).date().isoformat(), float(new))
                except (TypeError, ValueError):
                    pass
            elif eid in self.appsens:
                attrs = (d.get("new_state") or {}).get("attributes") or {}
                self._on_apps(self.appsens[eid], attrs.get("applications"), ts)

    def _check_ally_ceiling(self, days, now):
        """Warn when credited ally time exceeds the child's own device screen time.

        Ally minutes come from per-app counters, which tick for any RUNNING
        process — a background shell or launcher can therefore out-accrue the
        time the device was actually in use (one shell once claimed 418 min
        against 152 min of screen time). A child cannot play longer than their
        device was on, so ally > device means something is being credited that
        is not play: almost always a background app that belongs in
        NOT_GAME_APPS. Diagnostic only — nothing is altered, because silently
        trimming a number would hide the cause.
        """
        today = now.astimezone(self.tz).date().isoformat()
        for friend, d in days.items():
            device = self.scr_minutes.get(friend)
            if not device or device <= 0:
                continue                      # no device figure: nothing to check
            ally = sum(g.get("minutes", 0) for g in d.get("games", [])
                       if g.get("platform") == "ally")
            if ally <= device:
                continue
            if self._ally_warned.get(friend) == today:
                continue                      # once a day is enough
            self._ally_warned[friend] = today
            worst = max((g for g in d.get("games", []) if g.get("platform") == "ally"),
                        key=lambda g: g.get("minutes", 0), default=None)
            hint = f' — biggest: "{worst.get("game")}" {worst.get("minutes")}m' if worst else ""
            print(f"  [!] {friend}: ally credited {ally:.0f}m but the device was only "
                  f"used {device:.0f}m today. A background app is probably being "
                  f"counted; add it to NOT_GAME_APPS{hint}", flush=True)

    # ---- ally (PC app usage via a Family Safety applications sensor) ----
    def _is_not_game(self, key):
        return is_not_game(key, self.not_games)

    def _on_apps(self, friend, applications, ts):
        """Turn per-app cumulative daily counters into ally sessions.

        The sensor reports, per app, minutes used so far TODAY. An app whose
        counter moved since the previous sample was running during that interval;
        one whose counter stood still was not. Everything except NOT_GAME_APPS is
        treated as a game, so a newly installed title is caught without config;
        anything newly seen is reported once so a mislabel can be denied.
        """
        prev = self._app_prev.setdefault(friend, {})
        last = self._app_seen.get(friend)
        self._app_seen[friend] = ts
        cur = {}
        for a in applications or []:
            name = str(a.get("app_name") or "")
            key = name.lower()
            if not key or self._is_not_game(key):
                continue                      # browser / launcher / utility: never play
            try:
                mins = float(a.get("usage_minutes") or 0)
            except (TypeError, ValueError):
                continue
            # Display-name map only: lets a runtime process show under the game's
            # name, and lets several processes resolve to ONE session, not two.
            title = self.game_apps.get(key, name)
            cur[title] = max(cur.get(title, 0.0), mins)
            # Review queue: anything not explicitly denied is credited as a game,
            # so say so once rather than letting a mislabel hide in the numbers.
            if key not in self.game_apps and mins >= ALLY_MIN_NEW_APP:
                self._app_new[name] = mins
                if key not in self._app_reported:
                    self._app_reported.add(key)
                    try:
                        self.store.note_app(name, friend, mins, ts)
                    except Exception as e:
                        print(f"  [ally] could not record app for review: {e}", flush=True)
                    print(f'  [ally] new app: "{name}" {mins:.0f} min today — counted as '
                          f'a game; add to NOT_GAME_APPS if it is not one', flush=True)

        active, reset = None, False
        best = 0.0
        for title, mins in cur.items():
            was = prev.get(title)
            prev[title] = mins
            if was is None:
                continue                      # first sight: baseline only, infer nothing
            delta = mins - was
            if delta < 0:
                reset = True                  # midnight rollover: reseed, credit nothing
            elif delta > 0 and delta > best:
                best, active = delta, title

        if last is None or reset:
            return                            # no interval to attribute yet
        if (ts - last) > APP_MAX_GAP:
            # The device was off, or we were not listening. A delta here cannot be
            # placed in time, so it is dropped rather than invented.
            if active:
                print(f"  [ally] {friend:<14} ignoring {best:.0f} min of {active} "
                      f"reported after a {(ts - last).total_seconds() / 60:.0f} min gap",
                      flush=True)
            return

        if active:
            self.ally.set_online(friend, True, ts)
            self.ally.set_in_game(friend, True, ts)
            self.ally.set_now_playing(friend, active, ts, "ally")
        else:
            self.ally.set_now_playing(friend, None, ts, "ally")
            self.ally.set_in_game(friend, False, ts)
            self.ally.set_online(friend, False, ts)

    # ---- Steam ----
    async def _steam_loop(self):
        ids = ",".join(self.steam_ids.values())
        by_id = {sid: friend for friend, sid in self.steam_ids.items()}
        url = ("https://api.steampowered.com/ISteamUser/GetPlayerSummaries/v2/?"
               + urllib.parse.urlencode({"key": self.steam_key, "steamids": ids}))
        while True:
            try:
                players = await asyncio.to_thread(self._get_json, url)
                players = players.get("response", {}).get("players", [])
                now = datetime.now(timezone.utc); seen = set()
                for p in players:
                    friend = by_id.get(str(p.get("steamid")))
                    if not friend:
                        continue
                    seen.add(friend)
                    title = p.get("gameextrainfo"); playing = bool(title)
                    self.steam.set_now_playing(friend, title, now)
                    self.steam.set_in_game(friend, playing, now)
                    self.steam.set_online(friend, playing, now)
                for friend in self.steam_ids:
                    if friend not in seen:
                        self.steam.set_online(friend, False, now)
                self.steam_fail_since = self.steam_error = None
            except Exception as e:
                print(f"[!] Steam poll failed: {e}", flush=True)
                if self.steam_fail_since is None:
                    self.steam_fail_since = datetime.now(timezone.utc)
                self.steam_error = str(e)[:200]
            await asyncio.sleep(STEAM_POLL)

    # ---- Kairos push ----
    async def _push_loop(self):
        while True:
            await asyncio.sleep(PUSH_INTERVAL)
            try:
                # Build the payload on the event-loop thread (that's where the
                # SQLite connection was created and where all writes happen); only
                # the blocking HTTP POST goes to a worker thread. Reading the DB
                # from a worker thread is what caused the "SQLite objects created
                # in a thread can only be used in that same thread" failures.
                payload = self._build_payload()
                resp = await asyncio.to_thread(self._post, payload, 5)
                print(f"[+] pushed to Kairos: matched={resp.get('matched')} unmatched={resp.get('unmatched')}", flush=True)
            except Exception as e:
                print(f"[!] Kairos push failed: {e}", flush=True)

    def _build_payload(self) -> dict:
        today = datetime.now(self.tz).date().isoformat()
        now = datetime.now(timezone.utc)
        extra_online = ([(f, "xbox", s, e) for (f, s, e) in self.xbox.live_online(now)]
                        + [(f, "steam", s, e) for (f, s, e) in self.steam.live_online(now)]
                        + [(f, "ally", s, e) for (f, s, e) in self.ally.live_online(now)])
        extra_games = ([(f, "xbox", g, s, e, plat) for (f, g, s, e, plat) in self.xbox.live_games(now)]
                       + [(f, "steam", g, s, e, None) for (f, g, s, e, plat) in self.steam.live_games(now)]
                       + [(f, "ally", g, s, e, plat) for (f, g, s, e, plat) in self.ally.live_games(now)])
        days = compute_daily(self.store, self.tz, set(self.steam_ids), extra_online, extra_games,
                             self.share_hosts, not_games=self.not_games)
        self._check_ally_ceiling(days, now)
        for friend in self.status:                       # include status even with no play today
            days.setdefault(friend, {"friend": friend, "date": today, "minutes": 0, "games": []})
        # Platform icons = the sources that actually earned credited game time today
        # (from compute_daily), not "seen anywhere in the DB retention window." A kid
        # merely online with no game shows no icon; one who genuinely played both
        # Xbox and Steam today shows both.
        for friend in days:
            srcs = days[friend].pop("sources", [])
            if srcs:
                days[friend]["platforms"] = srcs
            if friend in self.status:
                days[friend]["status"] = self.status[friend]
        return {"days": list(days.values()), "collector": self._health()}

    def _post(self, payload: dict, timeout: int = 20) -> dict:
        data = json.dumps(payload).encode()
        req = urllib.request.Request(
            self.kairos_url + "/api/v1/game-time/ingest", data=data, method="POST",
            headers={"Content-Type": "application/json", "X-Ingest-Token": self.ingest_token,
                     "User-Agent": "kairos-game-collector"})
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return json.loads(r.read().decode())

    @staticmethod
    def _get_json(url):
        req = urllib.request.Request(url, headers={"User-Agent": "kairos-game-collector"})
        with urllib.request.urlopen(req, timeout=8) as r:   # short: Steam re-polls every minute
            return json.loads(r.read().decode())


def _tzinfo(name):
    if ZoneInfo:
        try:
            return ZoneInfo(name)
        except Exception:
            pass
    return timezone.utc


def _print_app_review(store):
    rows = store.app_review_rows()
    if not rows:
        return
    print("\n--- ally apps credited as games but never classified ---")
    print("    Add any that are NOT games to NOT_GAME_APPS, then restart.")
    for app, friend, first, mins in rows:
        print(f"    {app:<34} {mins:>6.0f}m  (first seen {first[:10]})")


def print_summary(store, tz, steam_friends, share_hosts=None, not_games=None):
    today = datetime.now(tz).date().isoformat()
    days = compute_daily(store, tz, steam_friends, share_hosts=share_hosts, not_games=not_games)
    if not days:
        print(f"No sessions recorded today ({today}).")
        _print_app_review(store)          # still worth seeing on a quiet morning
        return
    print(f"\n=== Game time for {today} ===")
    for friend in sorted(days):
        d = days[friend]; tot = d["minutes"]
        # Name the sources that actually earned credited time rather than
        # assuming Xbox — ally and Steam can carry most or all of a day.
        srcs = ", ".join(d.get("sources") or []) or "no source"
        primary = "  [Steam-primary]" if friend in steam_friends else ""
        print(f"\n{friend} — {tot/60:.1f}h on {srcs}{primary} ({tot}m)")
        for g in sorted(d["games"], key=lambda x: -x["minutes"]):
            print(f"    {g['game']:<28} {g['minutes']/60:.1f}h  ({g['minutes']}m)")

    _print_app_review(store)


# Apps that are never play, shipped as a default so a fresh deployment is not
# wrong on day one. Generic Windows/vendor/browser/launcher names only — nothing
# here identifies a household or its library. NOT_GAME_APPS extends this set.
#
# Why a denylist and not an allowlist: the set of GAMES changes (a new title
# appears and an allowlist silently misses it, which is invisible), while the set
# of utilities is stable. Over-counting a new utility announces itself in the
# numbers and gets denied; under-counting a new game hides. Prefer the visible
# failure. Launchers live here too when the game reports separately or a runtime
# is the honest signal — a launcher left open accrues like a browser.
_DEFAULT_NOT_GAMES = """
amd radeon software, armoury crate, armoury crate se, asus command center,
asus glidex, asusupdater module, myasus, canon print assistant, click to do,
copilot, dolby access, dolby digital plus decoder for pc oems, gamingservicesui.exe,
microsoft clipchamp, microsoft edge, microsoft family, microsoft news,
microsoft photos, microsoft sticky notes, microsoft store,
microsoft store package dependency installer, microsoft teams, microsoft to do,
microsoft whiteboard, microsoft visual c++, mixed reality link, msn weather,
onedrive, outlook for windows, paint, phone link, power automate, powerpoint,
quick assist, shellhost, solitaire & casual games, windows calculator,
windows clock, windows feature experience pack, windows media player,
windows notepad, windows security, windows sound recorder, windows terminal,
word, excel, google chrome, firefox, brave, bravesoftware update,
braveupdate.exe, prism launcher, prism launcher installer, steam,
steam client webhelper, xbox, xbox app, the curseforge electron app, curseforge,
ea, ea app, epic games launcher, epicgameslauncher, gog galaxy, battle.net,
ubisoft connect, rockstar games launcher, riot client, itch,
discord, spotify, zoom, slack, vlc, notepad++, 7-zip
"""


def _split_list(raw):
    return [p.strip().lower() for p in (raw or "").replace("\n", ",").split(",") if p.strip()]


def _parse_not_games(raw):
    """Built-in non-game set, extended by NOT_GAME_APPS."""
    return set(_split_list(_DEFAULT_NOT_GAMES)) | set(_split_list(raw))


def is_not_game(key, not_games):
    """Denylist match: exact, or a prefix so a versioned display name still hits."""
    key = (key or "").lower()
    if key in not_games:
        return True
    return any(key.startswith(n) for n in not_games if len(n) >= 6)


def _parse_game_apps(raw):
    """GAME_APPS -> {lowercased app name: display title}.

    Display-name mapping only. It does NOT decide what is credited (the denylist
    does that): its job is to show a runtime process under the game's own name,
    and to let several processes resolve to ONE session instead of overlapping
    ones.
    """
    out = {}
    for part in (raw or "").split(","):
        part = part.strip()
        if not part:
            continue
        name, _, disp = part.partition("=")
        name = name.strip()
        if name:
            out[name.lower()] = (disp.strip() or name)
    return out


def _parse_steam_ids(raw):
    out = {}
    for part in (raw or "").split(","):
        part = part.strip()
        if "=" in part:
            name, sid = part.split("=", 1)
            out[name.strip()] = sid.strip()
    return out


def selftest():
    t = datetime(2026, 9, 12, 18, 0, tzinfo=timezone.utc)
    M = lambda n: t + timedelta(minutes=n)
    o, g = [], []
    eng = Engine(lambda f, s, e, m: o.append((f, round(m))),
                 lambda f, ga, s, e, m, plat=None: g.append((f, ga, round(m))))
    eng.set_online("P1", True, M(0)); eng.set_now_playing("P1", "Grounded", M(2))
    eng.set_in_game("P1", True, M(2)); eng.set_online("P1", False, M(20))
    eng.set_online("P1", True, M(21)); eng.set_last_online("P1", M(49))
    eng.set_online("P1", False, M(50)); eng.flush_all(M(200))
    assert ("P1", 49) in o and len([x for x in o if x[0] == "P1"]) == 1, o
    assert ("P1", "Grounded", 48) in g, g

    intervals = [(M(0), M(60), "Grounded", 2), (M(30), M(45), "Grounded", 1),
                 (M(70), M(80), "Grounded", 1), (M(90), M(100), "Halo", 1)]
    tot, per, _, _ = resolve_precedence(intervals)
    assert round(tot) == 80 and round(per["Grounded"]) == 70 and round(per["Halo"]) == 10, (tot, per)

    # source precedence: same title, same interval, Steam outranks Xbox -> Xbox earns
    # ZERO credited minutes, so it must NOT appear as a platform source.
    _t, _p, psrc, _ = resolve_precedence([(M(0), M(60), "Grounded", 2, "steam"),
                                       (M(0), M(60), "Grounded", 1, "xbox")])
    assert round(_t) == 60 and round(psrc.get("steam", 0)) == 60 and psrc.get("xbox", 0) == 0, psrc
    # genuinely separate Steam + Xbox play -> both sources credited.
    _t, _p, psrc, _ = resolve_precedence([(M(0), M(60), "DeepRock", 2, "steam"),
                                       (M(90), M(120), "Grounded", 1, "xbox")])
    assert sorted(sc for sc, mn in psrc.items() if round(mn) > 0) == ["steam", "xbox"], psrc
    # ...and the game's displayed platform follows the winner: Steam wins the shared
    # Grounded interval, so no lost Xbox/Windows device is attached to it.
    _t, _p, _ps, pplat = resolve_precedence([(M(0), M(60), "Grounded", 2, "steam", None),
                                             (M(0), M(60), "Grounded", 1, "xbox", "Windows")])
    assert pplat.get("Grounded") is None, pplat

    assert fmt_balance("12.50") == "$12.50"
    assert fmt_balance("$8") == "$8.00"
    assert fmt_balance("5.5 USD") == "$5.50"
    assert fmt_balance("unknown") is None
    # Rollup: an Xbox account merely ONLINE with no game logs 0 (the old code
    # counted online presence as game time); a real game still counts.
    # Midday today (5.9.1): near midnight the sessions crossed into tomorrow
    # and were cut to the day, failing the test for an hour a night.
    now = datetime.now(timezone.utc).replace(hour=8, minute=0, second=0, microsecond=0)
    st = Store(":memory:")
    st.add_online("P2", "xbox", now, now + timedelta(minutes=274), 274.0)
    st.add_game("P3", "xbox", "ARK", now, now + timedelta(minutes=53), 53.0)
    st.add_online("P3", "xbox", now, now + timedelta(minutes=160), 160.0)
    days = compute_daily(st, timezone.utc, set())
    assert days["P2"]["minutes"] == 0, days["P2"]
    assert days["P3"]["minutes"] == 53, days["P3"]

    # --- regression: a real multi-outage 2026-09-18 Grounded session --------
    # Confirmed Grounded 17:19:55, then Xbox presence blinked fully offline twice
    # mid-game (6m27s and 5m16s — both over the 5-min online window), then the game
    # signal ended at 18:06:06 for good while the account lingered online (party
    # chat) until 18:42. The two mid-game outages must be BRIDGED (game returned) and
    # counted; the post-18:06 online tail must add NOTHING. Expected ~46.2 min.
    eg = []
    eng2 = Engine(lambda *_: None,
                  lambda f, ga, s, e, m, plat=None: eg.append(round(m, 2)),
                  use_last_online=False, game_gap=XBOX_GAME_GAP)
    D = lambda h, mi, s=0: datetime(2026, 9, 18, h, mi, s, tzinfo=timezone.utc)
    def gon(h, mi, s=0):   # online + Grounded + in_game all on
        eng2.set_online("E", True, D(h, mi, s))
        eng2.set_now_playing("E", "Grounded", D(h, mi, s), "Windows")
        eng2.set_in_game("E", True, D(h, mi, s))
    def goff(h, mi, s=0):  # account drops offline (title/in_game clear too)
        eng2.set_now_playing("E", None, D(h, mi, s), "Windows")
        eng2.set_in_game("E", False, D(h, mi, s))
        eng2.set_online("E", False, D(h, mi, s))
    gon(17, 19, 55)
    goff(17, 39, 33)                 # gap 1 (6m27s) — bridge on return
    gon(17, 46, 0)
    goff(17, 52, 7)                  # gap 2 (5m16s) — bridge on return
    gon(17, 57, 23)
    eng2.set_in_game("E", False, D(18, 6, 6))       # game really ends here…
    eng2.set_now_playing("E", None, D(18, 6, 6), "Windows")
    eng2.set_online("E", False, D(18, 42, 0))       # …account lingered, then off
    eng2.flush_all(D(20, 0, 0))
    total = round(sum(eg), 1)
    assert len(eg) == 1 and 45.5 <= total <= 47.0, (eg, total)  # one joined session

    # --- regression: the 8-minute game reconnect window itself --------------
    # Bridge iff the SAME game returns within the window; never invent time.
    def sim(seq):
        got = []
        e = Engine(lambda *_: None,
                   lambda f, ga, s, en, mn, plat=None: got.append((ga, round(mn))),
                   use_last_online=False, game_gap=timedelta(minutes=8))
        T = lambda mins: datetime(2026, 1, 1, tzinfo=timezone.utc) + timedelta(minutes=mins)
        e.set_online("K", True, T(0))
        for mins, game in seq:
            e.set_now_playing("K", game, T(mins), "Xbox One")
            e.set_in_game("K", game is not None, T(mins))
        e.flush_all(T(seq[-1][0] + 60))
        return got
    assert sim([(0, "Grounded"), (10, None), (17, "Grounded"), (25, None)]) == [("Grounded", 25)], "7-min gap must bridge"
    assert sim([(0, "Grounded"), (10, None), (19, "Grounded"), (25, None)]) == [("Grounded", 10), ("Grounded", 6)], "9-min gap must NOT bridge"
    assert sim([(0, "Grounded"), (10, None)]) == [("Grounded", 10)], "no return -> add nothing"
    assert sim([(0, "Grounded"), (10, None), (17, "Halo"), (25, None)]) == [("Grounded", 10), ("Halo", 8)], "different game -> gap not counted"

    # --- regression: transient HA disconnect preserves the bridge ------------
    # A dropped WebSocket calls suspend() (stop open -> pending, don't flush), so a
    # reconnect that re-lands the same game within the window rejoins across it.
    def sim_ha(gap_min, game2="Grounded"):
        got = []
        e = Engine(lambda *_: None,
                   lambda f, ga, s, en, mn, plat=None: got.append((ga, round(mn))),
                   use_last_online=False, game_gap=timedelta(minutes=8))
        T = lambda mins: datetime(2026, 1, 1, tzinfo=timezone.utc) + timedelta(minutes=mins)
        e.set_online("K", True, T(0)); e.set_now_playing("K", "Grounded", T(0), "Xbox One"); e.set_in_game("K", True, T(0))
        e.suspend(T(20))                                            # HA socket drops
        r = 20 + gap_min                                           # reconnect snapshot order: np/ig, then online
        e.set_now_playing("K", game2, T(r), "Xbox One"); e.set_in_game("K", True, T(r)); e.set_online("K", True, T(r))
        e.set_now_playing("K", None, T(r + 10), "Xbox One"); e.set_in_game("K", False, T(r + 10))
        e.flush_all(T(r + 80))
        return got
    assert sim_ha(2) == [("Grounded", 32)], "HA reconnect 2 min -> one continuous session"
    assert sim_ha(9) == [("Grounded", 20), ("Grounded", 10)], "HA reconnect 9 min -> gap excluded"
    assert sim_ha(2, "Halo") == [("Grounded", 20), ("Halo", 10)], "HA reconnect to different game -> no bridge"

    # --- regression: platform metadata belongs to the SESSION -----------------
    # Grounded (Xbox One) stops -> pending; Halo (Windows) starts 2 min later, before
    # Grounded flushes. Grounded must stay Xbox One; Halo must be Windows — the later
    # game/device must not relabel the pending session.
    got2 = []
    e2 = Engine(lambda *_: None,
                lambda f, ga, s, en, mn, plat=None: got2.append((ga, round(mn), plat)),
                use_last_online=False, game_gap=timedelta(minutes=8))
    T2 = lambda mins: datetime(2026, 2, 1, tzinfo=timezone.utc) + timedelta(minutes=mins)
    e2.set_online("K", True, T2(0)); e2.set_now_playing("K", "Grounded", T2(0), "Xbox One"); e2.set_in_game("K", True, T2(0))
    e2.set_now_playing("K", None, T2(10), "Xbox One"); e2.set_in_game("K", False, T2(10))    # Grounded -> pending
    e2.set_now_playing("K", "Halo", T2(12), "Windows"); e2.set_in_game("K", True, T2(12))     # Halo starts before flush
    e2.set_now_playing("K", None, T2(20), "Windows"); e2.set_in_game("K", False, T2(20))
    e2.flush_all(T2(90))
    assert ("Grounded", 10, "Xbox One") in got2 and ("Halo", 8, "Windows") in got2, got2

    # --- ally source: allowlist, collapse, reset, long-gap, bridge --------------
    apps = _parse_game_apps("runtime=GameX , GameY")
    assert apps == {"runtime": "GameX", "gamey": "GameY"}, apps
    ng = _parse_not_games("UtilityApp, LauncherX")
    assert "utilityapp" in ng and "launcherx" in ng, "NOT_GAME_APPS not merged"
    assert "google chrome" in ng and "prism launcher" in ng, "built-in denylist missing"

    got3 = []
    cl = Client.__new__(Client)                      # no socket needed for this path
    cl.game_apps = {"runtime": "GameX"}
    cl.not_games = {"utilityapp", "launcherx"}
    cl._app_reported, cl._app_new = set(), {}
    cl._app_prev, cl._app_seen = {}, {}
    cl.ally = Engine(lambda *_: None,
                     lambda f, ga, st, en, mn, plat=None: got3.append((f, ga, round(mn))),
                     use_last_online=False, game_gap=ALLY_GAME_GAP)
    A = lambda mins: datetime(2026, 3, 1, tzinfo=timezone.utc) + timedelta(minutes=mins)
    def sample(at, **mins):
        cl._on_apps("P1", [{"app_name": k, "usage_minutes": v} for k, v in mins.items()], A(at))

    # Denylisted apps can never open a session, however fast they climb.
    sample(0, UtilityApp=0); sample(5, UtilityApp=5); sample(10, UtilityApp=10)
    cl.ally.flush_all(A(300))
    assert got3 == [], f"denylisted app credited: {got3}"

    # A denylisted LAUNCHER is ignored while its runtime drives the session, and
    # the runtime is shown under the game's display name.
    got3.clear(); cl._app_prev, cl._app_seen = {}, {}
    sample(0, LauncherX=0, runtime=0)                         # baseline
    for i in range(1, 7):                                     # 30 min of play
        sample(i * 5, LauncherX=i * 50, runtime=i * 5)        # launcher idles fast
    sample(35, LauncherX=300, runtime=30)                     # runtime frozen: stopped
    cl.ally.flush_all(A(300))
    assert len(got3) == 1 and got3[0][1] == "GameX", got3
    assert got3[0][2] == 30, f"launcher idle time leaked in: {got3}"

    # An UNKNOWN app (neither denied nor mapped) is credited as a game and
    # reported once for review — the whole point of the inversion.
    got3.clear(); cl._app_prev, cl._app_seen = {}, {}
    cl._app_reported, cl._app_new = set(), {}
    sample(0, **{"Brand New Game": 0})
    for i in range(1, 5):
        sample(i * 5, **{"Brand New Game": i * 5})
    sample(25, **{"Brand New Game": 20})
    cl.ally.flush_all(A(300))
    assert len(got3) == 1 and got3[0][1] == "Brand New Game", got3
    assert "brand new game" in cl._app_reported, cl._app_reported

    # One frozen poll inside a session must bridge, not split (12-min window).
    got3.clear(); cl._app_prev, cl._app_seen = {}, {}
    sample(0, GameY=0)
    sample(5, GameY=5); sample(10, GameY=10)
    sample(15, GameY=10)                                      # reporting hiccup
    sample(20, GameY=20); sample(25, GameY=25)
    cl.ally.flush_all(A(300))
    assert len(got3) == 1, f"frozen poll split the session: {got3}"

    # Midnight rollover (counter drops) credits nothing.
    got3.clear(); cl._app_prev, cl._app_seen = {}, {}
    sample(0, GameY=100); sample(5, GameY=3)
    cl.ally.flush_all(A(300))
    assert got3 == [], f"counter reset credited time: {got3}"

    # A delta reported after a long silence cannot be placed, so it is dropped.
    got3.clear(); cl._app_prev, cl._app_seen = {}, {}
    sample(0, GameY=0); sample(400, GameY=4)
    cl.ally.flush_all(A(900))
    assert got3 == [], f"post-gap delta invented a session: {got3}"

    # Overlapping ally + steam: steam wins the minute, it is counted ONCE.
    tot3, per3, psrc3, _ = resolve_precedence(
        [(M(0), M(60), "GameX", _PRIO["ally"], "ally", "ally"),
         (M(0), M(60), "GameX", _PRIO["steam"], "steam", None)])
    assert round(tot3) == 60 and list(psrc3) == ["steam"], (tot3, psrc3)

    # --- ally ceiling check: credited ally time cannot exceed device use -------
    cl2 = Client.__new__(Client)
    cl2.tz = timezone.utc
    cl2.scr_minutes = {"P1": 152.0, "P2": 0.0}
    cl2._ally_warned = {}
    day = {
        "P1": {"games": [{"game": "ShellApp", "minutes": 418, "platform": "ally"},
                         {"game": "RealGame", "minutes": 20, "platform": "ally"}]},
        "P2": {"games": [{"game": "RealGame", "minutes": 500, "platform": "ally"}]},
    }
    cl2._check_ally_ceiling(day, datetime(2026, 3, 1, tzinfo=timezone.utc))
    assert cl2._ally_warned.get("P1") == "2026-03-01", "ceiling breach not flagged"
    assert "P2" not in cl2._ally_warned, "warned without a device figure"
    cl2._check_ally_ceiling(day, datetime(2026, 3, 1, 12, tzinfo=timezone.utc))  # same day
    # under the ceiling: silent
    cl2._ally_warned.clear()
    cl2._check_ally_ceiling({"P1": {"games": [{"game": "RealGame", "minutes": 90,
                                               "platform": "ally"}]}},
                            datetime(2026, 3, 1, tzinfo=timezone.utc))
    assert cl2._ally_warned == {}, "warned while under the ceiling"
    # xbox/steam time is never measured against the PC ceiling
    cl2._check_ally_ceiling({"P1": {"games": [{"game": "Console", "minutes": 400,
                                               "platform": "Scarlett"}]}},
                            datetime(2026, 3, 1, tzinfo=timezone.utc))
    assert cl2._ally_warned == {}, "console time measured against the PC ceiling"

    # --- shared-console Game Pass passenger ----------------------------------
    H = lambda h, m: datetime(2026, 3, 1, h, m, tzinfo=timezone.utc)
    def mk():
        return {"P1": [("xbox", "Minecraft", "Xbox Series X|S", H(12, 37), H(13, 8))],
                "P2": [("xbox", "Minecraft", "Xbox Series X|S", H(12, 37), H(13, 8))]}

    # No hosts configured: nothing is dropped — guessing would invent data.
    g = _drop_shared_console_duplicates(mk(), set(), timezone.utc)
    assert len(g["P1"]) == 1 and len(g["P2"]) == 1, g

    # P1 is the signed-in Game Pass host: the passenger copy goes, the player stays.
    _shared_logged.clear()
    g = _drop_shared_console_duplicates(mk(), {"P1"}, timezone.utc)
    assert g["P1"] == [] and len(g["P2"]) == 1, g

    # Same game on TWO consoles: boundaries differ, so both are genuine.
    _shared_logged.clear()
    two = {"P1": [("xbox", "Minecraft", "Xbox Series X|S", H(12, 37), H(13, 8))],
           "P2": [("xbox", "Minecraft", "Xbox Series X|S", H(12, 51), H(13, 40))]}
    g = _drop_shared_console_duplicates(two, {"P1"}, timezone.utc)
    assert len(g["P1"]) == 1 and len(g["P2"]) == 1, g

    # Times either side of a minute edge still pair (v: pairwise match, Dec 2026).
    _shared_logged.clear()
    S = lambda h, m, sec: datetime(2026, 3, 1, h, m, sec, tzinfo=timezone.utc)
    edge = {"P1": [("xbox", "Fortnite", "Xbox Series X|S", S(12, 0, 29), S(14, 0, 29))],
            "P2": [("xbox", "Fortnite", "Xbox Series X|S", S(12, 0, 31), S(14, 0, 31))]}
    g = _drop_shared_console_duplicates(edge, {"P1"}, timezone.utc)
    assert g["P1"] == [] and len(g["P2"]) == 1, g

    # Several sessions of one game: every pair is checked, not just the last (5.8.1).
    _shared_logged.clear()
    many = {"P1": [("xbox", "Minecraft", "Xbox One", H(10, 0), H(10, 30)),
                   ("xbox", "Minecraft", "Xbox One", H(14, 28), H(14, 57)),
                   ("xbox", "Minecraft", "Xbox One", H(18, 0), H(18, 45))],
            "P2": [("xbox", "Minecraft", "Xbox One", H(14, 28), H(14, 57)),
                   ("xbox", "Minecraft", "Xbox One", H(20, 0), H(20, 15))]}
    g = _drop_shared_console_duplicates(many, {"P1"}, timezone.utc)
    assert [(r[3].hour, r[3].minute) for r in g["P1"]] == [(10, 0), (18, 0)], g
    assert len(g["P2"]) == 2, g

    # The host playing alone is never dropped.
    _shared_logged.clear()
    solo = {"P1": [("xbox", "Halo", "Xbox Series X|S", H(9, 0), H(9, 30))]}
    g = _drop_shared_console_duplicates(solo, {"P1"}, timezone.utc)
    assert len(g["P1"]) == 1, g

    # Ally/Steam rows are never touched: only console presence can be shared.
    _shared_logged.clear()
    al = {"P1": [("ally", "GameX", "ally", H(12, 37), H(13, 8))],
          "P2": [("ally", "GameX", "ally", H(12, 37), H(13, 8))]}
    g = _drop_shared_console_duplicates(al, {"P1"}, timezone.utc)
    assert len(g["P1"]) == 1 and len(g["P2"]) == 1, g

    # --- 5.8.0: a session counts only inside the day; ally capped at screen time --
    st3 = Store(":memory:")
    utc = timezone.utc
    Z = lambda d, h, m: datetime(2026, 12, d, h, m, tzinfo=utc)
    st3.add_game("P1", "ally", "Minecraft for Windows", Z(25, 20, 0), Z(26, 14, 0), 1080.0, "ally")
    st3.add_game("P1", "xbox", "Halo", Z(25, 12, 0), Z(25, 13, 0), 60.0, "Xbox Series X|S")
    d25 = compute_daily(st3, utc, set(), day=date(2026, 12, 25))
    assert d25["P1"]["minutes"] == 60 + 240, d25          # 20:00–24:00 only, plus Halo
    d26 = compute_daily(st3, utc, set(), day=date(2026, 12, 26))
    assert d26["P1"]["minutes"] == 14 * 60, d26           # the rest lands on the 26th
    st3.put_device_day("P1", "2026-12-25", 90)
    d25 = compute_daily(st3, utc, set(), day=date(2026, 12, 25))
    assert d25["P1"]["minutes"] == 60 + 90, d25           # ally cut to screen time; Halo kept
    # 5.9.0: the day's sessions as credited, start and end, the cut one flagged
    ss = d25["P1"]["sessions"]
    assert [(x["game"], x["start"], x["end"], x["minutes"]) for x in ss] == [
        ("Halo", "2026-12-25T12:00:00Z", "2026-12-25T13:00:00Z", 60),
        ("Minecraft for Windows", "2026-12-25T20:00:00Z", "2026-12-25T21:30:00Z", 90)], ss
    assert ss[1].get("capped") is True and "capped" not in ss[0], ss
    # 5.9.1: a cut session says when the game was really closed
    assert ss[1]["openEnd"] > ss[1]["end"] and "openEnd" not in ss[0], ss
    # back-to-back stretches of one game are one session; a gap makes two
    segs = []
    resolve_precedence([(Z(25, 9, 0), Z(25, 9, 30), "G", 2, "xbox", None),
                        (Z(25, 9, 30), Z(25, 10, 0), "G", 2, "xbox", None),
                        (Z(25, 11, 0), Z(25, 11, 20), "G", 2, "xbox", None)], segs)
    assert [(a.hour, a.minute, b.hour, b.minute) for a, b, *_ in segs] == [(9, 0, 10, 0), (11, 0, 11, 20)], segs
    # an in-progress session ends "now" and says so
    live = compute_daily(st3, utc, set(), day=date(2026, 12, 25),
                         extra_games=[("P2", "xbox", "Halo", Z(25, 15, 0), Z(25, 15, 40), "Xbox One")])
    assert live["P2"]["sessions"][0].get("live") is True, live["P2"]
    st3.set_device_day("P1", "2026-12-25", 30)            # a lower reading never shrinks it
    assert st3.device_minutes("2026-12-25")["P1"] == 90
    # 0 is a real figure: the device wasn't used, so no ally time (5.8.2)
    g0 = _cap_ally({"P1": [("ally", "A", "ally", Z(25, 10, 0), Z(25, 11, 0)),
                           ("xbox", "H", "Xbox One", Z(25, 12, 0), Z(25, 13, 0))]}, {"P1": 0.0})
    assert [r[1] for r in g0["P1"]] == ["H"], g0
    # in order: earlier ally sessions keep their time, the late one is cut
    g = _cap_ally({"P1": [("ally", "A", "ally", Z(25, 10, 0), Z(25, 11, 0)),
                          ("ally", "B", "ally", Z(25, 20, 0), Z(25, 23, 0))]}, {"P1": 90})
    assert [(r[1], (r[4] - r[3]).total_seconds() / 60) for r in g["P1"]] == [("A", 60.0), ("B", 30.0)], g

    # --- backfill: a day recorded before a fix recomputes under current rules --
    st2 = Store(":memory:")
    B = lambda d, h, m: datetime(2026, 11, d, h, m, tzinfo=timezone.utc)
    st2.add_game("P1", "ally", "Xbox App", B(12, 8, 0), B(12, 23, 0), 900.0, "ally")
    st2.add_game("P1", "ally", "RealGame", B(12, 18, 0), B(12, 20, 0), 120.0, "ally")
    deny = _parse_not_games("")
    old = compute_daily(st2, timezone.utc, set(), day=date(2026, 11, 12))
    assert old["P1"]["minutes"] == 900, old            # as recorded, before the fix
    new = compute_daily(st2, timezone.utc, set(), day=date(2026, 11, 12), not_games=deny)
    assert new["P1"]["minutes"] == 120, new            # shell dropped at read time
    assert [g["game"] for g in new["P1"]["games"]] == ["RealGame"], new
    # a denied title never silently removes CONSOLE play, only ally rows
    st2.add_game("P2", "xbox", "Xbox App", B(12, 9, 0), B(12, 10, 0), 60.0, "Xbox Series X|S")
    keep = compute_daily(st2, timezone.utc, set(), day=date(2026, 11, 12), not_games=deny)
    assert keep["P2"]["minutes"] == 60, keep
    # an untouched day computes the same with or without the denylist
    st2.add_game("P1", "xbox", "RealGame", B(13, 9, 0), B(13, 10, 0), 60.0, "Xbox Series X|S")
    assert (compute_daily(st2, timezone.utc, set(), day=date(2026, 11, 13))["P1"]["minutes"]
            == compute_daily(st2, timezone.utc, set(), day=date(2026, 11, 13),
                             not_games=deny)["P1"]["minutes"] == 60)

    # --- 5.5.0: a missed "online off" closed later at HA's change time -------
    # The reconcile loop calls set_online(False, last_changed) long after the
    # fact; the session must end at last_changed, not when it was noticed.
    rg = []
    eng5 = Engine(lambda *_: None,
                  lambda f, ga, s, e, m, plat=None: rg.append(round(m)),
                  use_last_online=False, game_gap=XBOX_GAME_GAP)
    R = lambda h, mi: datetime(2026, 12, 20, h, mi, tzinfo=timezone.utc)
    eng5.set_online("M", True, R(18, 17))
    eng5.set_in_game("M", True, R(18, 17))
    eng5.set_now_playing("M", "Fortnite", R(18, 17), "Xbox One")
    # HA went "unknown" at 18:56 with no event; noticed at 03:45 the next day.
    live = [round(_mins(st, en)) for (_f, _t, st, en, _m) in eng5.live_games(R(23, 59))]
    assert live == [342], live                         # what was wrongly being pushed
    eng5.set_online("M", False, R(18, 56))
    eng5.flush_all(R(23, 59))
    assert rg == [39], rg                              # 18:17 → 18:56, nothing after

    # --- 5.6.0: frozen-integration watchdog ---------------------------------
    T = lambda h, mi, se=0: datetime(2026, 12, 20, h, mi, se, tzinfo=timezone.utc)
    # The real 20 Dec statuses at the moment the integration froze (19:06:41 UTC).
    seen = {"a": (T(19, 6, 41), "Last seen 40m ago: Minecraft"),
            "b": (T(19, 6, 11), "Last seen 26m ago: Home"),
            "c": (T(18, 56, 31), "Fortnite"),
            "d": (T(19, 1, 36), "Online")}
    assert stale_since(seen, T(19, 9, 0)) is None          # still within the minute tick
    assert stale_since(seen, T(19, 10, 0)) == T(19, 6, 41)  # overdue → frozen since last change
    hourly = {"x": (T(15, 0), "Last seen 9h ago: Home"), "y": (T(14, 0), "Online")}
    assert stale_since(hourly, T(16, 4)) is None
    assert stale_since(hourly, T(16, 6)) == T(15, 0)
    quiet = {"y": (T(10, 0), "Online"), "z": (T(9, 0), "PUBG: BATTLEGROUNDS"),
             "w": (T(8, 0), "Last seen 1mo ago: Home")}
    assert stale_since(quiet, T(23, 0)) is None             # nothing that must tick
    # Ending sessions at the frozen moment: Fortnite 18:17:15 → 19:06:41, nothing after.
    wg = []
    eng6 = Engine(lambda *_: None, lambda f, ga, s, e, m, plat=None: wg.append((ga, round(m))),
                  use_last_online=False, game_gap=XBOX_GAME_GAP)
    eng6.set_online("M", True, T(18, 17, 15)); eng6.set_in_game("M", True, T(18, 17, 15))
    eng6.set_now_playing("M", "Fortnite", T(18, 17, 15), "Xbox One")
    eng6.set_now_playing("M", "Peak", T(19, 8, 0), "Xbox One")   # opened after the freeze point
    eng6.suspend(T(19, 6, 41))
    eng6.flush_all(T(23, 0))
    assert wg == [("Fortnite", 51), ("Peak", 0)], wg

    # --- 5.7.0: health report -----------------------------------------------
    cl = Client("http://ha.local:8123", "t", Store(":memory:"), timezone.utc, None,
                "k", {"S": "1"}, None, None)
    cl.on = {"binary_sensor.a": "A", "binary_sensor.b": "B"}
    h = cl._health()
    assert h["ha"]["state"] == "down" and h["xbox"]["state"] == "ok" and h["steam"]["state"] == "ok", h
    cl.ha_down_since = None
    cl.on_raw = {"binary_sensor.a": "unavailable", "binary_sensor.b": "off"}
    cl._track_xbox_down(T(21, 54, 50))
    assert cl._health()["xbox"] == {"state": "ok"}                  # one account offline isn't down
    cl.on_raw["binary_sensor.b"] = "unavailable"
    cl._track_xbox_down(T(21, 54, 50))
    cl._track_xbox_down(T(22, 0))                                  # keeps the first time
    assert cl._health()["xbox"] == {"state": "down", "since": T(21, 54, 50).isoformat()}
    cl.stalled = T(19, 6, 41)
    assert cl._health()["xbox"]["state"] == "frozen"
    cl.steam_fail_since, cl.steam_error = T(20, 0), "timed out"
    assert cl._health()["steam"]["state"] == "failing"
    off = Client(None, None, Store(":memory:"), timezone.utc, None, None, {}, None, None)._health()
    assert (off["ha"], off["xbox"], off["steam"]) == ({"state": "off"},) * 3, off

    # 5.10.0 — signed out, presence repeating (1 Jan 2027, from HA's history).
    # A child played Fortnite 13:10–15:12 and signed out; Xbox then flipped
    # between "Fortnite" and "Last seen …" every 30–90 s for five hours, and the
    # last-seen sensor between the sign-out time and an older cached one.
    D = lambda h, m, sec=0: datetime(2027, 1, 1, h, m, sec, tzinfo=timezone.utc)
    def play(ev, who, title, a, b):
        ev += [(a, "online", who, "on", None), (a, "in_game", who, "on", None),
               (a, "now_playing", who, title, "Xbox One")]
    def repeat(ev, who, title, a, b, old):
        t, n = a, 0
        while t < b:
            n += 1
            on = n % 2 == 0
            ev += [(t, "online", who, "on" if on else "off", None),
                   (t, "in_game", who, "on" if on else "off", None),
                   (t, "now_playing", who, title if on else "unknown", "Xbox One"),
                   (t, "last_online", who, "unknown" if on else old, None)]
            t += timedelta(seconds=30 + (n * 37) % 90)
    ev = [(D(12, 0), "last_online", "P3", "2026-12-31T23:53:20+00:00", None)]
    play(ev, "P3", "Fortnite", D(13, 10, 17), None)
    ev += [(D(15, 12, 52), "online", "P3", "off", None), (D(15, 12, 52), "in_game", "P3", "off", None),
           (D(15, 12, 52), "now_playing", "P3", "unknown", None),
           (D(15, 12, 52), "last_online", "P3", "2027-01-01T15:12:43+00:00", None)]
    repeat(ev, "P3", "Fortnite", D(15, 13, 24), D(20, 30), "2027-01-01T15:12:43+00:00")
    done, still = replay(ev, D(21, 0))
    mine = [(g_, a, b) for f, g_, a, b, m, p in done if f == "P3"]
    assert mine == [("Fortnite", D(13, 10, 17), D(15, 12, 43))] and not still, (mine, still)

    # The sign-out ends the game even when the last-seen time arrives after a
    # later flicker, and an OLDER cached last-seen time is never a sign-out.
    eng_s = Engine(lambda *a: None, lambda f, ga, a, b, m, p=None: g.append((f, ga, a, b)), signout=True)
    g = []
    eng_s.set_last_online("P3", D(9, 0), D(12, 0))          # first reading: hours old, nothing open
    assert "P3" not in eng_s.blocked
    eng_s.set_online("P3", True, D(13, 0)); eng_s.set_in_game("P3", True, D(13, 0))
    eng_s.set_now_playing("P3", "Fortnite", D(13, 0))
    eng_s.set_last_online("P3", D(8, 0), D(13, 30))         # older: ignored
    assert eng_s.gc.open.get("P3", (None,))[0] == "Fortnite"
    eng_s.set_last_online("P3", D(14, 0), D(14, 3))         # signed out at 14:00
    assert g == [("P3", "Fortnite", D(13, 0), D(14, 0))] and eng_s.blocked["P3"][0] == "Fortnite", g
    # A different game counts at once.
    eng_s.set_now_playing("P3", "Minecraft", D(14, 5))
    assert "P3" not in eng_s.blocked and eng_s.gc.open["P3"][0] == "Minecraft"

    # A last-seen tick during real, steady play: the game is blocked, then
    # counts again from when it was steadily shown (after SIGNOUT_STEADY).
    ev = []
    play(ev, "P2", "PEAK", D(18, 0), None)
    ev.append((D(18, 20), "last_online", "P2", "2027-01-01T18:20:00+00:00", None))
    ev.append((D(18, 20, 1), "in_game", "P2", "on", None))
    ev += [(D(19, 0), "online", "P2", "off", None)]
    done, _ = replay(ev + [(D(12, 0), "last_online", "P2", "2027-01-01T09:00:00+00:00", None)], D(20, 0))
    tot = sum(m for f, *_r, m, p in [(r[0], r[1], r[2], r[3], r[4], r[5]) for r in done] if f == "P2")
    assert tot >= 59, done

    # Game Pass: the host signed in after the game started and left a few
    # seconds early (1 Jan 2027) — still inside the player's session, a copy.
    _shared_logged.clear()
    inside = {"P1": [("xbox", "PEAK", "Xbox Series X|S", D(18, 30, 35), D(19, 50, 48))],
              "P4": [("xbox", "PEAK", "Xbox Series X|S", D(18, 30, 3), D(19, 50, 48))]}
    g2 = _drop_shared_console_duplicates(inside, {"P1"}, timezone.utc)
    assert g2["P1"] == [] and len(g2["P4"]) == 1, g2
    _shared_logged.clear()
    later = {"P1": [("xbox", "PEAK", "Xbox Series X|S", D(18, 30), D(19, 0))],
             "P2": [("xbox", "PEAK", "Xbox Series X|S", D(17, 56), D(19, 52))]}
    assert _drop_shared_console_duplicates(later, {"P1"}, timezone.utc)["P1"] == []

    # The whole day, when the fixture is there (the repo, not the image).
    fx = os.path.join(os.path.dirname(os.path.abspath(__file__)), "tests", "xbox-2027-01-01.tsv")
    if os.path.exists(fx):
        ev = []
        for line in open(fx, encoding="utf-8"):
            if line.startswith("#") or not line.strip():
                continue
            ts_, kind, who, state, plat = (line.rstrip("\n").split("\t") + [""])[:5]
            ev.append((parse_ts(ts_), kind, who, state, plat or None))
        done, still = replay(ev, datetime(2027, 1, 2, 3, 0, tzinfo=timezone.utc))
        tot = {}
        for f, g_, a, b, m, p in done:
            tot[f] = tot.get(f, 0) + m
        # P3 (credited 7.6 h live): 2 h, then signed out. P4 stopped PEAK at 7:50 PM.
        assert 120 <= tot.get("P3", 0) <= 125, tot
        p4 = [(a, b) for f, g_, a, b, m, p in done if f == "P4" and g_ == "PEAK"]
        assert p4 and max(b for _, b in p4) <= datetime(2027, 1, 2, 1, 51, tzinfo=timezone.utc), p4
        # P1's PEAK is the Game Pass copy inside P4's.
        mk1 = {f: [("xbox", g_, p, a, b) for ff, g_, a, b, m, p in done if ff == f] for f in ("P1", "P4")}
        _shared_logged.clear()
        assert not [r for r in _drop_shared_console_duplicates(mk1, {"P1"}, timezone.utc)["P1"] if r[1] == "PEAK"]

    # Blocks survive a restart (kept in SQLite).
    st_ = Store(":memory:")
    c1 = Client(None, None, st_, timezone.utc, None, None, {}, None, None)
    c1.xbox.np["P3"] = "Fortnite"
    c1._last_seen("P3", D(20, 35), D(20, 39))               # first reading, recent: blocks
    assert c1.xbox.blocked["P3"][0] == "Fortnite"
    c2 = Client(None, None, st_, timezone.utc, None, None, {}, None, None)
    assert c2.xbox.blocked["P3"][0] == "Fortnite" and c2.xbox.lo_max["P3"] == D(20, 35)

    print("selftest OK \u2713")


def replay(events, end, game_gap=None):
    """Run one day of Home Assistant history through the live Xbox engine (5.10.0).

    `events` are (ts, kind, friend, state, platform), kind one of online,
    in_game, now_playing, last_online. The engine sees them in order with its
    20-second flush in between, exactly as live. Returns (finished, still_open):
    finished sessions as (friend, game, start, end, minutes, platform); still
    open ones (the live collector will write those) as (friend, game, start).
    """
    done = []
    eng = Engine(lambda *a: None, lambda f, g, a, b, m, p=None: done.append((f, g, a, b, m, p)),
                 use_last_online=True, game_gap=game_gap or XBOX_GAME_GAP, signout=True)
    events = sorted(events, key=lambda e: (e[0], e[1] == "last_online"))
    t = events[0][0] if events else end
    for ts, kind, friend, state, plat in events:
        while t + timedelta(seconds=FLUSH_INTERVAL) <= ts:
            t += timedelta(seconds=FLUSH_INTERVAL)
            eng.flush(t)
        t = max(t, ts)
        if kind == "online":
            eng.set_online(friend, str(state).lower() == "on", ts)
        elif kind == "in_game":
            eng.set_in_game(friend, _tri(state), ts)
        elif kind == "now_playing":
            eng.set_now_playing(friend, state, ts, plat)
        elif kind == "last_online":
            eng.set_last_online(friend, parse_dt(state), ts)
    while t + timedelta(seconds=FLUSH_INTERVAL) <= end:
        t += timedelta(seconds=FLUSH_INTERVAL)
        eng.flush(t)
    still = [(f, g, st) for f, g, st, _, _ in eng.live_games(end)]
    return done, still


def replay_ha(store, tz, steam_friends, share_hosts, kairos_url, ingest_token, spec, dry_run,
              not_games=None):
    """--replay-ha DAY: rebuild a day's Xbox sessions from Home Assistant's own
    history (5.10.0), replace them in SQLite, then --backfill the day.

    For a day recorded under older rules, or by a collector that was down:
    HA keeps every state change (its recorder, 10 days by default), so the day
    can be run again through today's engine. Steam and ally rows are untouched.
    On today, sessions still going are left to the live collector.
    """
    try:
        day = date.fromisoformat(spec.strip())
    except ValueError:
        sys.exit("--replay-ha wants a day, YYYY-MM-DD.")
    ha_url, ha_token = os.getenv("HA_URL"), os.getenv("HA_TOKEN")
    if not (ha_url and ha_token):
        sys.exit("Set HA_URL and HA_TOKEN.")
    c = Client(ha_url, ha_token, store, tz, None, None, {}, None, None)

    async def discover():
        async with websockets.connect(c.ws_url, max_size=8_000_000) as ws:
            await c._auth(ws); await c._discover(ws)
    asyncio.run(discover())
    kinds = {}
    for d, k in ((c.on, "online"), (c.ig, "in_game"), (c.np, "now_playing"), (c.lo, "last_online")):
        for eid, friend in d.items():
            kinds[eid] = (k, friend)
    d0 = datetime.combine(day, datetime.min.time()).replace(tzinfo=tz)
    day_start, day_end = d0.astimezone(timezone.utc), (d0 + timedelta(days=1)).astimezone(timezone.utc)
    now = datetime.now(timezone.utc)
    start, end = day_start - timedelta(hours=3), min(day_end + timedelta(hours=3), now)
    q = urllib.parse.urlencode({"filter_entity_id": ",".join(kinds), "end_time": end.isoformat(),
                               "significant_changes_only": "0"})
    req = urllib.request.Request(f"{c.ha_url}/api/history/period/{start.isoformat()}?{q}",
                                 headers={"Authorization": f"Bearer {ha_token}"})
    with urllib.request.urlopen(req, timeout=120) as r:
        hist = json.loads(r.read().decode())
    events = []
    for series in hist:
        for st in series:
            k = kinds.get(st.get("entity_id"))
            if k:
                events.append((parse_ts(st.get("last_changed")), k[0], k[1], st.get("state"),
                               (st.get("attributes") or {}).get("platform")))
    if not events:
        sys.exit(f"HA has no Xbox history for {day} (its recorder keeps about 10 days).")
    done, still = replay(events, end)
    rows = [(f, g, a, b, m, p) for f, g, a, b, m, p in done if day_start <= a < day_end]
    print(f"replay {day} from Home Assistant: {len(events)} changes" + ("   [dry run]" if dry_run else ""))
    for f, g, a, b, m, p in sorted(rows, key=lambda r: r[2]):
        print(f"  {f:<14} {g:<30} {a.astimezone(tz):%H:%M}\u2192{b.astimezone(tz):%H:%M}  {m:>5.1f} min")
    for f, g, a in still:
        print(f"  {f:<14} {g:<30} {a.astimezone(tz):%H:%M}\u2192 still going (left to the live collector)")
    if dry_run:
        print("dry run — SQLite unchanged, nothing pushed.")
        return
    store.replace_xbox_games(day_start, day_end, rows)
    print(f"replaced {day}'s Xbox sessions in SQLite.")
    backfill(store, tz, steam_friends, share_hosts, kairos_url, ingest_token, day.isoformat(), False, not_games)


def backfill(store, tz, steam_friends, share_hosts, kairos_url, ingest_token, spec, dry_run,
             not_games=None):
    """Recompute earlier days from stored sessions and re-push them to Kairos.

    Days recorded before a fix keep their old, wrong totals in Kairos's durable
    history: the local SQLite buffer ages out, Postgres does not. Because every
    number is derived at read time, replaying a stored day under the current
    rules corrects it without touching the sessions themselves.

    The push is the same idempotent upsert-replace the live loop uses, so a
    replayed day overwrites that day's games wholesale. Status (balance,
    gamerscore, Game Pass) is NOT sent: those are live values with no historical
    record, and guessing today's balance onto an old day would be inventing data.
    """
    try:
        if ":" in spec:
            a, b = spec.split(":", 1)
            start, end = date.fromisoformat(a.strip()), date.fromisoformat(b.strip())
        elif spec.isdigit():
            end = datetime.now(tz).date() - timedelta(days=1)
            start = end - timedelta(days=int(spec) - 1)
        else:
            start = end = date.fromisoformat(spec.strip())
    except ValueError:
        sys.exit("--backfill wants YYYY-MM-DD, YYYY-MM-DD:YYYY-MM-DD, or a number of days.")
    if start > end:
        start, end = end, start

    print(f"backfill {start} .. {end}" + ("   [dry run]" if dry_run else ""), flush=True)
    sent = skipped = 0
    day = start
    while day <= end:
        days = compute_daily(store, tz, steam_friends, share_hosts=share_hosts, day=day,
                             not_games=not_games)
        for friend in days:                       # status is live-only; never backdated
            days[friend].pop("status", None)
            srcs = days[friend].pop("sources", [])
            if srcs:
                days[friend]["platforms"] = srcs
        if not days:
            print(f"  {day}  no stored sessions — skipped (nothing to correct)", flush=True)
            skipped += 1
        else:
            line = ", ".join(f"{f} {days[f]['minutes']}m" for f in sorted(days))
            print(f"  {day}  {line}", flush=True)
            if not dry_run:
                try:
                    _post_payload(kairos_url, ingest_token, {"days": list(days.values())})
                    sent += 1
                except Exception as e:
                    print(f"  {day}  PUSH FAILED: {e}", flush=True)
        day += timedelta(days=1)
    if dry_run:
        print("dry run — nothing was pushed. Re-run without --dry-run to apply.", flush=True)
    else:
        print(f"pushed {sent} day(s), skipped {skipped}.", flush=True)


def _post_payload(kairos_url, ingest_token, payload):
    data = json.dumps(payload).encode()
    req = urllib.request.Request(
        kairos_url.rstrip("/") + "/api/v1/game-time/ingest", data=data, method="POST",
        headers={"Content-Type": "application/json", "X-Ingest-Token": ingest_token,
                 "User-Agent": "kairos-game-collector"})
    with urllib.request.urlopen(req, timeout=10) as r:
        return json.loads(r.read().decode())


def main():
    if "--selftest" in sys.argv:
        return selftest()
    tz = _tzinfo(os.getenv("TZ_NAME", "America/Chicago"))
    store = Store(os.getenv("DB_PATH") or DEFAULT_DB)
    steam_ids = _parse_steam_ids(os.getenv("STEAM_IDS", ""))
    if "--summary" in sys.argv:
        return print_summary(store, tz, set(steam_ids),
                             set(x.strip() for x in os.getenv("GAMEPASS_HOSTS", "").split(",") if x.strip()),
                             _parse_not_games(os.getenv("NOT_GAME_APPS", "")))
    if "--screen-time" in sys.argv:
        # 5.8.0: set a past day's device screen time (from Microsoft Family) so
        # --backfill can cap that day's ally time: --screen-time DAY FRIEND MINUTES.
        i = sys.argv.index("--screen-time")
        try:
            day, friend, mins = sys.argv[i + 1], sys.argv[i + 2], float(sys.argv[i + 3])
            date.fromisoformat(day)
        except (IndexError, ValueError):
            sys.exit("--screen-time needs DAY (YYYY-MM-DD), FRIEND and MINUTES.")
        store.put_device_day(friend, day, mins)
        print(f"{friend} {day}: device screen time {mins:.0f}m. Run --backfill {day} to recompute.")
        return
    if "--replay-ha" in sys.argv:
        i = sys.argv.index("--replay-ha")
        if i + 1 >= len(sys.argv):
            sys.exit("--replay-ha needs a day, YYYY-MM-DD.")
        kairos_url, ingest_token = os.getenv("KAIROS_URL"), os.getenv("GAMETIME_INGEST_TOKEN")
        dry = "--dry-run" in sys.argv
        if not dry and not (kairos_url and ingest_token):
            sys.exit("Set KAIROS_URL and GAMETIME_INGEST_TOKEN to push, or pass --dry-run.")
        return replay_ha(store, tz, set(steam_ids),
                         set(x.strip() for x in os.getenv("GAMEPASS_HOSTS", "").split(",") if x.strip()),
                         kairos_url, ingest_token, sys.argv[i + 1], dry,
                         _parse_not_games(os.getenv("NOT_GAME_APPS", "")))
    if "--backfill" in sys.argv:
        i = sys.argv.index("--backfill")
        if i + 1 >= len(sys.argv):
            sys.exit("--backfill needs a date, a range, or a number of days.")
        kairos_url, ingest_token = os.getenv("KAIROS_URL"), os.getenv("GAMETIME_INGEST_TOKEN")
        dry = "--dry-run" in sys.argv
        if not dry and not (kairos_url and ingest_token):
            sys.exit("Set KAIROS_URL and GAMETIME_INGEST_TOKEN to push, or pass --dry-run.")
        return backfill(store, tz, set(steam_ids),
                        set(x.strip() for x in os.getenv("GAMEPASS_HOSTS", "").split(",") if x.strip()),
                        kairos_url, ingest_token, sys.argv[i + 1], dry,
                        _parse_not_games(os.getenv("NOT_GAME_APPS", "")))
    ha_url, ha_token = os.getenv("HA_URL"), os.getenv("HA_TOKEN")
    steam_key = os.getenv("STEAM_API_KEY")
    kairos_url, ingest_token = os.getenv("KAIROS_URL"), os.getenv("GAMETIME_INGEST_TOKEN")
    if not (ha_url and ha_token) and not (steam_key and steam_ids):
        sys.exit("Set HA_URL+HA_TOKEN (Xbox) and/or STEAM_API_KEY+STEAM_IDS (Steam).")
    only = set(x.strip() for x in os.getenv("ONLY", "").split(",") if x.strip()) or None
    game_apps = _parse_game_apps(os.getenv("GAME_APPS", ""))
    not_games = _parse_not_games(os.getenv("NOT_GAME_APPS", ""))
    share_hosts = set(x.strip() for x in os.getenv("GAMEPASS_HOSTS", "").split(",") if x.strip())
    try:
        asyncio.run(Client(ha_url, ha_token, store, tz, only, steam_key, steam_ids,
                           kairos_url, ingest_token, game_apps, not_games, share_hosts).run())
    except KeyboardInterrupt:
        print("\nstopped.")


if __name__ == "__main__":
    main()
