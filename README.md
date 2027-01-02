# Kairos game-time collector

A standalone service that watches each kid's game activity and feeds **resolved
per-person daily totals** into Kairos, which owns the long-term history. Kairos
never holds any game-service credentials — the collector is the only thing that
talks to Home Assistant / Steam.

```
Xbox (Home Assistant integration) ─┐
Family Safety balance (HA)         ├─► collector (normalize → resolve) ─► Kairos POST /api/v1/game-time/ingest
Steam Web API (direct poll)       ─┘         │
                                             └─ local SQLite buffer (/data/game_playtime.db)
```

It's one file — `game_collector.py` — with no third-party runtime deps beyond
`websockets`. See `DECISIONS.md` for the reasoning (and the rejected
alternatives) behind everything below.

---

## What it does

- **Xbox** via a Home Assistant WebSocket subscription. It self-discovers each
  friend's per-friend sensors from the HA Xbox integration: `online` (binary),
  `in_game` (binary), `now_playing` (sensor, with a `platform` attribute like
  `Xbox One` / `Windows`), `last_online`, `gamer_score`, `has_game_pass`, plus a
  gamerpic. Also reads the Microsoft Family Safety `*_balance` sensors.
- **Steam** via the official Web API (`GetPlayerSummaries`, polled every 60s) for
  Steam-primary kids. No HA dependency for Steam — it has a clean API.
- **Ally** (PC app usage) via a Microsoft Family Safety `applications` sensor in
  Home Assistant, over the same socket. Only apps named in `GAME_APPS` are ever
  credited; this is app-open time at about 5-minute resolution, so it has the
  lowest precedence. Empty `GAME_APPS` turns it off. See DECISIONS.
- Resolves each kid's **actual game-session time** for today and every ~5 min
  pushes the resolved totals + per-game breakdown + status + platform icons to
  Kairos (idempotent). Buffers everything in SQLite, pruned to `RETAIN_DAYS`.

**Partly tracked or not tracked (see ROADMAP.md):**

- **Minecraft Java Edition** never appears in Xbox presence. On a PC managed by
  Family Safety it is credited through `ally` when `GAME_APPS` lists the
  launcher and its runtime. That is app-open time, not a confirmed session.
  Exact play times would need a hosted server's log or RCON; no server is
  planned, so this is final (see ROADMAP).
- **Play on a shared or unmanaged PC** (the Xbox app on a family computer) is
  not tracked. Xbox reports presence with no title, Family Safety has no device
  for that child, and Home Assistant doesn't surface it reliably.

---

## The detection model (the important part)

**Online presence is not gameplay.** Xbox Network "online" is *account*
presence: a kid can be "online" from an idle PC Xbox app, Game Pass, or lingering
presence with no game running. So a kid who is merely online logs **zero**.
`online_sessions` are still recorded, but only as diagnostics — they never count.

**The credited daily total is the union of the kid's game-session intervals.** A
game session records only while `online == True` **and** `now_playing` has a title
**and** `in_game` is not explicitly off. `online` gates; `now_playing`/`in_game`
decide *which* game. A stale `now_playing` can therefore never manufacture time,
because a session can't open unless the online sensor says on.

**The reconnect bridge (coalescing).** Game presence blinks constantly — the
title drops to `None`, `in_game` flips off, the account briefly goes offline. A
stopped game is held **pending** rather than closed. If the **same game** returns
within the reconnect window, the two pieces are rejoined and the gap between them
is counted as play (evidence-based: the kid was in that game before *and* after).
If it never returns, the session finalizes at the drop with **nothing added** —
no time is invented past the last real game signal.

**Per-purpose coalesce gaps.** Each coalescer takes its own `gap`:

| Coalescer | Gap | Constant / env |
|-----------|-----|----------------|
| Xbox **game** reconnect | **8 min** | `XBOX_GAME_GAP` ← env `XBOX_GAME_GAP_MIN` (default 8) |
| Ally **game** reconnect | **12 min** | `ALLY_GAME_GAP` ← env `ALLY_GAME_GAP_MIN` (default 12) — wider because two frozen polls span ~10 min |
| Xbox **online** diagnostic | 5 min | `COALESCE_GAP` |
| Steam game / online | 5 min | `COALESCE_GAP` |

The Xbox *game* window is wider because a console/PC's presence can blink offline
for several minutes mid-game; Steam reports the title directly and keeps the
tighter 5-min default so a real Steam break isn't swallowed.

**A sign-out ends the game (5.10.0).** After an account signs out, Xbox
presence keeps repeating its last game for hours, flipping between the game and
"Last seen …" every poll. The last-seen sensor moves only on a real sign-out, so
a new last-seen time ends the game there and blocks that title until a different
game starts, the title shows steadily for 10 minutes, or it stops showing for
20. Returning to the same game while it repeats isn't seen.

**Steam-primary precedence.** A kid with a Steam id configured is Steam-primary.
Their daily total is a **union with precedence**: Steam (weight 2) wins any
minute where Steam and Xbox overlap; genuinely separate Xbox / Game Pass play
still counts. `resolve_precedence(intervals)` returns
`(total, per_game, per_source, per_game_plat)`.

**Sources and platform come from the winners.** The per-system icons (`sources`)
and each game's displayed `platform` are derived from the **winners** of the
precedence merge — not from every row that shared a title. So a Steam-won title
shows Steam only, with no phantom Xbox device attached; a genuinely separate Xbox
game shows Xbox.

**Platform metadata is session-scoped.** Each coalescer session carries a `meta`
slot — the platform captured when that session opened. It travels with that
session through reconnect bridges and is never overwritten by a later game or
device. There is no per-friend "last platform" global.

> **Known limit:** on Windows the `now_playing` title frequently drops to `None`
> or reports `is_game=false` even during real play (party chat can steal the
> "now playing" slot on the same PC), and HA collapses a kid's multi-device
> presence into one per-friend signal + a platform attribute. The bridge recovers
> same-game gaps, but there is no signal that cleanly separates "playing, title
> dropped" from "idle with the app open" on the same PC. This is an
> HA-integration limit, not a collector bug — see `DECISIONS.md`.

---

## Reliability behaviors

- **HA reconnect uses `suspend()`, not `flush_all()`.** A dropped WebSocket is
  transient: `suspend()` stops open sessions into *pending* without flushing, so a
  reconnect that re-lands the same game within the window bridges across the
  outage. A longer outage lets the pending expire at the disconnect with no
  invented time. (`flush_all()` is reserved for a deliberate exit.)
- **Reconcile with HA every 5 minutes.** HA's current states are read over REST
  (`/api/states`). An Xbox account the collector still holds online whose online
  sensor isn't `on`, or whose now_playing is unset, is closed at HA's
  `last_changed` time, so a missed event can't leave a session running. Logged as
  `[reconcile] …`. The next push replaces the day's total, which fixes Kairos.
- **Frozen-integration watchdog.** HA's Xbox integration can stop refreshing
  while keeping its last values. Each account's status wording ("Last seen 12m
  ago") must change on schedule while it's alive; when one is overdue, open Xbox
  sessions end at the integration's last sign of life and the collector asks HA
  to reload it (retried every 30 min). Logged as `[!] Xbox integration in HA has
  frozen …` and `[+] Xbox integration is updating again …`. An expired Xbox
  sign-in still has to be re-linked in HA by hand.
- **Graceful shutdown.** On `SIGTERM` (Docker stop/restart/update) or `SIGINT`:
  flush every open/pending session **to SQLite first** — finalized at the
  shutdown time, *not* via the reconnect bridge — then make **one best-effort
  push** to Kairos, then exit. A failed or slow push never blocks shutdown or
  alters the persisted rows; the restarted collector sends them next cycle. This
  closes the "a kid's number drops on restart" failure mode for normal Docker
  stops. It does **not** protect against `kill -9` / power loss / kernel panic
  (that would need periodic checkpointing — deliberately not added).
- **Bounded HTTP timeouts** so a hung request can't drag out shutdown: normal
  Kairos push **5s**, Steam poll **8s**, shutdown push **5s** (with a 7s outer
  `wait_for` guard). `asyncio.run()` blocks on the worker thread at exit, so the
  per-request timeout — not the outer `wait_for` — is what actually bounds it.
- **DB access is single-threaded.** The SQLite connection lives on the event-loop
  thread; the payload is built there and only the blocking HTTP POST goes to a
  worker thread. (Reading SQLite from a worker thread raises "SQLite objects
  created in a thread can only be used in that same thread.")

---

## Storage & config

SQLite at `DB_PATH` (default `game_playtime.db` next to the script; set
`/data/game_playtime.db` on the mounted volume under Docker). Two tables:

- `online_sessions(id, friend, source, start_utc, end_utc, minutes)` — diagnostic only.
- `game_sessions(id, friend, source, game, start_utc, end_utc, minutes, platform)` — the credited sessions.

Both are pruned on startup and once a day: rows older than `RETAIN_DAYS` (default
14) are deleted and the file is `VACUUM`ed, so it stays flat (~hundreds of KB)
forever. The local DB is only a buffer — Kairos keeps the durable history.

### Environment variables

| Var | Required | Default | Notes |
|-----|----------|---------|-------|
| `HA_URL` | for Xbox | — | Home Assistant LAN address (not the public domain) |
| `HA_TOKEN` | for Xbox | — | HA long-lived access token |
| `STEAM_API_KEY` | for Steam | — | free key from steamcommunity.com/dev/apikey |
| `STEAM_IDS` | for Steam | — | `Name=SteamID64`, comma-separated |
| `KAIROS_URL` | to push | — | Kairos **internal** address, not the public domain |
| `GAMETIME_INGEST_TOKEN` | to push | — | shared secret, identical to Kairos's value |
| `DB_PATH` | no | `<script dir>/game_playtime.db` | set `/data/game_playtime.db` under Docker |
| `TZ_NAME` | no | `America/Chicago` | local day boundary for rollups |
| `RETAIN_DAYS` | no | `14` | prune sessions older than this |
| `ONLY` | no | — | comma list of friend names to restrict to |
| `XBOX_GAME_GAP_MIN` | no | `8` | Xbox same-game reconnect window, minutes |
| `NOT_GAME_APPS` | no | built-in set | extends the built-in non-game denylist for the "ally" PC source (browsers, launchers, OS/vendor utilities). Everything not denied is credited as a game. |
| `GAME_APPS` | no | — | display-name map for the ally source, `App=Display`. Shows a runtime process under the game's name and merges several processes into one session. Does not gate crediting. |
| `GAMEPASS_HOSTS` | no | — | accounts that sign in on another child's console to share Game Pass. A host's Xbox session inside another child's session of the same title is credited to the other child only. Unset = nothing dropped, duplicates only logged. |
| `SHARED_TOL_SEC` | no | `60` | how close two sessions must be to count as one console session |
| `ALLY_MIN_NEW_APP_MIN` | no | `5` | minutes a newly seen app must reach before it is reported for review |

### Correcting history

`--backfill <spec> [--dry-run]` recomputes stored days under the current rules
and re-pushes them, so a day recorded before a fix stops being wrong in Kairos.
`<spec>` is `YYYY-MM-DD`, a range `YYYY-MM-DD:YYYY-MM-DD`, or `N` for the last N
days ending yesterday. It only reaches as far back as SQLite still holds
(`RETAIN_DAYS`); older days are reported as skipped. Totals and games are sent;
live status (balance, gamerscore, Game Pass) is not backdated.

```
docker exec game-collector python3 game_collector.py --backfill 2026-11-12:2026-11-14 --dry-run
```

Since 5.8.0 a session counts only inside the day (one running past midnight is
split across the two days), and a child's **ally** time each day is capped at
their device screen time, which the collector now stores per day. For a day
before that was stored, set it from the Microsoft Family app, then backfill:

```
docker exec game-collector python3 game_collector.py --screen-time 2026-12-25 <name> 300
docker exec game-collector python3 game_collector.py --backfill 2026-12-25
```

`--replay-ha DAY [--dry-run]` (5.10.0) rebuilds a day's **Xbox** sessions from
Home Assistant's own history (its recorder keeps about 10 days), replaces them in
SQLite and backfills the day. Use it when a day was recorded under older rules or
while the collector was down:

```
docker exec game-collector python3 game_collector.py --replay-ha 2027-01-01 --dry-run
docker exec game-collector python3 game_collector.py --replay-ha 2027-01-01
```

The collector also compares each child's credited **ally** time against their own
Family Safety screen-time figure on every push. Ally time exceeding device time
means a background app is being counted as a game; a warning naming the biggest
offender is logged once a day. Nothing is altered — add the app to
`NOT_GAME_APPS`.
| `ALLY_GAME_GAP_MIN` | no | `12` | ally same-game reconnect window, minutes |
| `APP_MAX_GAP_MIN` | no | `15` | drop an app delta reported after a longer silence |

Fixed timing constants (not env): online/Steam coalesce gap 5 min, flush loop
20s, Steam poll 60s, push interval 300s.

---

## How it pushes to Kairos

`POST {KAIROS_URL}/api/v1/game-time/ingest`, auth header `X-Ingest-Token:
<GAMETIME_INGEST_TOKEN>` (Kairos also accepts `Authorization: Bearer`). Body:

```json
{
  "days": [
    {
      "friend": "P1",
      "date": "2026-09-19",
      "minutes": 143,
      "games": [ { "game": "Grounded", "minutes": 143, "platform": "Windows" } ],
      "platforms": ["steam"],
      "sessions": [ { "game": "Grounded", "source": "steam", "platform": "Windows",
                      "start": "2026-09-19T19:02:00Z", "end": "2026-09-19T21:25:00Z",
                      "minutes": 143 } ],
      "status": { "gamerscore": 1240, "gamerpic": "https://…",
                  "hasGamePass": true, "msBalance": "$12.50" }
    }
  ]
}
```

`sessions` (5.9.0) are the day's credited stretches, after Game Pass copies
are dropped, sessions are cut to the day and Ally time to screen time; the
same timeline the total comes from, one entry per run of one game. `capped`
marks an Ally session cut at screen time, with `openEnd` (5.9.1) when the game
was really closed: which of its open minutes were play isn't known, so Kairos
shows the window it was open and `minutes` as the time counted. `live` marks
one still going. Kairos shows
them as start and end times; `--backfill` re-sends them for earlier days.

Response: `{ "matched": [...names], "unmatched": [...] }`. The push is
**idempotent** — Kairos upserts the day and replaces the whole game breakdown, so
re-sending "today so far" never accumulates, and a corrected push clears stale
games. In-progress (open + pending) sessions are included so a kid who is still
playing shows current time rather than 0; those rows are never written to SQLite,
so there's no double-count. Kairos resolves each person by gamertag → steamId →
name; a friend with no matching Kairos person comes back as `unmatched`.

**Health (5.7.0).** Every push also carries a top-level `collector` object, so
Kairos (0.880.0+) can notify the owner when something upstream needs fixing:

```json
"collector": {
  "version": "5.7.0", "startedAt": "2026-12-21T17:00:00+00:00",
  "ha":    { "state": "ok" },
  "xbox":  { "state": "frozen", "since": "2026-12-20T19:06:41+00:00" },
  "steam": { "state": "failing", "since": "…", "error": "timed out" }
}
```

`ha` is `down` while the websocket can't connect; `xbox` is `frozen` (the
watchdog's finding) or `down` (every account `unavailable`: usually an expired
sign-in in HA); `steam` is `failing` while polls error. `off` means not set up.
The collector only reports; Kairos decides how long a problem lasts before
anyone is told. If pushes stop, Kairos notices the silence.

---

## Usage

```
python game_collector.py            # run live
python game_collector.py --summary  # today's per-kid totals from the local DB
python game_collector.py --selftest # engine + resolver + regression tests (must pass)
python game_collector.py --replay-ha DAY [--dry-run]  # rebuild a day's Xbox sessions from HA's history
```

`--selftest` covers a real ~47-minute session regression, reconnect-bridge edge
cases, HA-disconnect handling, and source/platform precedence. Keep it green.

## Deploy (Unraid, via image + auto-update)

Push to `main` → GitHub Actions builds and pushes
`ghcr.io/thorin29/kairos-game-collector:latest`. Point the Unraid container at
that image and enable auto-update.

- Repository: `ghcr.io/thorin29/kairos-game-collector:latest`
- Volume: host `/mnt/user/appdata/game-collector` → container **`/data`**, with
  `DB_PATH=/data/game_playtime.db`
- Env vars: see the table above.
