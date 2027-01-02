# Collector decisions

Hard-won choices behind `game_collector.py`, each with its rationale and the
alternative that was tried and rejected. Read this before changing the engine.
**The timing/coalescing logic has now been observed against real play (Sept 2026)
and held up — it is credited-session time, not presence.** It stays conservative:
change it only with evidence from a real observed session, never on theory (see
ROADMAP.md, which also lists what still can't be seen: PC play through the Xbox
app on a shared or unmanaged computer, and exact Minecraft Java sessions —
Minecraft Java is only app-open time via `ally`, below).

---

## Architecture

- **Monitoring only.** No tokens, allowances, or manual logging — the old Kairos
  allowance model was retired. Time is pulled automatically and shown for
  awareness, not enforced.
- **The collector is the stable contract.** All source integrations (HA/Xbox,
  Steam, Family Safety) live here; Kairos only receives resolved numbers and
  never holds game-service credentials.
- **HA is used only for what it earns** — the fragile Xbox / Family Safety auth.
  Steam has a clean official API, so the collector polls Steam **directly** rather
  than through an HA integration (fewer moving parts, no HA dependency).
- **Kairos owns durable history** (Postgres: GameDay / GameDayTitle / PlayerCard).
  The local SQLite file is a disposable buffer, pruned to `RETAIN_DAYS`.

## Count game-session time, not Xbox "online" presence

- **Decision.** The credited daily total is the **union of the kid's game
  intervals** — the same basis Steam-primary uses — for every kid. `online` is
  only a gate (a session can't open unless the account is online) and a diagnostic
  (`online_sessions` are recorded but never counted).
- **Why.** Xbox Network "online" is *account* presence: a PC Xbox app, Game Pass,
  or lingering presence with no game running all read as online. Counting it once
  gave a kid **274 min on a day he played nothing**. A kid who is merely online
  now logs 0, so a stale bogus total is replaced by 0 on the next push with no
  manual clearing.
- **Rejected: crediting online presence.** The original design; it manufactured
  false hours. Removed in favor of the game-interval union.

## The 8-minute same-game reconnect bridge — not a "forward grace"

- **Decision.** When the game signal drops, hold the session **pending**. If the
  **same game** is confirmed again within the reconnect window, rejoin the two
  pieces and count the gap between them. If it never returns, finalize at the drop
  and add nothing.
- **Why this shape.** The evidence is symmetric: the kid was confirmed in that
  game *before and after* the gap, so the gap was almost certainly play. A real
  ~47-minute session reconstructed to **46.2 min** purely by bridging two
  mid-session presence outages (6m27s and 5m16s — both just over the old 5-minute
  window) with the same game confirmed on both sides, adding nothing to the idle
  tail. Widening the *game* reconnect window to 8 minutes recovers exactly that,
  with no invented time.
- **Rejected: a forward grace.** An earlier attempt added a 5-minute "keep
  counting while still online" grace *after* the last game signal. That fixed the
  wrong end — it invented unverified time on the tail and compounded with the
  coalesce window to bridge ~10 min. **Removed.** The bridge only ever fills a gap
  that is bracketed by the same game on both sides.

## Per-purpose coalesce gaps

- **Decision.** The `Coalescer` takes a per-instance `gap`. The Xbox *game*
  reconnect window is 8 min (`XBOX_GAME_GAP`, env `XBOX_GAME_GAP_MIN`); the Xbox
  *online* diagnostic and the *Steam* coalescers keep the 5-min `COALESCE_GAP`.
- **Why.** Xbox console/PC presence blinks offline for minutes mid-game, so its
  game window needs to be wide. Steam reports the title directly, so a tighter
  window there avoids swallowing a genuine Steam break.

## Platform metadata is session-scoped

- **Decision.** The platform is captured on the coalescer **session** (`meta`)
  when it opens, travels with that session through bridges, and is never
  overwritten by a later game/device.
- **Why.** A per-friend "last platform" global got clobbered when a new game
  started before the old one flushed — moving it onto the session fixed the
  mislabeling.

## Sources & platform from the merge winners

- **Decision.** `sources` (the per-system icons) and each game's `platform` are
  taken from the **winners** of `resolve_precedence`, not from every row that
  shared a title.
- **Why.** When Steam wins an overlapping minute, the losing Xbox presence for the
  same instant shouldn't attach a phantom Xbox device to the title. A genuinely
  separate Xbox game still surfaces Xbox because it wins its own minutes.

## Presence without a title stays at zero — and the "ally" source

- **Evidence (Nov 2026).** On a day a kid played for hours on a handheld Windows
  PC, his Xbox `online` sensor flipped `on` 45 times while `now_playing` read
  `unknown` for all 24 hours — never a title. The collector credited 0, which is
  correct: crediting presence is what produced the 274-minute phantom day. The
  blank days were therefore **coverage, not arithmetic**.
- **Ruled out in the same investigation**, each against real data rather than
  theory: midnight-splitting (no session in 14 days crossed midnight);
  the hourly Xbox `unavailable` blips (176 in 7 days, longest 2.7 min, none over
  the 8-minute bridge — a token refresh the bridge already absorbs); and HA
  socket drops (brief, and `suspend()` handles them).
- **Rejected: Microsoft's Xbox daily total as a cross-check.** The Family Safety
  Screen Time sensor reports 0 for every console-only child; for the child with a
  managed PC it simply mirrors that device's screen time. There is no independent
  Xbox ground truth to diff against.
- **Decision: a third source, `ally`,** reads per-app daily counters from a Family
  Safety `applications` sensor over the existing HA socket (no new dependency, no
  new credentials). An app whose counter moved between samples was running; one
  whose counter stood still was not.
- **Denylist, not allowlist** (revised v5.1.0). `NOT_GAME_APPS` — a built-in
  default set, extendable by env — names what is never play; everything else is
  credited as a game. The first cut used an allowlist and was wrong: the set of
  GAMES changes (a newly installed title is silently missed, and a missing title
  is invisible), while the set of utilities is stable. Over-counting a new
  utility announces itself in the numbers and gets denied; under-counting a new
  game hides. Prefer the visible failure.
- **Every newly seen app is reported once** — to the log and to an `app_review`
  table surfaced by `--summary` — so a mislabel is reviewed rather than buried.
- **`GAME_APPS` is now display-naming only.** It no longer gates crediting; it
  maps a runtime process onto the game's own name and lets several processes
  resolve to ONE session.
- **Game-store launchers are denied by default** (Epic, EA, GOG, Battle.net,
  Ubisoft, Rockstar, Riot, itch, Steam, Xbox, CurseForge, Prism). Observed on the
  first day of the denylist: one store launcher accrued 124 min while nobody was
  playing through it, and its games report under their own names anyway. If a
  title from one of those stores is ever played, it appears in the review list as
  an unknown app and is credited automatically — the system self-corrects, so
  denying a launcher costs nothing.
- **Launchers are denied; runtimes are the signal.** Observed: a Minecraft
  launcher accrued 335 min in a day while its JVM — which only runs while the
  game runs — accrued 32. The launcher was left open. Where a game reports under
  its own name (Xbox app, Steam), the launcher is denied outright; where only a
  runtime marks real play, the runtime is credited and the launcher denied. A
  browser accruing 688 min in a day is the same failure in its purest form.
- **Credited, with its quality stated.** Ally minutes DO count toward the daily
  total — otherwise the blank days stay blank and nothing is fixed. But they are
  *app-open* time at ~5-minute resolution, a weaker signal than a confirmed Xbox
  or Steam session. It is bounded by the allowlist, so it is not the 274-minute
  failure mode; it is a deliberate accuracy trade, recorded here as one.
- **Lowest precedence** (`_PRIO`: steam 2, xbox 1, ally 0). The union total is
  unaffected by precedence, so a shared minute is still counted once; precedence
  only decides that a confirmed Steam/Xbox session owns a minute both claim.
- **A wider bridge: 12 min** (`ALLY_GAME_GAP`). Two consecutive frozen polls span
  ~10 minutes, which an 8-minute window would false-split. Deliberately looser
  than Xbox because the input is coarser.
- **Never invent across a silence.** A delta reported after more than
  `APP_MAX_GAP` (15 min) is dropped and logged, not credited: the device was off
  or nothing was listening, so the time cannot be placed. Same principle as the
  rejected forward grace.
- **Ceiling check: ally time can never exceed device screen time.** Per-app
  counters tick for any RUNNING process, so a background shell can out-accrue
  actual use — one claimed 418 min against 152 min of device screen time. A child
  cannot play longer than their device was on, so the collector compares the two
  each push and logs a warning naming the biggest ally title. It is **diagnostic
  only and alters nothing**: silently trimming the number would hide the cause,
  and the cause is always a background app that belongs in `NOT_GAME_APPS`.
- **Revised (5.8.0): the ceiling now cuts.** The "always a background app"
  premise failed on 25 Dec: Minecraft left open on the Ally from mid-afternoon
  to the next morning credited 17 h — a real game, nothing to deny. Device
  screen time is stored per day (`device_days`, the highest reading of the day)
  and `compute_daily` keeps each day's ally sessions in time order until that
  screen time is used up; the rest is cut. The tail of the day is where a game
  left open sits, so that's what goes. Xbox and Steam are confirmed sessions
  and are never cut. No figure for a day (console-only children, days before
  5.8.0) means no cut, while a figure of 0 (5.8.2) means the device wasn't used
  and all of that day's ally time goes; `--screen-time DAY FRIEND MINUTES` sets one from the
  Microsoft Family app so `--backfill` can correct a past day. The live warning
  stays for the case the cap can't cover.
- **Rejected: Microsoft's own screen-time report as a correctness check.** The
  weekly Xbox summary is console-on time (dashboard, store, apps), not play, and
  its own header disagreed with the sum of its daily bars by 38 min. It is an
  upper bound, not ground truth.
- **No PII in this repo.** The allowlist, friend names and entity ids all come
  from env and runtime discovery; nothing identifying is committed.

## Game Pass sharing: the signed-in passenger

- **Observed (Nov 2026).** One child signed in on a sibling's console so the
  sibling could play a Game Pass title. Xbox reported BOTH accounts as in that
  game, and the collector logged two sessions with identical titles and
  identical start/end times — crediting 46 minutes to a child who never played.
- **No clean discriminator exists.** Microsoft's presence payload carries
  `is_primary`, `title_id` and the device per entry, but HA's per-friend
  `now_playing` sensor exposes only title metadata plus `platform`
  (`Xbox Series X|S` / `Windows`). Nothing identifies WHICH console or who the
  active user on it is, and two consoles of the same generation are
  indistinguishable.
- **Decision: drop the passenger's copy of an identical session.** Two accounts
  on ONE console see the same presence transitions, so their sessions match to
  the second; two children on two consoles start and stop independently and do
  not. A duplicate is same source `xbox`, same title, and start AND end within
  `SHARED_TOL` (60s).
- **The passenger is named, not guessed.** `GAMEPASS_HOSTS` lists the accounts
  that sign in to share. With it unset nothing is dropped and the duplicate is
  only logged: picking a winner by heuristic would be inventing data, and a
  wrong guess silently deletes a real session.
- **Rejected: inferring the host from the Game Pass sensor.** It breaks the
  moment the Game Pass holder plays something themselves, and the failure is
  silent. Configuration is deterministic and the household knows the answer.
- **Rejected: deleting the duplicate at write time.** Sessions are stored raw and
  crediting is derived at read time, so the DB keeps the evidence and the rule
  can change without a backfill.
- **Matched pairwise (5.7.1).** Two sessions pair when the title matches and
  start and end are EACH within `SHARED_TOL` of the other's. The first version
  rounded both times into `SHARED_TOL` buckets, which split a pair that
  straddled a bucket edge (12:00:29 and 12:00:31 land in different minutes), so
  a passenger's copy could survive and be credited. 5.7.1 then kept the
  groups keyed by title alone, so a later session of the same game replaced an
  earlier pair and it went unchecked; 5.8.1 checks every group (25 Dec: two
  shared sessions, 77 min, were still credited to the host).
- **Inside, not identical (5.10.0).** On 1 Jan the host was signed in 30
  seconds after the player started and left with them, so the copy sat inside
  the player's session but its start didn't match: 80 minutes went to a child
  who didn't play. A host's session is now a copy when it lies inside another
  child's session of the same title (within `SHARED_TOL` at each end). The
  host's account is only signed in while the other child plays, so its
  presence can't start before theirs or outlast it.
- **Accepted limit.** If the host genuinely plays the same title on the other
  console, starting after and stopping before the other child, their session
  is dropped. It needs two consoles and the same game at the same time; the
  copy case is far commoner.

## A sign-out ends the game; presence keeps repeating it (5.10.0)

- **Observed (1 Jan 2027, from HA's own history).** A child played Fortnite
  1:10–3:12 PM and signed out. For the next five hours Xbox presence flipped
  every 30–90 seconds between "Fortnite" (online, in game) and "Last seen 3h
  ago: Home". Each flip back looked like a return, and the 8-minute bridge
  joined them into one session: 7.6 h credited. The same repeat kept a parent's
  PEAK open after he stopped at 7:50 PM, so the Game Pass host's copy (which
  did end at 7:50) no longer matched and was credited too.
- **The flip isn't the signal.** Accounts flip like this during real play too
  (the parent's real PEAK flipped between "PEAK" and "Last seen 12d ago" all
  evening), so flipping can't mean "stopped", and the share of time shown in
  game was no different between real play and the repeat.
- **The last-seen time is.** `sensor.*_last_online` moves only when the
  account really signs out (3:12 PM, then 8:35 PM after a later session; 7:50
  PM for the parent). It also flips between the new time and an older cached
  one, so only a time later than any seen counts, and a reading of "unknown"
  is never one (`parse_dt`, not `parse_ts`, which would read it as now).
- **Decision.** A new last-seen time ends that account's game right there,
  with no bridge; a piece opened after it (the repeat) is dropped. The title is
  then blocked: presence showing it again isn't play. The block lifts when a
  different game starts, when the title has been shown steadily for
  `SIGNOUT_STEADY` (10 min; counted from when it became steady, for an account
  whose last-seen time ticks during real play), or when it hasn't been shown
  for `SIGNOUT_QUIET` (20 min: the repeat has stopped). The longest stretch of
  the repeat on 1 Jan was under 5 minutes. Blocks and the latest last-seen
  time are kept in SQLite (`xbox_signout`), so a restart keeps them; a
  last-seen time first read at startup blocks the title showing only if it's
  under 12 h old.
- **Accepted limit.** Coming back to the SAME game while presence is still
  repeating it looks exactly like the repeat. On 1 Jan the child rejoined
  Fortnite with a brother from about 7:56 to 8:35 PM; those 40 minutes aren't
  seen (his later last-seen time proves he was on at 8:35, not since when).
  A parent can add the time in Kairos.
- **Tested on the real day.** `tests/xbox-2027-01-01.tsv` is that day's HA
  history with the names replaced; `--selftest` replays it when the file is
  there (the repo, not the image) and expects 122 minutes for the child and
  the host's PEAK dropped.

## A session counts only inside its day (5.8.0)

- **Observed.** Sessions were credited whole to the day they started, so one
  running past midnight put all its minutes on the first day: 25 Dec showed
  1,307 minutes (almost 22 h) for one child, 9 h of it from the next morning.
- **Decision.** `compute_daily` cuts every session to the local day it's
  totalling, and a session that started the day before counts on this day for
  the part after midnight. Shared-console copies are matched on the sessions as
  recorded, before the cut.

## Backfill: correcting history, not rewriting it

- **Why it exists.** Kairos owns durable history; the local SQLite file is a
  14-day buffer. A day recorded before a fix keeps its wrong total in Postgres
  forever — one child showed 1095 minutes (18.25 h) for a single day, credited
  almost entirely to a background shell app that is now denied.
- **Decision: replay, never rewrite.** `--backfill <day|range|N>` recomputes
  stored days under the CURRENT rules and re-pushes them. The sessions in SQLite
  are left exactly as recorded: every number is derived at read time, so a
  corrected rule is enough and there is nothing to migrate.
- **A denied app is filtered at READ time too.** The denylist stops an app being
  recorded, but rows written before it was denied are already in the DB, so
  `compute_daily` drops ally rows whose title is denied. Without this, backfill
  could not correct the days that created the need for it. Only `ally` rows are
  filtered — a console title is never removed by an app denylist.
- **Status is never backdated.** Balance, gamerscore and Game Pass are live
  values with no historical record, so a replayed day carries totals and games
  only. Writing today's balance onto an old day would be inventing data.
- **`--dry-run` prints what each day would become and pushes nothing.** The push
  is the same idempotent upsert-replace as the live loop, so a replayed day
  overwrites that day's breakdown wholesale.
- **Limited to the retention window.** Days older than `RETAIN_DAYS` have no
  stored sessions left; backfill reports them as skipped rather than pushing a
  zero, which would erase real history with a number it cannot justify.
- **`--replay-ha DAY` rebuilds a day's Xbox sessions (5.10.0).** The one
  exception to "never rewrite": the stored rows came from the engine, and HA's
  recorder keeps the raw evidence they came from (every state change, about
  10 days). Running that history through today's engine replaces the day's
  Xbox rows in SQLite, then backfills the day. Steam and ally rows are left as
  they are. On today, sessions still going are left to the live collector, so
  nothing is written twice.

## PC/Windows presence is unreliable (irreducible)

- **Observation.** On Windows the `now_playing` title frequently drops to `None`
  or reports a non-game title even during real play (party chat can steal the
  "now playing" slot on the same PC). HA diagnostics confirmed PC entries
  reporting non-game titles.
- **Consequence.** There is no signal that separates "playing but the title
  dropped" from "idle with the app open" on the same PC. The bridge recovers
  *same-game* gaps; the residual is an HA-integration limit, not a collector bug.

## HA collapses multi-device presence — the "phantom" device

- **Observation.** When a kid's account is live on two devices (e.g. a console
  they're playing on plus a PC with the Xbox app idling in party chat), HA
  collapses them into one per-friend signal + a platform attribute that
  flip-flops. That phantom idle device is why a console-only kid once showed
  `platform=Windows` lines.
- **Handled by** the bridge + session-scoped platform + source/platform-from-
  winners.
- **Rejected (deferred): a full cross-device phantom guard** (compare incoming
  platform vs the active game's and reject mismatches). Considered and
  deliberately **not built** — it's rare and doesn't affect credited minutes. See
  ROADMAP.md for the evidence-gated version.

## Reliability

- **`suspend()` on HA reconnect, not `flush_all()`.** A transient socket drop
  suspends open sessions into pending (bridgeable); `flush_all()` is only for a
  deliberate exit. See README "Reliability behaviors."
- **Graceful shutdown flushes to SQLite first, then one best-effort push.** A
  deliberate restart is not a presence blip, so shutdown finalizes sessions at the
  stop time and does *not* enter the reconnect bridge. SQLite is the safety net; a
  failed push never blocks shutdown. Does not cover `kill -9` / power loss —
  periodic checkpointing was considered and deliberately not added.
- **Bounded timeouts** (push 5s, Steam 8s, shutdown push 5s / 7s outer guard). No
  20s HTTP timeout is exercised anywhere in the running system.
- **Reconcile against HA every 5 minutes (5.5.0).** Added on the theory that a
  `state_changed` event had been missed. HA's history later showed that wasn't
  what happened (see the next bullet), but the guard is cheap and stays: the
  collector reads `/api/states` every `RECONCILE_INTERVAL` and, for an account it
  holds online whose sensor isn't `on` (or whose now_playing is unset), applies the
  change **at HA's `last_changed`**, so a late catch adds no time. It only ever closes, never
  opens: a missed "on" is left to the next real event, since inventing a start
  time would be guessing. Rejected: reconnecting the socket on a timer (drops and
  bridges sessions for nothing) and ending sessions at the moment of discovery
  (would keep the phantom hours).
- **Watch for a frozen Xbox integration (5.6.0).** On 20 Dec 2026 HA's Xbox
  integration stopped refreshing at 13:06 local and stayed frozen until 21:54,
  when its sign-in expired and every entity went `unavailable`. While frozen,
  every sensor kept its last value: one child "stayed" in Fortnite all afternoon
  (9 h 24 m credited) and two children's later play was never seen at all. HA
  itself had no events to send, so nothing in the collector's event handling
  could have caught it.
  - **Signal: the status sensor's wording.** "Last seen 12m ago: Home" rewords
    every minute, "Last seen 6h ago" every hour, "Last seen 3d ago" every day,
    while the integration is alive (confirmed against that day's history: steady
    ticks on every offline account until 13:06:41, then nothing). One overdue
    wording means the whole integration has stopped, because it refreshes all
    accounts together. "Online", "Home", "Offline" and game titles set no
    deadline. Worst case detection is about an hour, when every account was last
    seen hours ago; usually it's minutes.
  - **Rejected: `last_reported`.** Checked live after a reload: it does not move
    while a value is unchanged, so a healthy integration and a frozen one look
    the same.
  - **On freeze:** open Xbox sessions end at the last sign of life (the latest
    status change across all accounts), via `suspend()`, so a prompt recovery on
    the same game still bridges. Then the collector asks HA to reload the
    integration (`homeassistant.reload_config_entry`, needs an admin token, which
    the collector's token already is because it reads the entity registry),
    retried every 30 minutes while still frozen. A reload sends every sensor
    through `unavailable` and back, so play that is really still going reopens
    from fresh data. Time while frozen is lost, never invented.
  - **Not fixable here: an expired Xbox sign-in.** That needs a person to
    re-link the account in HA. The integration goes `unavailable`, which already
    closes sessions; the collector can't re-authenticate it.
- **Report health to Kairos (5.7.0).** The watchdog can reload a frozen
  integration but can't sign it back in, and on 20 Dec nobody knew for a day.
  Each push now carries the state of HA, the Xbox integration and Steam with
  the time each problem began; Kairos (0.880.0) decides when to notify. The
  collector itself going quiet is caught by Kairos from the missing pushes.
- **Reviewed after 20 Dec: keep Home Assistant as the Xbox source.** Checked
  the alternatives:
  - *Talking to Xbox Live directly* (the same `xbox-webapi` library HA uses,
    with the collector's own Microsoft sign-in) gets exactly the same presence
    data, adds a second sign-in to keep alive with the same expiry risk, and
    loses HA's UI for re-linking. It would remove HA as a middle step, which is
    where the freeze happened, but the watchdog now catches that and Kairos now
    says so.
  - *Family Safety* reports no console time for this household (above), so it
    can't stand in.
  - *Xbox lifetime "time played" per game* could backfill gaps by daily
    difference, but needs that separate Microsoft sign-in too. Worth it only if
    freezes keep happening.
  The loss from a freeze is now bounded: time while frozen is lost, never
  invented, and the owner is told within minutes (or within the hour when every
  account was last seen hours earlier).

## Steam & the merge

- A Steam-configured kid is **Steam-primary**: their total is the union of Steam
  gameplay and any Xbox gameplay that does *not* overlap Steam (Steam wins
  overlapping minutes). This stops double-counting the Xbox-app-on-PC "online"
  that shows while they're in a Steam game.
- For Steam, "online" is derived from being in a game (`gameextrainfo`), so the
  Steam session brackets Steam gameplay — no always-on Steam-client noise.

## Push to Kairos

- Pushes today's resolved totals + per-game breakdown + status + platforms every
  5 min. **Idempotent** — Kairos upserts the day and replaces the whole game
  breakdown, so re-sending "today so far" never accumulates and a corrected push
  clears stale games.
- In-progress (open + pending) sessions are included so a still-playing kid shows
  current time; they're never written to SQLite, so no double-count.
- `KAIROS_URL` must be the **internal** address — a LAN-to-LAN collector shouldn't
  hairpin out through Cloudflare. Auth is the `X-Ingest-Token` header (not
  Authelia), so going direct is fine.

- **Sessions travel with the totals (5.9.0).** Each day also carries its
  sessions with start and end, taken from the precedence merge's winning
  stretches (`resolve_precedence(…, segments)`), so they add up to the total
  exactly: no Game Pass copy, nothing outside the day, Ally cut at screen time
  (`capped`), the in-progress one marked `live`. Stretches of one game and
  source a minute or less apart join. Sending raw stored sessions instead was
  rejected: they overlap, include the passenger copies and the idle Ally tail,
  and would contradict the totals beside them.
- **A cut Ally session's times aren't invented (5.9.1).** The cap keeps a
  session's first minutes, so a game left open overnight read as played from
  midnight to 2:53 am. The minutes are right; which minutes were play isn't
  known. A cut session now also sends `openEnd`, when the game was closed, and
  Kairos shows the open window with the counted time rather than a start and
  end that look exact.

## Storage

- **`DB_PATH` defaults next to the script**, not `./`. The stock `python` image
  runs with the working dir at `/`, so `./game_playtime.db` landed at the
  container root (ephemeral, wiped on recreate). Under Docker, point `DB_PATH` at
  the mounted `/data` volume.
- **Retention prune** on startup and once a day: delete rows older than
  `RETAIN_DAYS` and `VACUUM`. Keeps the file flat forever.

## Debugging discipline that worked

Pull the actual SQLite rows and `docker logs -t` (timestamped), reconstruct
against observed reality, and prefer evidence over theory. The diagnosis shifted
several times (coalesce gap → PC title drop → phantom device) as new data
arrived — let the data lead. A peer AI reviewer caught several real bugs across
iterations (a duplicate `_recompute`, an unbounded shutdown POST, a source-by-title
mislabel, a platform-metadata bug); the right response each time was to verify the
claim against the code and own it, not defend the prior version.
