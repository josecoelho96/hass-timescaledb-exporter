# Release plan: what's left before 0.2.0

WP1–WP9 of [IMPROVEMENT_PLAN.md](IMPROVEMENT_PLAN.md) are merged. This plan covers the open issues from its section 1.3 and the ideas from the comparison with [Scribe](https://github.com/jonathan-gtd/scribe), followed by the release itself (WP10).

Items marked *proposed* need a yes before work starts.

The conventions of section 0.3 of the improvement plan still apply: one item per PR, base `main`.

## Overview

| Item | What | Source | Size | Migration | Status |
|---|---|---|---|---|---|
| R1 | Apply flush interval and batch size when saved; default flush interval 5 s | Scribe, new issue D15 | Small | No | Built |
| R2 | 7-day chunks for `ha_states` | Scribe | Small | V012 | Agreed |
| R3 | Store the context's user and parent ids | Scribe | Small | V013 | Agreed |
| R4 | Make the copied legacy data follow the retention option; correct the start log | D9, D10 | Medium | No | Agreed in principle |
| R5 | Documentation and release | WP10 | Medium | No | Last |

R2 and R3 should be in before production is upgraded: the upgrade rewrites about 88M rows once, and context ids that weren't stored can't be recovered. R1 and R4 are independent of the others. R2 and R3 take their migration numbers in merge order.

## R1: flush interval

**Problem (D15, new).** The options form saves `flush_interval` and `batch_size`, but `_async_options_updated` doesn't pass them to the writer. They only take effect after the integration is reloaded or Home Assistant restarts.

**Changes**
- Apply both to the running writer when the options are saved.
- Change `DEFAULT_FLUSH_INTERVAL` from 1 to 5 seconds. The form already lets users choose 1 to 60 seconds.

**Why 5 and not more.** Going from 1 to 5 seconds removes up to 80% of the write transactions; going on to 10 removes only another 10 points, and doubles both the delay and what a crash can lose.

**Effects**
- Up to five times fewer transactions. A full batch still flushes at once.
- New rows show up to 5 seconds later.
- A crash or power cut loses up to 5 seconds of queued changes instead of 1. A normal stop or a database outage loses nothing: the queue is written or spooled.
- An entry whose options were saved before keeps its stored value, so production probably has to be changed by hand in the form.

**Tests:** changing either option affects the running writer without a reload.

## R2: chunk size

**Now:** `ha_states` uses 1-day chunks. `chunk_interval_hours` exists as a constant, but isn't in the form and nothing applies it.

**What the size affects**

| | Smaller (1 day) | Larger (7 days) |
|---|---|---|
| Long-range queries | Every chunk in the range is planned and opened | Fewer chunks, faster |
| One-day queries across all entities | Reads only that day | May read more of the week |
| Compression | Batches hold up to 1000 rows per entity *per chunk*; quiet entities never fill them | Fuller batches, slightly smaller |
| Uncompressed recent data | About 8 days | Up to about 14 days, unless "compress after" is lowered |
| Retention | Drops one day at a time | Drops a week at a time, so data can stay up to 7 days longer |
| Compressing a chunk | Short and frequent | About 7 times more work at once |

**Measured on the production copy** (2026-12-25): the latest 8 full weeks, 12.4M rows (about 220k a day), 1677 entities, in tables like the v2 `ha_states`. Query times are planning plus execution, the median of 7 runs with a warm cache.

| | 1 day | 7 days |
|---|---|---|
| Uncompressed size | 4538 MB | 4984 MB |
| Compressed size | 473 MB | 450 MB |
| Compressing everything | 91 s (1.6 s per chunk) | 106 s (13 s per chunk) |
| Median entity, 8 weeks | 10.9 ms | 3.0 ms |
| Entity at the 10% busiest mark, 8 weeks | 8.6 ms | 2.4 ms |
| Busiest entity, 8 weeks | 16.8 ms | 27.9 ms |
| One entity, one day | 0.5 ms | 0.6 ms |
| All entities, one day | 2.9 ms | 21.5 ms |
| All entities, one week, per hour | 65 ms | 44 ms |
| Latest row of an entity | 0.8 ms | 0.8 ms |
| 1000 late rows into a compressed chunk | 2.8 s | 2.6 s |

Two cases on synthetic data only:
- All entities over the last 24 hours, not yet compressed (the dashboard's "most active" query): 73 ms at 1 day, 47 ms at 7 days.
- One entity over 570 days, in a tiny table: 95 ms at 1 day, 8 ms at 7 days. The gap grows with the history, and production keeps 3650 days: about 3650 chunks against 520.

**Decision: 7 days.** The main use is reading a list of entities over weeks to a year, which larger chunks favour (and the longest periods read the aggregates, which have their own chunks). What 1-day chunks do better is small in absolute terms: about 20 ms on an old day across all entities, about 11 ms on the busiest entity, about 0.6 GB less recent data waiting to be compressed, and retention that is exact to the day instead of the week. Size hardly matters either way.

**Considered: 1-day chunks for recent data, merged into 7-day chunks when compressed** (`timescaledb.compress_chunk_time_interval`). It works on 2.32.3 (tried on a small synthetic table), but it's not worth it:
- Its main gain is about 0.6 GB less recent data waiting to be compressed. The one-day queries on older data, where 1-day chunks were faster, would run on 7-day chunks anyway.
- Merging happens only when chunks are compressed oldest first. The backfill works newest first, so all of its chunks stayed at 1 day in the test. It would need its own merge step.
- Merging doesn't refill the compressed batches: they stayed at 100 rows, against 700 with real 7-day chunks, and the table was 18 MB against 15 MB.

It can still be turned on later if recent data ever becomes a problem.

**Changes**
- V012: `set_chunk_time_interval('ha_states', INTERVAL '7 days')`. On an upgrade this runs right after V008, while the new table is empty. Existing chunks elsewhere keep their size.
- Remove the unused `chunk_interval_hours` constants and cast, and the README's "configurable chunk intervals". No option in the form. It would only affect new chunks, and anyone who needs it can run the same SQL.
- The backfill should need no change: it copies day by day, newest first, and only compresses a chunk once it's completely copied. Add a test with 7-day chunks.

`make prod-check` before merging.

## R3: context user and parent ids

**Why.** `context_id` alone doesn't say what caused a change. `context_user_id` is set when a person did it in the UI or app; `context_parent_id` links a change made by an automation to the change that triggered it.

`ha_events` already stores both, and joins to `ha_states` on `context_id`, but only for the event types the user exports. Storing them on the state works without exporting events such as `call_service`.

**Limits.** Changes a device reports by itself have neither, and Home Assistant only attributes an update to an action for a few seconds afterwards.

**Historic data.** The old rows only have `context_id`, and neither id can be worked out from it, so the backfill leaves both NULL. Home Assistant's recorder does store all three, but only for the days it keeps (10 by default). A one-off script could fill in that recent period by matching on `context_id`. It's optional, and belongs with the other recorder scripts, not in the integration.

**Changes**
- V013: two nullable TEXT columns on `ha_states`. Both are mostly NULL, so they should compress to almost nothing; check with `make prod-check`.
- `StateChange`, `state_change_from_state`, `WRITE_STATES_SQL` and the spool record. Spool files written by an older version have to load, with NULLs.
- README: an example query, "what did a person change today".

**Tests:** live write, spool round trip, an old spool record, a snapshot row.

## R4: legacy data follows the retention option (D9, D10)

**Goal.** `ha_states` always holds what the current raw retention asks for, for as long as the legacy data exists.

| Change to the retention | Today | After R4 |
|---|---|---|
| Lowered | The retention policy is replaced and drops the older chunks | Same |
| Raised while the copy runs | Followed: the limit is read again for every day copied | Same |
| Raised after the copy | Ignored: older rows stay only in `ha_states_legacy`, and `drop_legacy_data` then deletes them | The copy reopens and continues further back |
| Lowered, then raised again | Dropped rows don't come back | They're copied again from the legacy table |
| New entry on a 0.1.x database | Copies 365 days, because setup doesn't ask for the retention | Raising the option afterwards reopens the copy |

**Limit.** Once `drop_legacy_data` has run, or for rows written after the upgrade, whatever the retention policy dropped is gone. Raising the option then only affects the future.

**Production isn't affected** as long as its retention option (3650 days) is kept: the upgrade copies everything.

**Changes**
- When the options change, and at startup: if legacy data exists and has rows inside the retention that `ha_states` lacks, set the phase back to `copy` and continue from there.
- `copy_done_from` can't be trusted alone, since the retention policy may have dropped copied chunks since. Start from the later of `copy_done_from` and the start of the oldest `ha_states` chunk. Copying a day twice is safe, because existing rows are skipped.
- Reopen once per change, so a gap in the legacy data can't cause the same copy at every start.
- Afterwards refresh only the newly copied period, plus whatever an interrupted refresh still had to do.
- Remove the "legacy data ready to drop" repair issue while it runs. `drop_legacy_data` already refuses until the phase is `done`.
- Log the effective range and the retention limiting it, instead of the oldest legacy row (D10).

**Tests:** raise the retention during the refresh and after `done`; lower it, let the policy drop chunks, raise it again; raise it after `drop_legacy_data` (nothing happens); a gap in the legacy data doesn't reopen the copy at each start; the aggregates match the raw data over the whole range.

## R5: documentation and release

WP10 as written in the improvement plan, plus:
- The README still describes the 0.1.x `ha_states` (an `attributes` column, no `origin` or `is_state_change`).
- Tip: the exporter's own sensors can be left out with the pattern `sensor.timescaledb_exporter_*` (check the real entity ids first).
- Last full `make prod-check` with V001 to the latest migration.

## Not doing now

| Item | Decision |
|---|---|
| Recorder import | Dropped from the integration. One-off scripts cover it. They can use `origin = 'recorder_import'`, which the schema already allows. |
| Attribute cache | Only if measurements show that attribute inserts are a bottleneck. |
| Exporter's own sensors less often | Leave at 30 s. It would delay the status sensor, and with it any automation or alert built on it. Repair issues have their own 30-second check. The new filters can keep these sensors out of the database. |
| mypy in CI (D12) | Not now. It reports 10 errors in 7 files. Five come from newer Home Assistant versions using another schema library than the oldest version we support, so they could only be silenced. Look again when the minimum version is raised. |
| Compressing aggregates right after the backfill (D14) | *Proposed: accept.* It's a temporary peak that the compression policy clears, and disk space isn't a constraint. |
| One-off test failure (D13) | Keep watching. |
| Purge and read-only query actions (Scribe) | After 0.2.0, if there's a need. |

## Order

1. R1
2. R2
3. R3
4. R4
5. R5, then the production upgrade
