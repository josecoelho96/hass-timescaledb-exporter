-- 7-day chunks for ha_states instead of 1-day (see docs/RELEASE_PLAN.md, R2).
--
-- Applies to new chunks only. When upgrading from 0.1.x the table is still empty
-- here, so the backfill puts the whole history in 7-day chunks.

SELECT set_chunk_time_interval('ha_states', INTERVAL '7 days');
