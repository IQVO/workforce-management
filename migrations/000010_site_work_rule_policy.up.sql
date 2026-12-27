-- Local copy of workforce-scheduling's WorkRulePolicyChanged (ADR 0051): one
-- row per site holding the longest shift in minutes and the version of the
-- producer's policy that carried it. Only the value this context reads is kept;
-- the other four values of the event are not used and not stored.
--
-- site is COLLATE "C": a site is compared byte for byte, and Go, the in-memory
-- twin and this table must key it the same way on every Postgres image. It is
-- 1-64 bytes, the producer's own bound; max_shift_minutes is 60..960, the
-- producer's documented range (a value outside it is refused before it gets
-- here, this is the last line).
--
-- version is the producer's: a row is replaced only by a strictly greater one
-- (the upsert's WHERE guard), so redelivered or reordered older messages never
-- roll the copy back.
CREATE TABLE site_work_rule_policy (
    site              TEXT COLLATE "C" PRIMARY KEY CHECK (octet_length(site) BETWEEN 1 AND 64),
    max_shift_minutes INTEGER NOT NULL CHECK (max_shift_minutes BETWEEN 60 AND 960),
    version           INTEGER NOT NULL CHECK (version >= 1),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- The work-rule consumer's claim on the CloudEvents id: inserted in the SAME
-- transaction as the upsert, so a rolled-back apply also releases the claim and
-- the redelivered message is applied again. Same shape as
-- qualification_consumed_events.
CREATE TABLE work_rule_consumed_events (
    event_id     TEXT PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
