-- Local copy of workforce-scheduling's QualificationGranted and
-- QualificationRevoked (ADR 0047): one row per (associate_id, name), the
-- window the qualification is valid in and the version of the producer's work
-- profile that produced it.
--
-- associate_id and name are COLLATE "C": the gate compares a qualification name
-- with the certification string byte for byte, and Go, the in-memory twin and
-- this table must order and compare keys the same way on every Postgres image.
-- Names are never folded: "pick", "Pick" and "PICK" are three rows.
-- Both keys are 1-64 bytes, the producer's own bound (its octet_length CHECK):
-- the consumer refuses anything else before it gets here, this is the last line.
--
-- version is the producer's: a row is replaced only by a strictly greater one
-- (the upsert's WHERE guard), so redelivered or reordered older messages never
-- roll the copy back. A revocation that arrives before its grant is stored as a
-- tombstone (revoked, no window) at its version, so an older grant that arrives
-- late is refused.
CREATE TABLE associate_qualifications (
    associate_id TEXT COLLATE "C" NOT NULL CHECK (octet_length(associate_id) BETWEEN 1 AND 64),
    name         TEXT COLLATE "C" NOT NULL CHECK (octet_length(name) BETWEEN 1 AND 64),
    valid_from   DATE,
    valid_until  DATE,
    version      INTEGER NOT NULL CHECK (version >= 1),
    revoked      BOOLEAN NOT NULL,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (associate_id, name),
    -- A grant has its first day and an end that is not before it; a tombstone
    -- carries no window.
    CONSTRAINT associate_qualifications_window CHECK (
        (revoked AND valid_from IS NULL AND valid_until IS NULL)
        OR (NOT revoked AND valid_from IS NOT NULL AND (valid_until IS NULL OR valid_until >= valid_from))
    )
);

-- The qualification consumer's claim on the CloudEvents id: inserted in the
-- SAME transaction as the upsert, so a rolled-back apply also releases the
-- claim and the redelivered message is applied again. Same shape as the
-- labour-plan consumer's labour_plan_consumed_events.
CREATE TABLE qualification_consumed_events (
    event_id     TEXT PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
