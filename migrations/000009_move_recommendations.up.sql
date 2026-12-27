-- Labour move recommendations (ADR 0049 decision 2). Counts only; no associate
-- is stored here.
ALTER TABLE shift_plan ADD COLUMN committed_at TIMESTAMPTZ;

CREATE TABLE path_projection (
    site_code                TEXT NOT NULL,
    path_id                  TEXT NOT NULL,
    state                    TEXT NOT NULL,
    working_heads            INTEGER,
    required_heads           INTEGER,
    backlog_units            INTEGER NOT NULL,
    earliest_at_risk_cutoff  TIMESTAMPTZ,
    evaluated_at             TIMESTAMPTZ NOT NULL,
    version                  BIGINT NOT NULL,
    PRIMARY KEY (site_code, path_id)
);

CREATE TABLE move_recommendation (
    id            TEXT PRIMARY KEY,
    site_code     TEXT NOT NULL,
    shift_id      TEXT NOT NULL,
    from_path_id  TEXT NOT NULL,
    to_path_id    TEXT NOT NULL,
    heads         INTEGER NOT NULL,
    cutoff_at     TIMESTAMPTZ NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL,
    expires_at    TIMESTAMPTZ NOT NULL,
    status        TEXT NOT NULL,
    decided_at    TIMESTAMPTZ
);

CREATE INDEX idx_move_recommendation_shift ON move_recommendation (site_code, shift_id, expires_at);
