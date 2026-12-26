-- Head counts per process path (ADR 0049): the last published sample of each
-- (site, path) and its version. Counts only; no associate is stored here.
CREATE TABLE path_headcount_version (
    site_code       TEXT NOT NULL,
    path_id         TEXT NOT NULL,
    version         BIGINT NOT NULL,
    working_heads   INTEGER NOT NULL,
    on_break_heads  INTEGER NOT NULL,
    PRIMARY KEY (site_code, path_id)
);
