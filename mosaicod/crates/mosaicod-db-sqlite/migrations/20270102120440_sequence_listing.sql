-- Add sequences with indexes for listing by name and by creation time.
CREATE TABLE sequence_t (
    sequence_id INTEGER PRIMARY KEY AUTOINCREMENT
        CHECK (sequence_id BETWEEN 1 AND 2147483647),
    locator_name TEXT COLLATE BINARY NOT NULL UNIQUE CHECK (locator_name <> ''),
    creation_unix_tstamp INTEGER NOT NULL
) STRICT;

CREATE INDEX sequence_creation_idx
    ON sequence_t (creation_unix_tstamp, sequence_id);
