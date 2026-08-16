CREATE TABLE history (
    workflow_id TEXT NOT NULL,
    event_id INTEGER NOT NULL,
    timestamp TEXT NOT NULL,
    type TEXT NOT NULL,
    data BLOB NOT NULL,
    -- the JSON of an event
    PRIMARY KEY (workflow_id, event_id)
);
