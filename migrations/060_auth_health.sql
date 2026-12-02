CREATE TABLE IF NOT EXISTS auth_health (
    instance_key TEXT NOT NULL,
    integration TEXT NOT NULL,
    state TEXT NOT NULL,
    broken_since TEXT,
    last_error TEXT NOT NULL DEFAULT '',
    last_ok_at TEXT,
    last_checked_at TEXT NOT NULL,
    work_item_id INTEGER,
    PRIMARY KEY (instance_key, integration)
);
