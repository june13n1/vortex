CREATE TABLE IF NOT EXISTS packages (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    destination_dir TEXT NOT NULL,
    auto_extract INTEGER NOT NULL DEFAULT 0,
    extract_password TEXT,
    comment TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS tasks (
    id TEXT PRIMARY KEY,
    package_id TEXT REFERENCES packages(id) ON DELETE SET NULL,
    source_url TEXT NOT NULL,
    resolved_url TEXT,
    file_name TEXT NOT NULL,
    destination_dir TEXT NOT NULL,
    total_bytes INTEGER,
    downloaded_bytes INTEGER NOT NULL DEFAULT 0,
    state_kind TEXT NOT NULL,
    state_detail TEXT,
    headers_json TEXT NOT NULL DEFAULT '{}',
    checksum TEXT,
    priority INTEGER NOT NULL DEFAULT 0,
    max_retries INTEGER NOT NULL DEFAULT 3,
    retry_count INTEGER NOT NULL DEFAULT 0,
    plugin_id TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS chunks (
    task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    chunk_index INTEGER NOT NULL,
    start_byte INTEGER NOT NULL,
    end_byte INTEGER NOT NULL,
    downloaded_bytes INTEGER NOT NULL DEFAULT 0,
    completed INTEGER NOT NULL DEFAULT 0,
    etag TEXT,
    PRIMARY KEY (task_id, chunk_index)
);

CREATE TABLE IF NOT EXISTS settings (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_tasks_package_id ON tasks (package_id);
CREATE INDEX IF NOT EXISTS idx_tasks_state_kind ON tasks (state_kind);
CREATE INDEX IF NOT EXISTS idx_tasks_priority_created ON tasks (priority DESC, created_at ASC);
CREATE INDEX IF NOT EXISTS idx_chunks_task_id ON chunks (task_id);
