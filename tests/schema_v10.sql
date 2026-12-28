-- Exact schema written by rem 1.4.4 (user_version 10).
CREATE TABLE sessions (
    session_id   TEXT PRIMARY KEY,
    thread_id    TEXT,
    agent        TEXT NOT NULL,
    branch       TEXT,
    git_sha      TEXT,
    started_at   INTEGER NOT NULL,
    updated_at   INTEGER NOT NULL,
    title        TEXT,
    machine_id   TEXT,
    title_custom INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE events (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    session_id    TEXT NOT NULL REFERENCES sessions(session_id),
    seq           INTEGER NOT NULL,
    ts            INTEGER NOT NULL,
    role          TEXT NOT NULL,
    tool_name     TEXT,
    content       TEXT NOT NULL,
    files_touched TEXT,
    is_remote     INTEGER NOT NULL DEFAULT 0,
    is_echo       INTEGER GENERATED ALWAYS AS (CASE role
        WHEN 'tool_call' THEN CASE WHEN tool_name = 'call_mcp_tool' THEN
            CASE WHEN json_valid(substr(content, length('call_mcp_tool:') + 1)) THEN
                json_extract(substr(content, length('call_mcp_tool:') + 1), '$.ServerName') IS 'rem'
                AND COALESCE(json_extract(substr(content, length('call_mcp_tool:') + 1), '$.ToolName'), '') GLOB 'memory_*'
            ELSE 0 END
        ELSE (COALESCE(tool_name, '') || ' ' || substr(content, 1, 200)) GLOB '*mcp_*rem_*memory_*' END
        WHEN 'tool_result' THEN
            replace(replace(replace(replace(substr(content, 1, 160), '\', ''), '"', ''), ' ', ''), char(10), '') GLOB '*{canonical_root:*'
            OR replace(replace(replace(replace(substr(content, 1, 160), '\', ''), '"', ''), ' ', ''), char(10), '') GLOB '*{db_path:*'
            OR replace(replace(replace(replace(substr(content, 1, 160), '\', ''), '"', ''), ' ', ''), char(10), '') GLOB '*{end_seq:*'
            OR replace(replace(replace(replace(substr(content, 1, 160), '\', ''), '"', ''), ' ', ''), char(10), '') GLOB '*{row_count:*'
        ELSE 0 END) VIRTUAL,
    UNIQUE(session_id, seq)
);
CREATE INDEX idx_events_ts ON events(ts DESC);
CREATE INDEX idx_events_role ON events(role);
CREATE INDEX idx_events_rank ON events(id, role, ts, session_id, is_echo, files_touched);
CREATE INDEX idx_events_thread ON events(session_id, ts, seq, role);
CREATE INDEX idx_sessions_updated_at ON sessions(updated_at DESC);
CREATE INDEX idx_sessions_thread ON sessions(thread_id);
CREATE VIRTUAL TABLE events_fts USING fts5(
    content,
    files_touched,
    content='events',
    content_rowid='id',
    tokenize='porter unicode61'
)
;
CREATE TRIGGER events_ai AFTER INSERT ON events BEGIN
    INSERT INTO events_fts(rowid, content, files_touched) VALUES (new.id, new.content, COALESCE(new.files_touched, ''));
END;
CREATE TRIGGER events_ad AFTER DELETE ON events BEGIN
    INSERT INTO events_fts(events_fts, rowid, content, files_touched) VALUES ('delete', old.id, old.content, COALESCE(old.files_touched, ''));
END;
CREATE TRIGGER events_au AFTER UPDATE ON events BEGIN
    INSERT INTO events_fts(events_fts, rowid, content, files_touched) VALUES ('delete', old.id, old.content, COALESCE(old.files_touched, ''));
    INSERT INTO events_fts(rowid, content, files_touched) VALUES (new.id, new.content, COALESCE(new.files_touched, ''));
END;
CREATE TABLE ingest_cursors (
    file_path     TEXT PRIMARY KEY,
    byte_offset   INTEGER NOT NULL,
    mtime_ms      INTEGER NOT NULL,
    next_seq      INTEGER NOT NULL DEFAULT 0,
    codex_id_hash INTEGER,
    fingerprint   INTEGER,
    skip_scope    INTEGER
);
CREATE TABLE transcript_files (
    id   INTEGER PRIMARY KEY,
    path TEXT NOT NULL UNIQUE
);
CREATE TABLE transcript_events (
    event_id INTEGER PRIMARY KEY REFERENCES events(id),
    file_id  INTEGER NOT NULL REFERENCES transcript_files(id),
    position INTEGER NOT NULL,
    ordinal  INTEGER,
    part     INTEGER NOT NULL
);
CREATE INDEX idx_transcript_position ON transcript_events(file_id, position, part);
CREATE INDEX idx_transcript_ordinal ON transcript_events(file_id, ordinal, part);
CREATE TABLE manual_links (
    provider_id TEXT PRIMARY KEY,
    manual_id   TEXT NOT NULL UNIQUE REFERENCES sessions(session_id)
);
CREATE TABLE adopted_threads (
    thread_id   TEXT PRIMARY KEY,
    origin_root TEXT NOT NULL,
    is_remote   INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE db_meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE remote_state (
    id                INTEGER PRIMARY KEY CHECK (id = 1),
    replica_id        TEXT,
    legacy_suffix     TEXT,
    project_key       TEXT,
    target_hash       TEXT,
    published_oid     TEXT,
    last_exported_id  INTEGER NOT NULL DEFAULT 0,
    export_seq        INTEGER NOT NULL DEFAULT 0,
    meta_hash         TEXT,
    meta_gen          INTEGER NOT NULL DEFAULT 1,
    exported_meta_gen INTEGER NOT NULL DEFAULT 0,
    exported_label    TEXT,
    last_error        TEXT
);
CREATE TABLE remote_duplicates (
    event_id INTEGER PRIMARY KEY REFERENCES events(id)
);
CREATE TABLE remote_conflicts (
    machine_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    local_id   TEXT NOT NULL REFERENCES sessions(session_id),
    PRIMARY KEY(machine_id, session_id)
);
CREATE TABLE remote_peers (
    machine_id    TEXT PRIMARY KEY,
    label         TEXT,
    last_event_id INTEGER NOT NULL DEFAULT 0,
    meta_hash     TEXT,
    ref_oid       TEXT,
    synced_at     INTEGER NOT NULL DEFAULT 0
);
CREATE TRIGGER link_manual_insert AFTER INSERT ON sessions
                         WHEN NEW.thread_id IS NOT NULL AND NEW.session_id NOT GLOB 'rem~*' AND NEW.machine_id IS NULL
                         BEGIN
                            UPDATE sessions SET thread_id = NEW.thread_id
                            WHERE session_id IN (
                                SELECT manual_id FROM manual_links WHERE provider_id = NEW.session_id
                                OR (NEW.session_id GLOB '*:local:????????'
                                    AND provider_id = substr(NEW.session_id, 1, length(NEW.session_id) - 15))
                            ) AND machine_id IS NULL AND thread_id IS NOT NEW.thread_id;
                         END;
CREATE TRIGGER link_manual_update AFTER UPDATE OF thread_id ON sessions
                         WHEN NEW.thread_id IS NOT NULL AND NEW.session_id NOT GLOB 'rem~*' AND NEW.machine_id IS NULL
                         BEGIN
                            UPDATE sessions SET thread_id = NEW.thread_id
                            WHERE session_id IN (
                                SELECT manual_id FROM manual_links WHERE provider_id = NEW.session_id
                                OR (NEW.session_id GLOB '*:local:????????'
                                    AND provider_id = substr(NEW.session_id, 1, length(NEW.session_id) - 15))
                            ) AND machine_id IS NULL AND thread_id IS NOT NEW.thread_id;
                         END;
CREATE TRIGGER remote_meta_sessions_ai AFTER INSERT ON sessions WHEN NEW.machine_id IS NULL
                         BEGIN UPDATE remote_state SET meta_gen = meta_gen + 1 WHERE id = 1; END;
CREATE TRIGGER remote_meta_sessions_au AFTER UPDATE ON sessions
                        WHEN (OLD.machine_id IS NULL OR NEW.machine_id IS NULL)
                        AND (OLD.session_id IS NOT NEW.session_id OR OLD.thread_id IS NOT NEW.thread_id
                          OR OLD.agent IS NOT NEW.agent OR OLD.branch IS NOT NEW.branch
                          OR OLD.git_sha IS NOT NEW.git_sha OR OLD.started_at IS NOT NEW.started_at
                          OR OLD.updated_at IS NOT NEW.updated_at OR OLD.title IS NOT NEW.title
                          OR OLD.title_custom IS NOT NEW.title_custom OR OLD.machine_id IS NOT NEW.machine_id)
                         BEGIN UPDATE remote_state SET meta_gen = meta_gen + 1 WHERE id = 1; END;
CREATE TRIGGER remote_meta_sessions_ad AFTER DELETE ON sessions WHEN OLD.machine_id IS NULL
                         BEGIN UPDATE remote_state SET meta_gen = meta_gen + 1 WHERE id = 1; END;
CREATE TRIGGER remote_meta_adopted_ai AFTER INSERT ON adopted_threads WHEN NEW.is_remote = 0
                         BEGIN UPDATE remote_state SET meta_gen = meta_gen + 1 WHERE id = 1; END;
CREATE TRIGGER remote_meta_adopted_au AFTER UPDATE ON adopted_threads
                        WHEN (OLD.is_remote = 0 OR NEW.is_remote = 0)
                        AND (OLD.thread_id IS NOT NEW.thread_id OR OLD.origin_root IS NOT NEW.origin_root
                          OR OLD.is_remote IS NOT NEW.is_remote)
                         BEGIN UPDATE remote_state SET meta_gen = meta_gen + 1 WHERE id = 1; END;
CREATE TRIGGER remote_meta_adopted_ad AFTER DELETE ON adopted_threads WHEN OLD.is_remote = 0
                         BEGIN UPDATE remote_state SET meta_gen = meta_gen + 1 WHERE id = 1; END;
CREATE TRIGGER remote_meta_local_fork_events_ai AFTER INSERT ON events WHEN NEW.session_id GLOB '*:local:????????'
                         BEGIN UPDATE remote_state SET meta_gen = meta_gen + 1 WHERE id = 1; END;
INSERT INTO remote_state (id, replica_id, legacy_suffix) VALUES (1, 'aaaaaaaabbbbbbbb', 'aaaaaaaa');
PRAGMA user_version = 10;
