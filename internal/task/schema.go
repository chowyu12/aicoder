package task

// Schema* are the DDL blobs for each supported dialect. Generating them at
// boot keeps the demo zero-dep and lets tests run against an in-process
// SQLite; production deployments should apply the MySQL variant through
// their own migration tool and NOT rely on store.EnsureSchema.
//
// The schemas intentionally stay minimal — any evolution (larger columns,
// new indexes) should go through a normal forward migration. If you change
// these strings, bump the doc in README.md so operators know to re-apply.

// SchemaMySQL is the MySQL 5.7+/8.x DDL.
const SchemaMySQL = `
CREATE TABLE IF NOT EXISTS tasks (
  id                VARCHAR(128) NOT NULL PRIMARY KEY,
  repo              VARCHAR(128) NOT NULL DEFAULT '',
  base_ref          VARCHAR(128) NOT NULL DEFAULT '',
  kind              VARCHAR(64)  NOT NULL DEFAULT '',
  title             VARCHAR(512) NOT NULL DEFAULT '',
  prompt            LONGTEXT     NOT NULL,
  state             VARCHAR(32)  NOT NULL,
  state_version     BIGINT       NOT NULL,
  revision          INT          NOT NULL DEFAULT 0,
  plan_json         LONGBLOB     NULL,
  plan_session_id   VARCHAR(128) NOT NULL DEFAULT '',
  apply_result_json LONGBLOB     NULL,
  fail_reason       TEXT         NULL,
  metadata_json     TEXT         NULL,
  created_at        DATETIME(6)  NOT NULL,
  updated_at        DATETIME(6)  NOT NULL,
  heartbeat_at      DATETIME(6)  NULL,
  KEY idx_state_created   (state, created_at),
  KEY idx_state_heartbeat (state, heartbeat_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS task_events (
  id            BIGINT       NOT NULL AUTO_INCREMENT PRIMARY KEY,
  task_id       VARCHAR(128) NOT NULL,
  from_state    VARCHAR(32)  NOT NULL,
  to_state      VARCHAR(32)  NOT NULL,
  event         VARCHAR(32)  NOT NULL,
  actor         VARCHAR(128) NOT NULL,
  at            DATETIME(6)  NOT NULL,
  payload_json  BLOB         NULL,
  KEY idx_task (task_id, id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
`

// SchemaSQLite is an equivalent DDL for SQLite, used by tests and local demos.
// Column types are TEXT/INTEGER/BLOB because SQLite's type affinity system
// happily coerces datetime values to/from RFC3339 text via the modernc driver.
const SchemaSQLite = `
CREATE TABLE IF NOT EXISTS tasks (
  id                TEXT    NOT NULL PRIMARY KEY,
  repo              TEXT    NOT NULL DEFAULT '',
  base_ref          TEXT    NOT NULL DEFAULT '',
  kind              TEXT    NOT NULL DEFAULT '',
  title             TEXT    NOT NULL DEFAULT '',
  prompt            TEXT    NOT NULL,
  state             TEXT    NOT NULL,
  state_version     INTEGER NOT NULL,
  revision          INTEGER NOT NULL DEFAULT 0,
  plan_json         BLOB,
  plan_session_id   TEXT    NOT NULL DEFAULT '',
  apply_result_json BLOB,
  fail_reason       TEXT,
  metadata_json     TEXT,
  created_at        TEXT    NOT NULL,
  updated_at        TEXT    NOT NULL,
  heartbeat_at      TEXT
);
CREATE INDEX IF NOT EXISTS idx_tasks_state_created   ON tasks(state, created_at);
CREATE INDEX IF NOT EXISTS idx_tasks_state_heartbeat ON tasks(state, heartbeat_at);

CREATE TABLE IF NOT EXISTS task_events (
  id           INTEGER NOT NULL PRIMARY KEY AUTOINCREMENT,
  task_id      TEXT    NOT NULL,
  from_state   TEXT    NOT NULL,
  to_state     TEXT    NOT NULL,
  event        TEXT    NOT NULL,
  actor        TEXT    NOT NULL,
  at           TEXT    NOT NULL,
  payload_json BLOB
);
CREATE INDEX IF NOT EXISTS idx_events_task ON task_events(task_id, id);
`
