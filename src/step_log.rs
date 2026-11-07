//! Append-only SQLite Step Log & WAL Audit Store (ADR-005).
//!
//! Grounded in ADR-005, ADR-006, Debt-005, Debt-010, and Debt-020:
//! - Tables: `filaments`, `steps`, `step_attempts`, `compensations`.
//! - Triggers enforce immutability: forbid `DELETE`, forbid attempt updates,
//!   and restrict status updates to a single `PENDING -> COMMITTED | FAILED` transition.
//! - Partial unique index on `idempotency_token` (excluding `BLOCKED` rows).
//! - Partial unique index on `(credential_id, action_hash)` for `PENDING` allowed rows,
//!   rejecting concurrent identical mutations in Enforcing mode.
//! - Implements [`crate::compensation::CompensationLog`] for durable crash-safe compensations.

use std::fmt;
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rusqlite::{params, Connection, ErrorCode, OptionalExtension};
use serde_json::Value;

use crate::adapter::{CompensationHandle, PendingCompensation};
use crate::compensation::{CompensationError, CompensationLog};
use crate::hashing::{ActionTarget, FilamentId, StepId};

/// Status of an action in the step log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StepStatus {
    Pending,
    Committed,
    Failed,
    Blocked,
}

impl StepStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Pending => "PENDING",
            Self::Committed => "COMMITTED",
            Self::Failed => "FAILED",
            Self::Blocked => "BLOCKED",
        }
    }
}

impl std::str::FromStr for StepStatus {
    type Err = &'static str;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "PENDING" => Ok(Self::Pending),
            "COMMITTED" => Ok(Self::Committed),
            "FAILED" => Ok(Self::Failed),
            "BLOCKED" => Ok(Self::Blocked),
            _ => Err("invalid step status"),
        }
    }
}

/// Policy evaluation outcome for a step (Debt-020).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PolicyOutcome {
    Allowed,
    WouldHaveBlocked,
    Blocked,
}

impl PolicyOutcome {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Allowed => "allowed",
            Self::WouldHaveBlocked => "would_have_blocked",
            Self::Blocked => "blocked",
        }
    }
}

impl std::str::FromStr for PolicyOutcome {
    type Err = &'static str;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "allowed" => Ok(Self::Allowed),
            "would_have_blocked" => Ok(Self::WouldHaveBlocked),
            "blocked" => Ok(Self::Blocked),
            _ => Err("invalid policy outcome"),
        }
    }
}

/// Execution or probe attempt within a step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttemptKind {
    Execute,
    Probe,
}

impl AttemptKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Execute => "EXECUTE",
            Self::Probe => "PROBE",
        }
    }
}

impl std::str::FromStr for AttemptKind {
    type Err = &'static str;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "EXECUTE" => Ok(Self::Execute),
            "PROBE" => Ok(Self::Probe),
            _ => Err("invalid attempt kind"),
        }
    }
}

/// Fields written when a step is inserted. Packed so the record methods stay
/// under clippy's argument limit.
pub struct StepInsert<'a> {
    pub filament_id: FilamentId,
    pub step_id: StepId,
    pub credential_id: &'a str,
    pub target: &'a ActionTarget<'a>,
    pub idempotency_token: &'a str,
    pub action_hash: &'a str,
    pub policy_reason: Option<&'a str>,
    pub duplicate_of: Option<&'a str>,
}

/// Writes `steps` rows around dispatch. The in-memory compensation stack
/// no-ops; [`ParcaiDb`] records PENDING then COMMITTED or FAILED.
pub trait StepSink {
    fn begin_step(
        &self,
        insert: StepInsert<'_>,
        policy_outcome: PolicyOutcome,
    ) -> Result<(), crate::adapter::AdapterError> {
        let _ = (insert, policy_outcome);
        Ok(())
    }

    fn finish_step(
        &self,
        filament_id: FilamentId,
        step_id: StepId,
        output: &Result<Value, crate::adapter::AdapterError>,
    ) -> Result<(), crate::adapter::AdapterError> {
        let _ = (filament_id, step_id, output);
        Ok(())
    }

    /// Append one execute or probe row for a step that [`Self::begin_step`] wrote.
    ///
    /// The in-memory compensation stack no-ops. [`ParcaiDb`] writes `step_attempts`.
    fn append_attempt(
        &self,
        filament_id: FilamentId,
        step_id: StepId,
        kind: AttemptKind,
        http_status: Option<u16>,
        outcome: Option<&Value>,
    ) -> Result<(), crate::adapter::AdapterError> {
        let _ = (filament_id, step_id, kind, http_status, outcome);
        Ok(())
    }
}

impl StepSink for crate::compensation::CompensationStack {}

fn step_log_adapter_error(err: StepLogError) -> crate::adapter::AdapterError {
    crate::adapter::AdapterError::CompensationNotRecorded {
        detail: format!("step log: {err}"),
    }
}

impl StepSink for ParcaiDb {
    fn begin_step(
        &self,
        insert: StepInsert<'_>,
        policy_outcome: PolicyOutcome,
    ) -> Result<(), crate::adapter::AdapterError> {
        self.record_pending_step(insert, policy_outcome)
            .map_err(step_log_adapter_error)
    }

    fn finish_step(
        &self,
        filament_id: FilamentId,
        step_id: StepId,
        output: &Result<Value, crate::adapter::AdapterError>,
    ) -> Result<(), crate::adapter::AdapterError> {
        match output {
            Ok(value) => self
                .commit_step(filament_id, step_id, value)
                .map_err(step_log_adapter_error),
            Err(error) => self
                .fail_step(filament_id, step_id, &format!("{error:?}"))
                .map_err(step_log_adapter_error),
        }
    }

    fn append_attempt(
        &self,
        filament_id: FilamentId,
        step_id: StepId,
        kind: AttemptKind,
        http_status: Option<u16>,
        outcome: Option<&Value>,
    ) -> Result<(), crate::adapter::AdapterError> {
        self.record_attempt(filament_id, step_id, kind, http_status, outcome)
            .map(|_| ())
            .map_err(step_log_adapter_error)
    }
}

/// A duplicate action spotted within the operator-configured window (Debt-010).
#[derive(Debug, Clone, PartialEq)]
pub enum DuplicateMatch {
    /// A prior identical action already committed; returns earlier receipt.
    Committed {
        filament_id: FilamentId,
        step_id: StepId,
        idempotency_token: String,
        output: Value,
    },
    /// An identical action is currently being dispatched by the same caller.
    InFlight {
        filament_id: FilamentId,
        step_id: StepId,
        idempotency_token: String,
    },
}

/// Full durable record of a step in the SQLite audit log.
#[derive(Debug, Clone, PartialEq)]
pub struct StepRecord {
    pub filament_id: FilamentId,
    pub step_id: StepId,
    pub credential_id: String,
    pub adapter_id: String,
    pub operation: String,
    pub resource_urn: String,
    pub args_json: String,
    pub idempotency_token: String,
    pub action_hash: String,
    pub hash_version: String,
    pub status: StepStatus,
    pub policy_outcome: PolicyOutcome,
    pub policy_reason: Option<String>,
    pub duplicate_of: Option<String>,
    pub created_at: i64,
    pub resolved_at: Option<i64>,
    pub output_json: Option<String>,
}

/// Row from the step_attempts table.
#[derive(Debug, Clone, PartialEq)]
pub struct StepAttemptRecord {
    pub attempt_id: i64,
    pub filament_id: FilamentId,
    pub step_id: StepId,
    pub kind: AttemptKind,
    pub http_status: Option<u16>,
    pub outcome_json: Option<String>,
    pub created_at: i64,
}

/// One row of `parcai fila`. Lease fields are not included.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FilamentSummary {
    pub filament_id: String,
    pub created_at: i64,
    pub last_active_at: i64,
    pub resolved: i64,
    pub compensated: i64,
    pub irreversible: i64,
}

/// One compensation row an unwind may undo or stop on.
pub struct UnwindRow {
    pub step_id: u64,
    pub action_token: String,
    pub status: String,
    pub operation: String,
    pub handle: Option<CompensationHandle>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WouldHaveBlockedSummary {
    pub adapter_id: String,
    pub operation: String,
    pub reason: String,
    pub count: i64,
}

#[derive(Debug)]
pub enum StepLogError {
    Sqlite(rusqlite::Error),
    Json(serde_json::Error),
    StepNotFound {
        filament_id: FilamentId,
        step_id: StepId,
    },
    ConcurrentInFlight {
        credential_id: String,
        action_hash: String,
    },
    InvalidData(String),
}

impl fmt::Display for StepLogError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Sqlite(e) => write!(f, "sqlite error: {e}"),
            Self::Json(e) => write!(f, "json serialization error: {e}"),
            Self::StepNotFound {
                filament_id,
                step_id,
            } => {
                write!(
                    f,
                    "step not found: filament {filament_id}, step {}",
                    step_id.get()
                )
            }
            Self::ConcurrentInFlight {
                credential_id,
                action_hash,
            } => {
                write!(
                    f,
                    "action {action_hash} is already in-flight for credential {credential_id}"
                )
            }
            Self::InvalidData(msg) => write!(f, "invalid step log data: {msg}"),
        }
    }
}

impl std::error::Error for StepLogError {}

impl From<rusqlite::Error> for StepLogError {
    fn from(err: rusqlite::Error) -> Self {
        Self::Sqlite(err)
    }
}

impl From<serde_json::Error> for StepLogError {
    fn from(err: serde_json::Error) -> Self {
        Self::Json(err)
    }
}

/// Append-only step log and WAL audit store backed by SQLite.
pub struct ParcaiDb {
    conn: Connection,
}

impl ParcaiDb {
    /// Open an existing step log without creating tables.
    pub fn open_readonly(path: impl AsRef<Path>) -> Result<Self, StepLogError> {
        let conn = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        Ok(Self { conn })
    }

    /// Every filament, oldest first, with compensation counts.
    pub fn list_filaments(&self) -> Result<Vec<FilamentSummary>, StepLogError> {
        let mut stmt = self.conn.prepare(
            r#"
            SELECT r.filament_id, r.created_at, r.last_active_at,
                   COALESCE(SUM(c.status = 'RESOLVED'), 0),
                   COALESCE(SUM(c.status = 'COMPENSATED'), 0),
                   COALESCE(SUM(c.status = 'IRREVERSIBLE'), 0)
            FROM filaments r
            LEFT JOIN compensations c ON c.filament_id = r.filament_id
            GROUP BY r.filament_id, r.created_at, r.last_active_at
            ORDER BY r.created_at
            "#,
        )?;
        let rows = stmt.query_map([], |row| {
            Ok(FilamentSummary {
                filament_id: row.get(0)?,
                created_at: row.get(1)?,
                last_active_at: row.get(2)?,
                resolved: row.get(3)?,
                compensated: row.get(4)?,
                irreversible: row.get(5)?,
            })
        })?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    /// Open or create a persistent SQLite step log file in WAL mode.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StepLogError> {
        let conn = Connection::open(path)?;
        Self::init(conn)
    }

    /// Open an in-memory SQLite step log for tests.
    pub fn in_memory() -> Result<Self, StepLogError> {
        let conn = Connection::open_in_memory()?;
        Self::init(conn)
    }

    fn init(conn: Connection) -> Result<Self, StepLogError> {
        // High-performance WAL configuration per ADR-005 and Debt-021 overhead targets.
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        conn.pragma_update(None, "foreign_keys", "ON")?;
        conn.pragma_update(None, "busy_timeout", 5000)?;

        let log = Self { conn };
        log.rename_legacy_names()?;
        log.create_schema()?;
        // Existing files predate the bypass marker. A fresh database already
        // has the column from create_schema; ignore the duplicate-column error.
        let _ = log.conn.execute(
            "ALTER TABLE compensations ADD COLUMN bypassed_at INTEGER",
            [],
        );
        Ok(log)
    }

    /// Older files called a filament a run. Rename the table and the handle
    /// column before creating the current schema.
    fn rename_legacy_names(&self) -> Result<(), StepLogError> {
        let has = |name: &str| -> Result<bool, StepLogError> {
            let count: i64 = self.conn.query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?1",
                [name],
                |row| row.get(0),
            )?;
            Ok(count > 0)
        };
        if has("runs")? && !has("filaments")? {
            self.conn
                .execute_batch("ALTER TABLE runs RENAME TO filaments;")?;
        }
        let _ = self
            .conn
            .execute_batch("DROP TRIGGER IF EXISTS forbid_run_delete;");
        if !has("filaments")? {
            return Ok(());
        }
        let mut stmt = self.conn.prepare("PRAGMA table_info(filaments)")?;
        let columns: Vec<String> = stmt
            .query_map([], |row| row.get(1))?
            .collect::<Result<Vec<_>, _>>()?;
        if columns.iter().any(|name| name == "run_handle_hash")
            && columns.iter().all(|name| name != "filament_handle_hash")
        {
            self.conn.execute_batch(
                "ALTER TABLE filaments RENAME COLUMN run_handle_hash TO filament_handle_hash;",
            )?;
        }
        Ok(())
    }

    fn create_schema(&self) -> Result<(), StepLogError> {
        self.conn.execute_batch(
            r#"
            CREATE TABLE IF NOT EXISTS filaments (
                filament_id TEXT PRIMARY KEY,
                credential_id TEXT NOT NULL,
                filament_handle_hash TEXT UNIQUE,
                agent_id_label TEXT,
                created_at INTEGER NOT NULL,
                last_active_at INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS steps (
                filament_id TEXT NOT NULL,
                step_id INTEGER NOT NULL,
                credential_id TEXT NOT NULL,
                adapter_id TEXT NOT NULL,
                operation TEXT NOT NULL,
                resource_urn TEXT NOT NULL,
                args_json TEXT NOT NULL,
                idempotency_token TEXT NOT NULL,
                action_hash TEXT NOT NULL,
                hash_version TEXT NOT NULL,
                status TEXT NOT NULL,
                policy_outcome TEXT NOT NULL,
                policy_reason TEXT,
                duplicate_of TEXT,
                created_at INTEGER NOT NULL,
                resolved_at INTEGER,
                output_json TEXT,
                PRIMARY KEY (filament_id, step_id),
                FOREIGN KEY (filament_id) REFERENCES filaments(filament_id)
            );

            CREATE TABLE IF NOT EXISTS step_attempts (
                attempt_id INTEGER PRIMARY KEY AUTOINCREMENT,
                filament_id TEXT NOT NULL,
                step_id INTEGER NOT NULL,
                kind TEXT NOT NULL,
                http_status INTEGER,
                outcome_json TEXT,
                created_at INTEGER NOT NULL,
                FOREIGN KEY (filament_id, step_id) REFERENCES steps(filament_id, step_id)
            );

            CREATE TABLE IF NOT EXISTS compensations (
                action_token TEXT PRIMARY KEY,
                filament_id TEXT,
                step_id INTEGER,
                adapter_id TEXT NOT NULL,
                operation TEXT NOT NULL,
                resource_ref TEXT NOT NULL,
                inverse_operation TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                status TEXT NOT NULL,
                handle_id TEXT,
                undo_idempotency_token TEXT,
                created_at INTEGER NOT NULL,
                resolved_at INTEGER,
                bypassed_at INTEGER
            );

            -- Indexes for token uniqueness, duplicate matching, and in-flight concurrency.
            CREATE UNIQUE INDEX IF NOT EXISTS idx_steps_idempotency_token
                ON steps (idempotency_token)
                WHERE status != 'BLOCKED';

            -- Rejects concurrent identical mutations in Enforcing mode.
            -- Observe-Only rows are excluded so they never block (Debt-020).
            CREATE UNIQUE INDEX IF NOT EXISTS idx_steps_inflight_action_hash
                ON steps (credential_id, action_hash)
                WHERE status = 'PENDING' AND policy_outcome = 'allowed';

            CREATE INDEX IF NOT EXISTS idx_steps_action_hash_window
                ON steps (credential_id, action_hash, created_at);

            CREATE INDEX IF NOT EXISTS idx_compensations_status
                ON compensations (status);

            -- Immutability triggers enforcing append-only invariants.
            CREATE TRIGGER IF NOT EXISTS forbid_step_delete
            BEFORE DELETE ON steps
            BEGIN
                SELECT RAISE(ABORT, 'step log is append-only: DELETE not permitted');
            END;

            CREATE TRIGGER IF NOT EXISTS forbid_step_illegal_update
            BEFORE UPDATE OF filament_id, step_id, credential_id, adapter_id, operation, resource_urn, args_json, idempotency_token, action_hash ON steps
            BEGIN
                SELECT RAISE(ABORT, 'step log entries are immutable');
            END;

            CREATE TRIGGER IF NOT EXISTS forbid_step_revert
            BEFORE UPDATE OF status ON steps
            WHEN OLD.status != 'PENDING'
            BEGIN
                SELECT RAISE(ABORT, 'step status transition allowed only from PENDING');
            END;

            CREATE TRIGGER IF NOT EXISTS forbid_attempt_delete
            BEFORE DELETE ON step_attempts
            BEGIN
                SELECT RAISE(ABORT, 'step_attempts is append-only: DELETE not permitted');
            END;

            CREATE TRIGGER IF NOT EXISTS forbid_attempt_update
            BEFORE UPDATE OF attempt_id, filament_id, step_id, kind, created_at ON step_attempts
            BEGIN
                SELECT RAISE(ABORT, 'step_attempts entries are immutable');
            END;

            CREATE TRIGGER IF NOT EXISTS forbid_filament_delete
            BEFORE DELETE ON filaments
            BEGIN
                SELECT RAISE(ABORT, 'filaments is append-only: DELETE not permitted');
            END;

            CREATE TRIGGER IF NOT EXISTS forbid_compensation_delete
            BEFORE DELETE ON compensations
            BEGIN
                SELECT RAISE(ABORT, 'compensations is append-only: DELETE not permitted');
            END;

            -- Operator controls on a filament (sever now; mend post-MVP). Not
            -- steps: they take no step id and unwind never walks them. The
            -- newest row per filament is its current state.
            CREATE TABLE IF NOT EXISTS filament_controls (
                control_id INTEGER PRIMARY KEY AUTOINCREMENT,
                filament_id TEXT NOT NULL REFERENCES filaments(filament_id),
                kind TEXT NOT NULL CHECK (kind IN ('sever')),
                created_at INTEGER NOT NULL
            );

            CREATE INDEX IF NOT EXISTS idx_filament_controls_filament
                ON filament_controls (filament_id, control_id);

            CREATE TRIGGER IF NOT EXISTS forbid_filament_control_delete
            BEFORE DELETE ON filament_controls
            BEGIN
                SELECT RAISE(ABORT, 'filament_controls is append-only: DELETE not permitted');
            END;

            CREATE TRIGGER IF NOT EXISTS forbid_filament_control_update
            BEFORE UPDATE ON filament_controls
            BEGIN
                SELECT RAISE(ABORT, 'filament_controls entries are immutable');
            END;
            "#,
        )?;
        Ok(())
    }

    /// Record or touch a filament (Debt-012).
    pub fn ensure_filament(
        &self,
        filament_id: FilamentId,
        credential_id: &str,
        filament_handle_hash: Option<&str>,
        agent_id_label: Option<&str>,
    ) -> Result<(), StepLogError> {
        let now = now_secs();
        self.conn.execute(
            r#"
            INSERT INTO filaments (filament_id, credential_id, filament_handle_hash, agent_id_label, created_at, last_active_at)
            VALUES (?1, ?2, ?3, ?4, ?5, ?5)
            ON CONFLICT(filament_id) DO UPDATE SET last_active_at = excluded.last_active_at;
            "#,
            params![
                filament_id.to_string(),
                credential_id,
                filament_handle_hash,
                agent_id_label,
                now,
            ],
        )?;
        Ok(())
    }

    /// Whether the runtime has issued this filament.
    pub fn filament_exists(&self, filament_id: FilamentId) -> Result<bool, StepLogError> {
        let found: Option<i64> = self
            .conn
            .query_row(
                "SELECT 1 FROM filaments WHERE filament_id = ?1",
                params![filament_id.to_string()],
                |row| row.get(0),
            )
            .optional()?;
        Ok(found.is_some())
    }

    /// The oldest filament stored with this label, if any.
    pub fn filament_for_label(&self, label: &str) -> Result<Option<FilamentId>, StepLogError> {
        let found: Option<String> = self
            .conn
            .query_row(
                "SELECT filament_id FROM filaments WHERE agent_id_label = ?1 ORDER BY created_at, rowid LIMIT 1",
                params![label],
                |row| row.get(0),
            )
            .optional()?;
        found.map(|id| parse_filament_id(&id)).transpose()
    }

    /// Append a sever for this filament. It survives a restart.
    pub fn record_sever(&self, filament_id: FilamentId) -> Result<(), StepLogError> {
        self.conn.execute(
            "INSERT INTO filament_controls (filament_id, kind, created_at) VALUES (?1, 'sever', ?2)",
            params![filament_id.to_string(), now_secs()],
        )?;
        Ok(())
    }

    /// Whether the newest control row for this filament is a sever.
    pub fn is_severed(&self, filament_id: FilamentId) -> Result<bool, StepLogError> {
        let kind: Option<String> = self
            .conn
            .query_row(
                "SELECT kind FROM filament_controls WHERE filament_id = ?1 ORDER BY control_id DESC LIMIT 1",
                params![filament_id.to_string()],
                |row| row.get(0),
            )
            .optional()?;
        Ok(kind.as_deref() == Some("sever"))
    }

    /// Highest step id recorded for this filament, or 0 before its first step.
    pub fn last_step(&self, filament_id: FilamentId) -> Result<u64, StepLogError> {
        let last: Option<i64> = self.conn.query_row(
            "SELECT MAX(step_id) FROM steps WHERE filament_id = ?1",
            params![filament_id.to_string()],
            |row| row.get(0),
        )?;
        Ok(last.unwrap_or(0) as u64)
    }

    /// Check for committed or in-flight actions matching `action_hash` for this caller within `window`.
    pub fn check_duplicate(
        &self,
        credential_id: &str,
        action_hash: &str,
        window: Duration,
    ) -> Result<Option<DuplicateMatch>, StepLogError> {
        let cutoff = now_secs().saturating_sub(window.as_secs() as i64);

        let mut stmt = self.conn.prepare(
            r#"
            SELECT filament_id, step_id, idempotency_token, status, output_json
            FROM steps
            WHERE credential_id = ?1
              AND action_hash = ?2
              AND status IN ('COMMITTED', 'PENDING')
              AND policy_outcome = 'allowed'
              AND created_at >= ?3
            ORDER BY created_at DESC
            LIMIT 1;
            "#,
        )?;

        let found = stmt
            .query_row(params![credential_id, action_hash, cutoff], |row| {
                let filament_id_str: String = row.get(0)?;
                let step_id_val: u64 = row.get(1)?;
                let token: String = row.get(2)?;
                let status: String = row.get(3)?;
                let output_json: Option<String> = row.get(4)?;
                Ok((filament_id_str, step_id_val, token, status, output_json))
            })
            .optional()?;

        match found {
            None => Ok(None),
            Some((filament_id_str, step_id_val, token, status, output_json)) => {
                let filament_id = parse_filament_id(&filament_id_str)?;
                let step_id = StepId::new(step_id_val)
                    .ok_or_else(|| StepLogError::InvalidData("step_id is 0".into()))?;

                if status == "COMMITTED" {
                    let output: Value = output_json
                        .and_then(|s| serde_json::from_str(&s).ok())
                        .unwrap_or(Value::Null);
                    Ok(Some(DuplicateMatch::Committed {
                        filament_id,
                        step_id,
                        idempotency_token: token,
                        output,
                    }))
                } else if status == "PENDING" {
                    Ok(Some(DuplicateMatch::InFlight {
                        filament_id,
                        step_id,
                        idempotency_token: token,
                    }))
                } else {
                    Ok(None)
                }
            }
        }
    }

    /// Record a step as `PENDING` before dispatch (ADR-005).
    ///
    /// In Enforcing mode (`policy_outcome == Allowed`), if an identical action is
    /// already in flight, this returns [`StepLogError::ConcurrentInFlight`].
    pub fn record_pending_step(
        &self,
        step: StepInsert<'_>,
        policy_outcome: PolicyOutcome,
    ) -> Result<(), StepLogError> {
        let now = now_secs();
        let StepInsert {
            filament_id,
            step_id,
            credential_id,
            target,
            idempotency_token,
            action_hash,
            policy_reason,
            duplicate_of,
        } = step;
        let res = self.conn.execute(
            r#"
            INSERT INTO steps (
                filament_id, step_id, credential_id, adapter_id, operation,
                resource_urn, args_json, idempotency_token, action_hash,
                hash_version, status, policy_outcome, policy_reason,
                duplicate_of, created_at, resolved_at, output_json
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, 'ar.action.v1', 'PENDING', ?10, ?11, ?12, ?13, NULL, NULL);
            "#,
            params![
                filament_id.to_string(),
                step_id.get(),
                credential_id,
                target.adapter_id,
                target.operation,
                target.resource_urn,
                target.args.as_str(),
                idempotency_token,
                action_hash,
                policy_outcome.as_str(),
                policy_reason,
                duplicate_of,
                now,
            ],
        );

        match res {
            Ok(_) => Ok(()),
            Err(rusqlite::Error::SqliteFailure(err, Some(ref msg)))
                if err.code == ErrorCode::ConstraintViolation
                    && (msg.contains("idx_steps_inflight_action_hash")
                        || (msg.contains("steps.credential_id")
                            && msg.contains("steps.action_hash"))) =>
            {
                Err(StepLogError::ConcurrentInFlight {
                    credential_id: credential_id.to_string(),
                    action_hash: action_hash.to_string(),
                })
            }
            Err(e) => Err(StepLogError::Sqlite(e)),
        }
    }

    /// Record an action blocked before dispatch (e.g., destructive or uncompensated call in Enforcing mode).
    ///
    /// Logged as `BLOCKED` with `policy_outcome = 'blocked'`.
    /// Excluded from duplicate matching and token unique constraints (Debt-010).
    pub fn record_blocked_step(&self, step: StepInsert<'_>) -> Result<(), StepLogError> {
        let now = now_secs();
        let StepInsert {
            filament_id,
            step_id,
            credential_id,
            target,
            idempotency_token,
            action_hash,
            policy_reason,
            duplicate_of,
        } = step;
        self.conn.execute(
            r#"
            INSERT INTO steps (
                filament_id, step_id, credential_id, adapter_id, operation,
                resource_urn, args_json, idempotency_token, action_hash,
                hash_version, status, policy_outcome, policy_reason,
                duplicate_of, created_at, resolved_at, output_json
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, 'ar.action.v1', 'BLOCKED', 'blocked', ?10, ?11, ?12, ?12, NULL);
            "#,
            params![
                filament_id.to_string(),
                step_id.get(),
                credential_id,
                target.adapter_id,
                target.operation,
                target.resource_urn,
                target.args.as_str(),
                idempotency_token,
                action_hash,
                policy_reason,
                duplicate_of,
                now,
            ],
        )?;
        Ok(())
    }

    /// Transition a `PENDING` step to `COMMITTED` with its provider response.
    pub fn commit_step(
        &self,
        filament_id: FilamentId,
        step_id: StepId,
        output: &Value,
    ) -> Result<(), StepLogError> {
        let now = now_secs();
        let json_str = serde_json::to_string(output)?;
        let count = self.conn.execute(
            r#"
            UPDATE steps
            SET status = 'COMMITTED', output_json = ?1, resolved_at = ?2
            WHERE filament_id = ?3 AND step_id = ?4 AND status = 'PENDING';
            "#,
            params![json_str, now, filament_id.to_string(), step_id.get()],
        )?;

        if count == 0 {
            return Err(StepLogError::StepNotFound {
                filament_id,
                step_id,
            });
        }
        Ok(())
    }

    /// Transition a `PENDING` step to `FAILED`.
    pub fn fail_step(
        &self,
        filament_id: FilamentId,
        step_id: StepId,
        error_detail: &str,
    ) -> Result<(), StepLogError> {
        let now = now_secs();
        let payload = serde_json::json!({ "error": error_detail });
        let json_str = serde_json::to_string(&payload)?;
        let count = self.conn.execute(
            r#"
            UPDATE steps
            SET status = 'FAILED', output_json = ?1, resolved_at = ?2
            WHERE filament_id = ?3 AND step_id = ?4 AND status = 'PENDING';
            "#,
            params![json_str, now, filament_id.to_string(), step_id.get()],
        )?;

        if count == 0 {
            return Err(StepLogError::StepNotFound {
                filament_id,
                step_id,
            });
        }
        Ok(())
    }

    /// Append an execution or verification probe attempt to `step_attempts`.
    pub fn record_attempt(
        &self,
        filament_id: FilamentId,
        step_id: StepId,
        kind: AttemptKind,
        http_status: Option<u16>,
        outcome: Option<&Value>,
    ) -> Result<i64, StepLogError> {
        let now = now_secs();
        let outcome_json = outcome.map(serde_json::to_string).transpose()?;
        self.conn.execute(
            r#"
            INSERT INTO step_attempts (filament_id, step_id, kind, http_status, outcome_json, created_at)
            VALUES (?1, ?2, ?3, ?4, ?5, ?6);
            "#,
            params![
                filament_id.to_string(),
                step_id.get(),
                kind.as_str(),
                http_status.map(|s| s as i64),
                outcome_json,
                now,
            ],
        )?;
        Ok(self.conn.last_insert_rowid())
    }

    /// Retrieve one step record by (filament_id, step_id).
    pub fn get_step(
        &self,
        filament_id: FilamentId,
        step_id: StepId,
    ) -> Result<Option<StepRecord>, StepLogError> {
        let mut stmt = self.conn.prepare(
            r#"
            SELECT filament_id, step_id, credential_id, adapter_id, operation,
                   resource_urn, args_json, idempotency_token, action_hash,
                   hash_version, status, policy_outcome, policy_reason,
                   duplicate_of, created_at, resolved_at, output_json
            FROM steps
            WHERE filament_id = ?1 AND step_id = ?2;
            "#,
        )?;

        let record = stmt
            .query_row(params![filament_id.to_string(), step_id.get()], |row| {
                row_to_step_record(row)
            })
            .optional()?;

        Ok(record)
    }

    /// Retrieve all execution and probe attempts for a given step.
    pub fn get_attempts(
        &self,
        filament_id: FilamentId,
        step_id: StepId,
    ) -> Result<Vec<StepAttemptRecord>, StepLogError> {
        let mut stmt = self.conn.prepare(
            r#"
            SELECT attempt_id, filament_id, step_id, kind, http_status, outcome_json, created_at
            FROM step_attempts
            WHERE filament_id = ?1 AND step_id = ?2
            ORDER BY attempt_id ASC;
            "#,
        )?;

        let rows = stmt.query_map(params![filament_id.to_string(), step_id.get()], |row| {
            let attempt_id: i64 = row.get(0)?;
            let filament_id_str: String = row.get(1)?;
            let step_id_val: u64 = row.get(2)?;
            let kind_str: String = row.get(3)?;
            let http_status: Option<i64> = row.get(4)?;
            let outcome_json: Option<String> = row.get(5)?;
            let created_at: i64 = row.get(6)?;

            let filament_id = parse_filament_id(&filament_id_str).map_err(to_sqlite_err)?;
            let step_id = StepId::new(step_id_val).ok_or_else(|| {
                rusqlite::Error::FromSqlConversionFailure(
                    2,
                    rusqlite::types::Type::Integer,
                    Box::new(StepLogError::InvalidData("step_id is 0".into())),
                )
            })?;
            let kind = kind_str.parse::<AttemptKind>().map_err(|_| {
                rusqlite::Error::FromSqlConversionFailure(
                    3,
                    rusqlite::types::Type::Text,
                    Box::new(StepLogError::InvalidData("unknown kind".into())),
                )
            })?;

            Ok(StepAttemptRecord {
                attempt_id,
                filament_id,
                step_id,
                kind,
                http_status: http_status.map(|s| s as u16),
                outcome_json,
                created_at,
            })
        })?;

        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    /// Plain dump of all steps for operator audit and status inspection.
    pub fn dump_steps(&self) -> Result<Vec<StepRecord>, StepLogError> {
        let mut stmt = self.conn.prepare(
            r#"
            SELECT filament_id, step_id, credential_id, adapter_id, operation,
                   resource_urn, args_json, idempotency_token, action_hash,
                   hash_version, status, policy_outcome, policy_reason,
                   duplicate_of, created_at, resolved_at, output_json
            FROM steps
            ORDER BY created_at ASC, step_id ASC;
            "#,
        )?;

        let rows = stmt.query_map([], row_to_step_record)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    /// Aggregate summary of would-have-blocked steps for operator review before switching to Enforcing (Debt-020).
    pub fn would_have_blocked_report(&self) -> Result<Vec<WouldHaveBlockedSummary>, StepLogError> {
        let mut stmt = self.conn.prepare(
            r#"
            SELECT adapter_id, operation, COALESCE(policy_reason, 'unknown') as reason, COUNT(*) as cnt
            FROM steps
            WHERE policy_outcome = 'would_have_blocked'
            GROUP BY adapter_id, operation, policy_reason
            ORDER BY cnt DESC;
            "#,
        )?;

        let rows = stmt.query_map([], |row| {
            Ok(WouldHaveBlockedSummary {
                adapter_id: row.get(0)?,
                operation: row.get(1)?,
                reason: row.get(2)?,
                count: row.get(3)?,
            })
        })?;

        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    /// Retrieve all resolved compensation handles for a filament (used by LIFO saga rollback).
    pub fn get_resolved_compensations(
        &self,
        filament_id: FilamentId,
        after_step_id: Option<StepId>,
    ) -> Result<Vec<CompensationHandle>, StepLogError> {
        let mut query = String::from(
            r#"
            SELECT handle_id, adapter_id, operation, resource_ref,
                   inverse_operation, payload_json, undo_idempotency_token
            FROM compensations
            WHERE filament_id = ?1 AND status = 'RESOLVED'
            "#,
        );
        if after_step_id.is_some() {
            query.push_str(" AND step_id > ?2");
        }
        query.push_str(" ORDER BY step_id DESC;");

        let mut stmt = self.conn.prepare(&query)?;
        let filament_id_str = filament_id.to_string();

        let mapper = |row: &rusqlite::Row| {
            let handle_id: String = row.get(0)?;
            let adapter_id: String = row.get(1)?;
            let operation: String = row.get(2)?;
            let resource_ref: String = row.get(3)?;
            let inverse_operation: String = row.get(4)?;
            let payload_str: String = row.get(5)?;
            let idempotency_token: String = row.get(6)?;

            let payload: Value = serde_json::from_str(&payload_str).map_err(|e| {
                rusqlite::Error::FromSqlConversionFailure(
                    5,
                    rusqlite::types::Type::Text,
                    Box::new(e),
                )
            })?;

            Ok(CompensationHandle {
                handle_id,
                adapter_id,
                operation,
                resource_ref,
                inverse_operation,
                payload,
                idempotency_token,
            })
        };

        let mut out = Vec::new();
        if let Some(step) = after_step_id {
            let rows = stmt.query_map(params![filament_id_str, step.get()], mapper)?;
            for row in rows {
                out.push(row?);
            }
        } else {
            let rows = stmt.query_map(params![filament_id_str], mapper)?;
            for row in rows {
                out.push(row?);
            }
        }
        Ok(out)
    }

    fn link_compensation_to_step(&self, action_token: &str) -> Result<(), CompensationError> {
        self.conn
            .execute(
                r#"
                UPDATE compensations
                SET filament_id = (SELECT filament_id FROM steps WHERE idempotency_token = ?1),
                    step_id = (SELECT step_id FROM steps WHERE idempotency_token = ?1)
                WHERE action_token = ?1
                "#,
                params![action_token],
            )
            .map_err(|e| CompensationError::Conflict {
                action_token: format!("{e}"),
            })?;
        Ok(())
    }

    /// The undo ran. A later unwind skips this row.
    pub fn mark_compensated(&self, action_token: &str) -> Result<(), StepLogError> {
        let changed = self.conn.execute(
            r#"
            UPDATE compensations
            SET status = 'COMPENSATED'
            WHERE action_token = ?1 AND status = 'RESOLVED'
            "#,
            params![action_token],
        )?;
        if changed == 0 {
            return Err(StepLogError::InvalidData(format!(
                "compensation {action_token} was not resolved"
            )));
        }
        Ok(())
    }

    /// Compensations newer than `after_step_id`, newest step first.
    /// `None` returns every resolved or irreversible row in the filament.
    pub fn unwind_rows(
        &self,
        filament_id: FilamentId,
        after_step_id: Option<StepId>,
    ) -> Result<Vec<UnwindRow>, StepLogError> {
        let mut query = String::from(
            r#"
            SELECT step_id, status, action_token, adapter_id, operation, resource_ref,
                   inverse_operation, payload_json, undo_idempotency_token
            FROM compensations
            WHERE filament_id = ?1 AND step_id IS NOT NULL
              AND status IN ('RESOLVED', 'IRREVERSIBLE')
            "#,
        );
        if after_step_id.is_some() {
            query.push_str(" AND step_id > ?2");
        }
        query.push_str(" ORDER BY step_id DESC;");
        let mut stmt = self.conn.prepare(&query)?;
        let run = filament_id.to_string();
        let mapper = |row: &rusqlite::Row| {
            let step_id: u64 = row.get(0)?;
            let status: String = row.get(1)?;
            let action_token: String = row.get(2)?;
            let operation: String = row.get(4)?;
            let handle = if status == "RESOLVED" {
                let adapter_id: String = row.get(3)?;
                let resource_ref: String = row.get(5)?;
                let inverse_operation: String = row.get(6)?;
                let payload_str: String = row.get(7)?;
                let idempotency_token: String = row.get(8)?;
                let payload: Value = serde_json::from_str(&payload_str).map_err(|error| {
                    rusqlite::Error::FromSqlConversionFailure(
                        7,
                        rusqlite::types::Type::Text,
                        Box::new(error),
                    )
                })?;
                Some(CompensationHandle {
                    handle_id: action_token.clone(),
                    adapter_id,
                    operation: operation.clone(),
                    resource_ref,
                    inverse_operation,
                    payload,
                    idempotency_token,
                })
            } else {
                None
            };
            Ok(UnwindRow {
                step_id,
                action_token,
                status,
                operation,
                handle,
            })
        };
        let mut out = Vec::new();
        if let Some(step) = after_step_id {
            for row in stmt.query_map(params![run, step.get()], mapper)? {
                out.push(row?);
            }
        } else {
            for row in stmt.query_map(params![run], mapper)? {
                out.push(row?);
            }
        }
        Ok(out)
    }

    /// Step ids in this filament that have no inverse.
    pub fn irreversible_steps(&self, filament_id: FilamentId) -> Result<Vec<u64>, StepLogError> {
        let mut stmt = self.conn.prepare(
            "SELECT step_id FROM compensations WHERE filament_id = ?1 AND status = 'IRREVERSIBLE' AND step_id IS NOT NULL",
        )?;
        let rows = stmt.query_map(params![filament_id.to_string()], |row| row.get(0))?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    /// The unwind passed this Pivot and did not invent an undo.
    pub fn mark_bypassed(&self, action_token: &str) -> Result<(), StepLogError> {
        let changed = self.conn.execute(
            "UPDATE compensations SET bypassed_at = ?1 WHERE action_token = ?2 AND status = 'IRREVERSIBLE'",
            params![now_secs(), action_token],
        )?;
        if changed == 0 {
            return Err(StepLogError::InvalidData(format!(
                "compensation {action_token} is not an irreversible row"
            )));
        }
        Ok(())
    }
}

impl CompensationLog for ParcaiDb {
    fn record_pending(&mut self, pending: &PendingCompensation) -> Result<(), CompensationError> {
        let now = now_secs();
        let payload_json =
            serde_json::to_string(&pending.payload).map_err(|e| CompensationError::Conflict {
                action_token: format!("payload json error: {e}"),
            })?;

        // Check if row already exists
        let existing: Option<(String, String, String, String, String, String)> = self
            .conn
            .query_row(
                r#"
                SELECT status, adapter_id, operation, resource_ref, inverse_operation, payload_json
                FROM compensations
                WHERE action_token = ?1;
                "#,
                params![pending.action_token],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                        row.get(5)?,
                    ))
                },
            )
            .optional()
            .map_err(|e| CompensationError::Conflict {
                action_token: format!("db read error: {e}"),
            })?;

        match existing {
            None => {
                self.conn
                    .execute(
                        r#"
                        INSERT INTO compensations (
                            action_token, adapter_id, operation, resource_ref,
                            inverse_operation, payload_json, status, created_at
                        ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'PENDING', ?7);
                        "#,
                        params![
                            pending.action_token,
                            pending.adapter_id,
                            pending.operation,
                            pending.resource_ref,
                            pending.inverse_operation,
                            payload_json,
                            now,
                        ],
                    )
                    .map_err(|e| CompensationError::Conflict {
                        action_token: format!("{e}"),
                    })?;
                self.link_compensation_to_step(&pending.action_token)?;
                Ok(())
            }
            Some((status, ex_adapter, ex_op, ex_ref, ex_inv, ex_payload)) => {
                let matches_existing = status == "PENDING"
                    && ex_adapter == pending.adapter_id
                    && ex_op == pending.operation
                    && ex_ref == pending.resource_ref
                    && ex_inv == pending.inverse_operation
                    && ex_payload == payload_json;

                if matches_existing {
                    // Idempotent re-recording for same-step ghost retry succeeds
                    self.link_compensation_to_step(&pending.action_token)?;
                    Ok(())
                } else {
                    Err(CompensationError::Conflict {
                        action_token: pending.action_token.clone(),
                    })
                }
            }
        }
    }

    fn resolve(&mut self, handle: CompensationHandle) -> Result<(), CompensationError> {
        let now = now_secs();
        let payload_json =
            serde_json::to_string(&handle.payload).map_err(|e| CompensationError::Unknown {
                action_token: format!("payload json error: {e}"),
            })?;

        let status: Option<String> = self
            .conn
            .query_row(
                "SELECT status FROM compensations WHERE action_token = ?1;",
                params![handle.handle_id],
                |row| row.get(0),
            )
            .optional()
            .map_err(|e| CompensationError::Unknown {
                action_token: format!("{e}"),
            })?;

        match status {
            None => Err(CompensationError::Unknown {
                action_token: handle.handle_id,
            }),
            Some(st) if st != "PENDING" => Err(CompensationError::NotPending {
                action_token: handle.handle_id,
            }),
            Some(_) => {
                self.conn
                    .execute(
                        r#"
                        UPDATE compensations
                        SET status = 'RESOLVED',
                            handle_id = ?1,
                            undo_idempotency_token = ?2,
                            payload_json = ?3,
                            resolved_at = ?4
                        WHERE action_token = ?1;
                        "#,
                        params![
                            handle.handle_id,
                            handle.idempotency_token,
                            payload_json,
                            now,
                        ],
                    )
                    .map_err(|e| CompensationError::Unknown {
                        action_token: format!("{e}"),
                    })?;
                Ok(())
            }
        }
    }

    fn discard(&mut self, action_token: &str) -> Result<(), CompensationError> {
        let now = now_secs();
        let status: Option<String> = self
            .conn
            .query_row(
                "SELECT status FROM compensations WHERE action_token = ?1;",
                params![action_token],
                |row| row.get(0),
            )
            .optional()
            .map_err(|e| CompensationError::Unknown {
                action_token: format!("{e}"),
            })?;

        match status {
            None => Err(CompensationError::Unknown {
                action_token: action_token.to_string(),
            }),
            Some(st) if st != "PENDING" => Err(CompensationError::NotPending {
                action_token: action_token.to_string(),
            }),
            Some(_) => {
                self.conn
                    .execute(
                        "UPDATE compensations SET status = 'DISCARDED', resolved_at = ?1 WHERE action_token = ?2;",
                        params![now, action_token],
                    )
                    .map_err(|e| CompensationError::Unknown {
                        action_token: format!("{e}"),
                    })?;
                Ok(())
            }
        }
    }

    fn record_irreversible(
        &mut self,
        mark: &crate::compensation::IrreversibleCompensation,
    ) -> Result<(), CompensationError> {
        let now = now_secs();
        let existing: Option<String> = self
            .conn
            .query_row(
                "SELECT status FROM compensations WHERE action_token = ?1;",
                params![mark.action_token],
                |row| row.get(0),
            )
            .optional()
            .map_err(|e| CompensationError::Conflict {
                action_token: format!("db read error: {e}"),
            })?;
        match existing {
            None => {
                self.conn
                    .execute(
                        r#"
                        INSERT INTO compensations (
                            action_token, adapter_id, operation, resource_ref,
                            inverse_operation, payload_json, status, created_at
                        ) VALUES (?1, ?2, ?3, ?4, '', '{}', 'IRREVERSIBLE', ?5);
                        "#,
                        params![
                            mark.action_token,
                            mark.adapter_id,
                            mark.operation,
                            mark.resource_ref,
                            now,
                        ],
                    )
                    .map_err(|e| CompensationError::Conflict {
                        action_token: format!("{e}"),
                    })?;
                self.link_compensation_to_step(&mark.action_token)?;
                Ok(())
            }
            Some(status) if status == "IRREVERSIBLE" => Ok(()),
            Some(_) => Err(CompensationError::Conflict {
                action_token: mark.action_token.clone(),
            }),
        }
    }
}

fn row_to_step_record(row: &rusqlite::Row) -> rusqlite::Result<StepRecord> {
    let filament_id_str: String = row.get(0)?;
    let step_id_val: u64 = row.get(1)?;
    let credential_id: String = row.get(2)?;
    let adapter_id: String = row.get(3)?;
    let operation: String = row.get(4)?;
    let resource_urn: String = row.get(5)?;
    let args_json: String = row.get(6)?;
    let idempotency_token: String = row.get(7)?;
    let action_hash: String = row.get(8)?;
    let hash_version: String = row.get(9)?;
    let status_str: String = row.get(10)?;
    let outcome_str: String = row.get(11)?;
    let policy_reason: Option<String> = row.get(12)?;
    let duplicate_of: Option<String> = row.get(13)?;
    let created_at: i64 = row.get(14)?;
    let resolved_at: Option<i64> = row.get(15)?;
    let output_json: Option<String> = row.get(16)?;

    let filament_id = parse_filament_id(&filament_id_str).map_err(to_sqlite_err)?;
    let step_id = StepId::new(step_id_val).ok_or_else(|| {
        rusqlite::Error::FromSqlConversionFailure(
            1,
            rusqlite::types::Type::Integer,
            Box::new(StepLogError::InvalidData("step_id is 0".into())),
        )
    })?;
    let status = status_str.parse::<StepStatus>().map_err(|_| {
        rusqlite::Error::FromSqlConversionFailure(
            10,
            rusqlite::types::Type::Text,
            Box::new(StepLogError::InvalidData("invalid status".into())),
        )
    })?;
    let policy_outcome = outcome_str.parse::<PolicyOutcome>().map_err(|_| {
        rusqlite::Error::FromSqlConversionFailure(
            11,
            rusqlite::types::Type::Text,
            Box::new(StepLogError::InvalidData("invalid policy outcome".into())),
        )
    })?;

    Ok(StepRecord {
        filament_id,
        step_id,
        credential_id,
        adapter_id,
        operation,
        resource_urn,
        args_json,
        idempotency_token,
        action_hash,
        hash_version,
        status,
        policy_outcome,
        policy_reason,
        duplicate_of,
        created_at,
        resolved_at,
        output_json,
    })
}

fn parse_filament_id(s: &str) -> Result<FilamentId, StepLogError> {
    uuid::Uuid::parse_str(s)
        .map(FilamentId::from_uuid)
        .map_err(|e| StepLogError::InvalidData(format!("invalid uuid for filament_id: {e}")))
}

fn to_sqlite_err(e: StepLogError) -> rusqlite::Error {
    rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(e))
}

fn now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hashing::{canonical_json, CanonicalArgs};

    fn test_target<'a>(args: &'a CanonicalArgs) -> ActionTarget<'a> {
        ActionTarget {
            adapter_id: "stripe",
            operation: "charges.create",
            args,
            resource_urn: "stripe:acct_test:charges",
        }
    }

    #[test]
    fn step_log_lifecycle_and_triggers() {
        // Purpose: a step can go PENDING -> COMMITTED, and SQLite triggers
        // reject DELETE and reject changing a COMMITTED row back to FAILED.
        // Setup: in-memory log, one allowed charge step.
        // Success: get_step is COMMITTED; both illegal SQL statements error.
        let log = ParcaiDb::in_memory().unwrap();
        let filament_id = FilamentId::new();
        let step_id = StepId::FIRST;
        let cred_id = "cred_agent_1";
        log.ensure_filament(filament_id, cred_id, None, Some("test_agent"))
            .unwrap();

        let args = canonical_json(r#"{"amount": 5000}"#).unwrap();
        let target = test_target(&args);
        let token = "token_abc_123";
        let hash = "hash_xyz_789";

        // 1. Record pending
        log.record_pending_step(
            StepInsert {
                filament_id,
                step_id,
                credential_id: cred_id,
                target: &target,
                idempotency_token: token,
                action_hash: hash,
                policy_reason: None,
                duplicate_of: None,
            },
            PolicyOutcome::Allowed,
        )
        .unwrap();

        let record = log.get_step(filament_id, step_id).unwrap().unwrap();
        assert_eq!(record.status, StepStatus::Pending);

        // 2. Immutability trigger: DELETE fails
        let del_res = log.conn.execute(
            "DELETE FROM steps WHERE filament_id = ?1;",
            params![filament_id.to_string()],
        );
        assert!(del_res.is_err());

        // 3. Commit step
        let out = serde_json::json!({ "id": "ch_123", "paid": true });
        log.commit_step(filament_id, step_id, &out).unwrap();

        let committed = log.get_step(filament_id, step_id).unwrap().unwrap();
        assert_eq!(committed.status, StepStatus::Committed);
        assert!(committed.output_json.is_some());

        // 4. Revert trigger: Cannot transition from COMMITTED back to PENDING or FAILED
        let revert_res = log.conn.execute(
            "UPDATE steps SET status = 'FAILED' WHERE filament_id = ?1 AND step_id = ?2;",
            params![filament_id.to_string(), step_id.get()],
        );
        assert!(revert_res.is_err());
    }

    #[test]
    fn duplicate_window_query() {
        // Purpose: the same caller, same action hash, within the window is
        // InFlight while PENDING and Committed after COMMITTED. A different
        // credential does not match.
        // Setup: in-memory log, one charge, two credential ids.
        // Success: None, then InFlight, then Committed receipt, then None.
        let log = ParcaiDb::in_memory().unwrap();
        let filament_id = FilamentId::new();
        let step_id = StepId::FIRST;
        let cred_id = "cred_agent_1";
        log.ensure_filament(filament_id, cred_id, None, None)
            .unwrap();

        let args = canonical_json(r#"{"amount": 5000}"#).unwrap();
        let target = test_target(&args);
        let token = "token_abc_123";
        let hash = "hash_xyz_789";

        // Initial check: no duplicate
        let dup = log
            .check_duplicate(cred_id, hash, Duration::from_secs(3600))
            .unwrap();
        assert_eq!(dup, None);

        // Record pending
        log.record_pending_step(
            StepInsert {
                filament_id,
                step_id,
                credential_id: cred_id,
                target: &target,
                idempotency_token: token,
                action_hash: hash,
                policy_reason: None,
                duplicate_of: None,
            },
            PolicyOutcome::Allowed,
        )
        .unwrap();

        // While pending: InFlight match
        let dup_inflight = log
            .check_duplicate(cred_id, hash, Duration::from_secs(3600))
            .unwrap();
        assert!(matches!(
            dup_inflight,
            Some(DuplicateMatch::InFlight { .. })
        ));

        // Commit
        let out = serde_json::json!({ "id": "ch_123" });
        log.commit_step(filament_id, step_id, &out).unwrap();

        // Committed match
        let dup_comm = log
            .check_duplicate(cred_id, hash, Duration::from_secs(3600))
            .unwrap();
        match dup_comm {
            Some(DuplicateMatch::Committed { output, .. }) => {
                assert_eq!(output["id"], "ch_123");
            }
            _ => panic!("expected committed duplicate match"),
        }

        // Cross-caller isolation: another credential sees no duplicate
        let other_dup = log
            .check_duplicate("cred_agent_2", hash, Duration::from_secs(3600))
            .unwrap();
        assert_eq!(other_dup, None);
    }

    #[test]
    fn concurrent_in_flight_index_rejects_second_pending_in_enforcing_mode() {
        // Purpose: two overlapping PENDING allowed rows with the same hash
        // must not both be in flight. Observe-only (would_have_blocked) is
        // excluded from that unique index, so it can still be recorded.
        // Setup: two filaments, same credential, same hash.
        // Success: second Allowed insert is ConcurrentInFlight; WouldHaveBlocked insert succeeds.
        let log = ParcaiDb::in_memory().unwrap();
        let run1 = FilamentId::new();
        let run2 = FilamentId::new();
        let cred = "cred_1";
        log.ensure_filament(run1, cred, None, None).unwrap();
        log.ensure_filament(run2, cred, None, None).unwrap();

        let args = canonical_json(r#"{"amount": 5000}"#).unwrap();
        let target = test_target(&args);
        let hash = "hash_same";

        // First call in flight: allowed
        log.record_pending_step(
            StepInsert {
                filament_id: run1,
                step_id: StepId::FIRST,
                credential_id: cred,
                target: &target,
                idempotency_token: "token_1",
                action_hash: hash,
                policy_reason: None,
                duplicate_of: None,
            },
            PolicyOutcome::Allowed,
        )
        .unwrap();

        // Second identical call in flight concurrently: rejected by partial unique index
        let res = log.record_pending_step(
            StepInsert {
                filament_id: run2,
                step_id: StepId::FIRST,
                credential_id: cred,
                target: &target,
                idempotency_token: "token_2",
                action_hash: hash,
                policy_reason: None,
                duplicate_of: None,
            },
            PolicyOutcome::Allowed,
        );
        assert!(matches!(res, Err(StepLogError::ConcurrentInFlight { .. })));

        // In Observe-Only mode, duplicates are allowed in the log
        let obs_res = log.record_pending_step(
            StepInsert {
                filament_id: run2,
                step_id: StepId::FIRST,
                credential_id: cred,
                target: &target,
                idempotency_token: "token_3",
                action_hash: hash,
                policy_reason: Some("duplicate_in_flight"),
                duplicate_of: Some("token_1"),
            },
            PolicyOutcome::WouldHaveBlocked,
        );
        assert!(obs_res.is_ok());
    }

    #[test]
    fn durable_compensation_log_contract() {
        // Purpose: ParcaiDb implements CompensationLog on disk the same way
        // the in-memory stack does: record pending, resolve, discard.
        // Setup: in-memory log, one pending compensation.
        // Success: resolve then a second resolve is NotPending.
        let mut log = ParcaiDb::in_memory().unwrap();

        let pending = PendingCompensation {
            action_token: "token_123".into(),
            adapter_id: "aws".into(),
            operation: "RunInstances".into(),
            resource_ref: "i-pending".into(),
            inverse_operation: "TerminateInstances".into(),
            payload: serde_json::json!({}),
        };

        // 1. Record pending
        log.record_pending(&pending).unwrap();
        // Ghost retry idempotency: recording identical pending again succeeds
        log.record_pending(&pending).unwrap();

        // Conflict: different content fails
        let mut different = pending.clone();
        different.inverse_operation = "StopInstances".into();
        assert!(matches!(
            log.record_pending(&different),
            Err(CompensationError::Conflict { .. })
        ));

        // 2. Resolve
        let handle = CompensationHandle {
            handle_id: "token_123".into(),
            adapter_id: "aws".into(),
            operation: "RunInstances".into(),
            resource_ref: "aws:123:ec2:instance/i-real".into(),
            inverse_operation: "TerminateInstances".into(),
            payload: serde_json::json!({ "InstanceId": "i-real" }),
            idempotency_token: "undo_token_999".into(),
        };
        log.resolve(handle.clone()).unwrap();

        // Already resolved: resolve or discard fails with NotPending
        assert!(matches!(
            log.resolve(handle),
            Err(CompensationError::NotPending { .. })
        ));
        assert!(matches!(
            log.discard("token_123"),
            Err(CompensationError::NotPending { .. })
        ));
    }
}
