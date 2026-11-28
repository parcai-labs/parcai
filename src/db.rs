//! The runtime database: a registry plus one append-only SQLite file per
//! filament (ADR-005, amended 2026-11-05).
//!
//! Grounded in ADR-005, ADR-006, Debt-005, Debt-010, and Debt-020:
//! - Filament file tables: `filaments`, `steps`, `step_attempts`, `compensations`,
//!   `filament_controls`. Registry tables: `filaments`, `action_index`.
//! - Triggers enforce immutability: forbid `DELETE`, forbid attempt updates,
//!   and restrict status updates to `PENDING -> UNKNOWN | COMMITTED | FAILED`
//!   and `UNKNOWN -> COMMITTED | FAILED`.
//! - Partial unique index on `idempotency_token` (excluding `BLOCKED` rows).
//! - Partial unique index on `(credential_id, action_hash)` for `PENDING` allowed rows,
//!   rejecting concurrent identical mutations in Enforcing mode.
//! - Implements [`crate::compensation::CompensationLog`] for durable crash-safe compensations.

use std::cell::{Ref, RefCell};
use std::collections::BTreeMap;
use std::fmt;
use std::path::{Path, PathBuf};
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
    /// The attempt ended and Parcai cannot say whether the write landed.
    Unknown,
    Committed,
    Failed,
    Blocked,
}

impl StepStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Pending => "PENDING",
            Self::Unknown => "UNKNOWN",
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
            "UNKNOWN" => Ok(Self::Unknown),
            "COMMITTED" => Ok(Self::Committed),
            "FAILED" => Ok(Self::Failed),
            "BLOCKED" => Ok(Self::Blocked),
            _ => Err("invalid step status"),
        }
    }
}

/// The operator's conclusion for one Unknown step (`parcai resolve`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OperatorResolution {
    Committed,
    Failed,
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

    /// PENDING -> UNKNOWN. The in-memory stack has no step row.
    fn mark_unknown(
        &self,
        filament_id: FilamentId,
        step_id: StepId,
    ) -> Result<(), crate::adapter::AdapterError> {
        let _ = (filament_id, step_id);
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

fn step_log_adapter_error(err: DbError) -> crate::adapter::AdapterError {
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

    fn mark_unknown(
        &self,
        filament_id: FilamentId,
        step_id: StepId,
    ) -> Result<(), crate::adapter::AdapterError> {
        self.mark_step_unknown(filament_id, step_id)
            .map_err(step_log_adapter_error)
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

/// A read-only call, stored apart from steps (owner 2026-11-09).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObservationRecord {
    pub filament_id: FilamentId,
    pub seq: u64,
    pub after_step_id: u64,
    pub tool_name: String,
    pub args_json: String,
    pub status: String,
    pub latency_ms: i64,
    pub result_sha256: String,
    pub result_bytes: i64,
}

/// One read stub to append. The sequence is assigned by the database.
pub struct ObservationInsert<'a> {
    pub filament_id: FilamentId,
    pub after_step_id: u64,
    pub tool_name: &'a str,
    pub args_json: &'a str,
    pub status: &'a str,
    pub latency_ms: i64,
    pub result_sha256: &'a str,
    pub result_bytes: i64,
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

/// One row of `parcai filaments`. Lease fields are not included.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FilamentSummary {
    pub filament_id: String,
    pub created_at: i64,
    pub last_active_at: i64,
    pub resolved: i64,
    pub compensated: i64,
    pub irreversible: i64,
    /// `IDLE` or `UNWINDING`, from the filament's own file.
    pub state: String,
}

impl ParcaiDb {
    /// The `PARCAI_DB` path this log was opened with. In-memory logs have none.
    pub fn database_path(&self) -> Option<&std::path::Path> {
        self.database.as_deref()
    }
}

/// What `parcai unwind <filament_id> --abort` found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AbortOutcome {
    NoSuchFilament,
    NotUnwinding,
    /// The running walk stops after the step in flight.
    Requested,
    /// The filament said `UNWINDING` but no walk was running. It is `IDLE` now.
    ResetDeadWalk,
}

/// Held by a running walk. The OS releases the lock when the holder exits,
/// however it exits, so a lock that can be taken means no walk is alive.
/// An in-memory step log has no lock file and is never shared across processes.
pub struct WalkLock(#[allow(dead_code)] Option<std::fs::File>);

/// `filaments/<filament_id>.walk.lock` beside the filament file.
pub fn walk_lock_file(database: &Path, filament_id: FilamentId) -> PathBuf {
    filament_file(database, filament_id).with_extension("walk.lock")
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
pub enum DbError {
    Sqlite(rusqlite::Error),
    Json(serde_json::Error),
    StepNotFound {
        filament_id: FilamentId,
        step_id: StepId,
    },
    /// `resolve` was asked to change a step that is no longer PENDING.
    StepSettled {
        filament_id: FilamentId,
        step_id: StepId,
        status: String,
    },
    ConcurrentInFlight {
        credential_id: String,
        action_hash: String,
    },
    InvalidData(String),
}

impl fmt::Display for DbError {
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
            Self::StepSettled {
                filament_id,
                step_id,
                status,
            } => {
                write!(
                    f,
                    "step {} on filament {filament_id} is {status}; resolve only closes an UNKNOWN step",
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
            Self::InvalidData(msg) => write!(f, "invalid database data: {msg}"),
        }
    }
}

impl std::error::Error for DbError {}

impl From<rusqlite::Error> for DbError {
    fn from(err: rusqlite::Error) -> Self {
        Self::Sqlite(err)
    }
}

impl From<serde_json::Error> for DbError {
    fn from(err: serde_json::Error) -> Self {
        Self::Json(err)
    }
}

/// `PRAGMA user_version` of a registry in the per-filament layout. A file
/// with tables and another version is the old single-file layout.
const LAYOUT_VERSION: i64 = 2;

/// The runtime database: a registry at `PARCAI_DB` plus one SQLite file per
/// filament at `filaments/<filament_id>.db` beside it (ADR-005 as amended
/// 2026-11-05).
///
/// The registry holds the filament list, labels, and `action_index`, the
/// cross-filament duplicate and in-flight index. Each filament file holds that
/// filament's steps, attempts, compensations, and controls, and is the source
/// of truth: the index is written first so it claims the in-flight slot, and
/// is repaired from the files on open. A walk over one filament opens only
/// that filament's file.
pub struct ParcaiDb {
    conn: Connection,
    database: Option<PathBuf>,
    readonly: bool,
    files: RefCell<BTreeMap<FilamentId, Connection>>,
}

/// Where a filament's own file lives for the registry at `database`.
pub fn filament_file(database: &Path, filament_id: FilamentId) -> PathBuf {
    database
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .join("filaments")
        .join(format!("{filament_id}.db"))
}

impl ParcaiDb {
    /// Open an existing registry without creating tables.
    pub fn open_readonly(path: impl AsRef<Path>) -> Result<Self, DbError> {
        let path = path.as_ref();
        let conn = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        refuse_old_layout(&conn, path)?;
        Ok(Self {
            conn,
            database: Some(path.to_path_buf()),
            readonly: true,
            files: RefCell::new(BTreeMap::new()),
        })
    }

    /// Every filament, oldest first, with compensation counts.
    pub fn list_filaments(&self) -> Result<Vec<FilamentSummary>, DbError> {
        let mut stmt = self.conn.prepare(
            "SELECT filament_id, created_at, last_active_at FROM filaments ORDER BY created_at, rowid",
        )?;
        let rows = stmt
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        let mut out = Vec::new();
        for (filament_id, created_at, last_active_at) in rows {
            let id = parse_filament_id(&filament_id)?;
            let state = self.state(id)?;
            let file = self.file(id)?;
            let (resolved, compensated, irreversible) = file.query_row(
                r#"
                SELECT COALESCE(SUM(status = 'RESOLVED'), 0),
                       COALESCE(SUM(status = 'COMPENSATED'), 0),
                       COALESCE(SUM(status = 'IRREVERSIBLE'), 0)
                FROM compensations
                "#,
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )?;
            out.push(FilamentSummary {
                filament_id,
                created_at,
                last_active_at,
                resolved,
                compensated,
                irreversible,
                state,
            });
        }
        Ok(out)
    }

    /// Move the filament from `IDLE` to `UNWINDING` in its own file. Returns
    /// false if it is already `UNWINDING`, including from another process.
    pub fn begin_unwind(&self, filament_id: FilamentId) -> Result<bool, DbError> {
        let file = self.file(filament_id)?;
        let now = now_secs();
        file.execute(
            "INSERT OR IGNORE INTO filament_state (filament_id, state, updated_at) VALUES (?1, 'IDLE', ?2)",
            params![filament_id.to_string(), now],
        )?;
        let changed = file.execute(
            "UPDATE filament_state SET state = 'UNWINDING', updated_at = ?2 WHERE filament_id = ?1 AND state = 'IDLE'",
            params![filament_id.to_string(), now],
        )?;
        if changed == 1 {
            file.execute(
                "INSERT OR REPLACE INTO unwind_walk (filament_id, started_at, abort_requested_at) VALUES (?1, ?2, NULL)",
                params![filament_id.to_string(), now],
            )?;
        }
        Ok(changed == 1)
    }

    /// Return the filament to `IDLE` after a walk finishes or is aborted.
    pub fn finish_unwind(&self, filament_id: FilamentId) -> Result<(), DbError> {
        let file = self.file(filament_id)?;
        file.execute(
            "UPDATE filament_state SET state = 'IDLE', updated_at = ?2 WHERE filament_id = ?1",
            params![filament_id.to_string(), now_secs()],
        )?;
        file.execute(
            "DELETE FROM unwind_walk WHERE filament_id = ?1",
            params![filament_id.to_string()],
        )?;
        Ok(())
    }

    /// A walk that failed: no walk is running, and the filament stays `UNWINDING`.
    pub fn abandon_walk(&self, filament_id: FilamentId) -> Result<(), DbError> {
        self.file(filament_id)?.execute(
            "DELETE FROM unwind_walk WHERE filament_id = ?1",
            params![filament_id.to_string()],
        )?;
        Ok(())
    }

    /// Whether `parcai unwind --abort` asked the running walk to stop.
    pub fn abort_requested(&self, filament_id: FilamentId) -> Result<bool, DbError> {
        let requested: Option<Option<i64>> = self
            .file(filament_id)?
            .query_row(
                "SELECT abort_requested_at FROM unwind_walk WHERE filament_id = ?1",
                params![filament_id.to_string()],
                |row| row.get(0),
            )
            .optional()?;
        Ok(matches!(requested, Some(Some(_))))
    }

    /// Ask the running walk to stop after the step in flight. A filament left
    /// `UNWINDING` with no live walk is moved to `IDLE` here instead.
    pub fn request_abort(&self, filament_id: FilamentId) -> Result<AbortOutcome, DbError> {
        if !self.filament_exists(filament_id)? {
            return Ok(AbortOutcome::NoSuchFilament);
        }
        if !self.is_unwinding(filament_id)? {
            return Ok(AbortOutcome::NotUnwinding);
        }
        match self.lock_walk(filament_id)? {
            None => {
                self.file(filament_id)?.execute(
                    "INSERT INTO unwind_walk (filament_id, started_at, abort_requested_at) VALUES (?1, ?2, ?2)
                     ON CONFLICT(filament_id) DO UPDATE SET abort_requested_at = excluded.abort_requested_at",
                    params![filament_id.to_string(), now_secs()],
                )?;
                Ok(AbortOutcome::Requested)
            }
            Some(_dead) => {
                self.finish_unwind(filament_id)?;
                Ok(AbortOutcome::ResetDeadWalk)
            }
        }
    }

    /// Take this filament's walk lock without waiting. `None` means a live
    /// walk holds it. Take it before `begin_unwind` and hold it for the walk.
    pub fn lock_walk(&self, filament_id: FilamentId) -> Result<Option<WalkLock>, DbError> {
        let Some(database) = &self.database else {
            return Ok(Some(WalkLock(None)));
        };
        let path = walk_lock_file(database, filament_id);
        let io =
            |error: std::io::Error| DbError::InvalidData(format!("{}: {error}", path.display()));
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir).map_err(io)?;
        }
        let file = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(&path)
            .map_err(io)?;
        match file.try_lock() {
            Ok(()) => Ok(Some(WalkLock(Some(file)))),
            Err(std::fs::TryLockError::WouldBlock) => Ok(None),
            Err(std::fs::TryLockError::Error(error)) => Err(io(error)),
        }
    }

    pub fn is_unwinding(&self, filament_id: FilamentId) -> Result<bool, DbError> {
        Ok(self.state(filament_id)? == "UNWINDING")
    }

    fn state(&self, filament_id: FilamentId) -> Result<String, DbError> {
        let state: Option<String> = self
            .file(filament_id)?
            .query_row(
                "SELECT state FROM filament_state WHERE filament_id = ?1",
                params![filament_id.to_string()],
                |row| row.get(0),
            )
            .optional()?;
        Ok(state.unwrap_or_else(|| "IDLE".into()))
    }

    /// Open or create the registry at `path` in WAL mode. Filament files go
    /// in `filaments/` beside it.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, DbError> {
        let path = path.as_ref();
        let conn = Connection::open(path)?;
        refuse_old_layout(&conn, path)?;
        Self::init(conn, Some(path.to_path_buf()))
    }

    /// Open an in-memory registry and in-memory filament files for tests.
    pub fn in_memory() -> Result<Self, DbError> {
        Self::init(Connection::open_in_memory()?, None)
    }

    fn init(conn: Connection, database: Option<PathBuf>) -> Result<Self, DbError> {
        configure(&conn)?;
        create_schema(&conn)?;
        create_registry_schema(&conn)?;
        conn.pragma_update(None, "user_version", LAYOUT_VERSION)?;
        let db = Self {
            conn,
            database,
            readonly: false,
            files: RefCell::new(BTreeMap::new()),
        };
        db.repair_index()?;
        Ok(db)
    }

    /// The connection to this filament's own file, opened on first use. A
    /// writable database creates the file only for a registered filament.
    fn file(&self, filament_id: FilamentId) -> Result<Ref<'_, Connection>, DbError> {
        if !self.files.borrow().contains_key(&filament_id) {
            let conn = match &self.database {
                None => {
                    self.require_registered(filament_id)?;
                    Connection::open_in_memory()?
                }
                Some(database) => {
                    let path = filament_file(database, filament_id);
                    if self.readonly {
                        Connection::open_with_flags(
                            &path,
                            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
                        )?
                    } else {
                        if !path.exists() {
                            self.require_registered(filament_id)?;
                        }
                        if let Some(dir) = path.parent() {
                            std::fs::create_dir_all(dir).map_err(|error| {
                                DbError::InvalidData(format!("{}: {error}", dir.display()))
                            })?;
                        }
                        Connection::open(&path)?
                    }
                }
            };
            if !self.readonly {
                configure(&conn)?;
                create_schema(&conn)?;
            }
            self.files.borrow_mut().insert(filament_id, conn);
        }
        Ok(Ref::map(self.files.borrow(), |files| &files[&filament_id]))
    }

    fn require_registered(&self, filament_id: FilamentId) -> Result<(), DbError> {
        if self.filament_exists(filament_id)? {
            Ok(())
        } else {
            Err(DbError::InvalidData(format!(
                "filament {filament_id} is not registered"
            )))
        }
    }

    /// The filament whose step carries this idempotency token, if any. A
    /// compensation with no step (dispatch without a step) stays in the registry.
    fn filament_for_token(&self, token: &str) -> Result<Option<FilamentId>, DbError> {
        let found: Option<String> = self
            .conn
            .query_row(
                "SELECT filament_id FROM action_index WHERE idempotency_token = ?1 AND status != 'BLOCKED' LIMIT 1",
                params![token],
                |row| row.get(0),
            )
            .optional()?;
        found.map(|id| parse_filament_id(&id)).transpose()
    }

    /// Run `body` on the file that holds this token's compensation row.
    fn with_token_file<T>(
        &self,
        token: &str,
        body: impl FnOnce(&Connection) -> T,
    ) -> Result<T, DbError> {
        match self.filament_for_token(token)? {
            Some(filament_id) => {
                let file = self.file(filament_id)?;
                Ok(body(&file))
            }
            None => Ok(body(&self.conn)),
        }
    }

    /// Make PENDING index rows match their filament files after a crash
    /// between the two writes. A step missing from its file drops its row.
    fn repair_index(&self) -> Result<(), DbError> {
        let pending: Vec<(String, u64)> = {
            let mut stmt = self.conn.prepare(
                "SELECT filament_id, step_id FROM action_index WHERE status = 'PENDING'",
            )?;
            let rows = stmt
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
                .collect::<Result<Vec<_>, _>>()?;
            rows
        };
        for (filament, step_id) in pending {
            let filament_id = parse_filament_id(&filament)?;
            let on_disk = match &self.database {
                Some(database) => filament_file(database, filament_id).exists(),
                None => true,
            };
            let status: Option<String> = if on_disk {
                self.file(filament_id)?
                    .query_row(
                        "SELECT status FROM steps WHERE filament_id = ?1 AND step_id = ?2",
                        params![filament, step_id],
                        |row| row.get(0),
                    )
                    .optional()?
            } else {
                None
            };
            match status {
                None => {
                    self.conn.execute(
                        "DELETE FROM action_index WHERE filament_id = ?1 AND step_id = ?2",
                        params![filament, step_id],
                    )?;
                }
                Some(status) if status != "PENDING" => {
                    self.conn.execute(
                        "UPDATE action_index SET status = ?1 WHERE filament_id = ?2 AND step_id = ?3",
                        params![status, filament, step_id],
                    )?;
                }
                Some(_) => {}
            }
        }
        Ok(())
    }

    fn index_status(
        &self,
        filament_id: FilamentId,
        step_id: StepId,
        status: &str,
    ) -> Result<(), DbError> {
        self.conn.execute(
            "UPDATE action_index SET status = ?1 WHERE filament_id = ?2 AND step_id = ?3",
            params![status, filament_id.to_string(), step_id.get()],
        )?;
        Ok(())
    }
}

/// WAL configuration per ADR-005 and the Debt-021 overhead targets.
fn configure(conn: &Connection) -> Result<(), DbError> {
    conn.pragma_update(None, "journal_mode", "WAL")?;
    conn.pragma_update(None, "synchronous", "NORMAL")?;
    conn.pragma_update(None, "foreign_keys", "ON")?;
    conn.pragma_update(None, "busy_timeout", 5000)?;
    Ok(())
}

/// No migration from the single-file layout (owner 2026-11-06).
fn refuse_old_layout(conn: &Connection, path: &Path) -> Result<(), DbError> {
    let version: i64 = conn.query_row("PRAGMA user_version", [], |row| row.get(0))?;
    let tables: i64 = conn.query_row(
        "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name IN ('filaments', 'steps', 'runs')",
        [],
        |row| row.get(0),
    )?;
    if tables > 0 && version != LAYOUT_VERSION {
        return Err(DbError::InvalidData(format!(
            "{} uses the old single-file layout; move it aside and start a new PARCAI_DB",
            path.display()
        )));
    }
    Ok(())
}

/// The cross-filament index. A cache of the filament files' `steps` rows.
fn create_registry_schema(conn: &Connection) -> Result<(), DbError> {
    conn.execute_batch(
        r#"
        CREATE TABLE IF NOT EXISTS action_index (
            credential_id TEXT NOT NULL,
            action_hash TEXT NOT NULL,
            filament_id TEXT NOT NULL,
            step_id INTEGER NOT NULL,
            idempotency_token TEXT NOT NULL,
            status TEXT NOT NULL,
            policy_outcome TEXT NOT NULL,
            created_at INTEGER NOT NULL,
            PRIMARY KEY (filament_id, step_id)
        );

        -- Rejects concurrent identical mutations across filaments in Enforcing
        -- mode. Observe-Only rows are excluded so they never block (Debt-020).
        CREATE UNIQUE INDEX IF NOT EXISTS idx_action_index_inflight
            ON action_index (credential_id, action_hash)
            WHERE status = 'PENDING' AND policy_outcome = 'allowed';

        CREATE INDEX IF NOT EXISTS idx_action_index_window
            ON action_index (credential_id, action_hash, created_at);

        CREATE INDEX IF NOT EXISTS idx_action_index_token
            ON action_index (idempotency_token);
        "#,
    )?;
    Ok(())
}

/// Tables shared by the registry and every filament file. In the registry
/// only `filaments` (and step-less compensations) carry rows.
fn create_schema(conn: &Connection) -> Result<(), DbError> {
    conn.execute_batch(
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

            DROP TRIGGER IF EXISTS forbid_step_revert;
            CREATE TRIGGER forbid_step_revert
            BEFORE UPDATE OF status ON steps
            WHEN NOT (
                (OLD.status = 'PENDING' AND NEW.status IN ('UNKNOWN', 'COMMITTED', 'FAILED'))
                OR (OLD.status = 'UNKNOWN' AND NEW.status IN ('COMMITTED', 'FAILED'))
            )
            BEGIN
                SELECT RAISE(ABORT, 'step status can leave PENDING for UNKNOWN, COMMITTED, or FAILED, and UNKNOWN only for COMMITTED or FAILED');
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

            -- Read-only calls. Not steps, so unwind indexes stay write-only
            -- (owner 2026-11-09). seq is per filament; after_step_id is the
            -- last committed step before the read (0 if none).
            CREATE TABLE IF NOT EXISTS observations (
                filament_id TEXT NOT NULL,
                seq INTEGER NOT NULL,
                after_step_id INTEGER NOT NULL,
                tool_name TEXT NOT NULL,
                args_json TEXT NOT NULL,
                status TEXT NOT NULL,
                latency_ms INTEGER NOT NULL,
                result_sha256 TEXT NOT NULL,
                result_bytes INTEGER NOT NULL,
                created_at INTEGER NOT NULL,
                PRIMARY KEY (filament_id, seq),
                FOREIGN KEY (filament_id) REFERENCES filaments(filament_id)
            );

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

            CREATE TABLE IF NOT EXISTS filament_state (
                filament_id TEXT PRIMARY KEY REFERENCES filaments(filament_id),
                state TEXT NOT NULL CHECK (state IN ('IDLE', 'UNWINDING')),
                updated_at INTEGER NOT NULL
            );

            -- The walk that is running, if any. Removed when the walk ends,
            -- including when it fails. `abort_requested_at` is set by
            -- `parcai unwind --abort` and read between steps. Whether the walk
            -- is alive is the walk lock file, not this row.
            CREATE TABLE IF NOT EXISTS unwind_walk (
                filament_id TEXT PRIMARY KEY REFERENCES filaments(filament_id),
                started_at INTEGER NOT NULL,
                abort_requested_at INTEGER
            );
            "#,
        )?;
    Ok(())
}

impl ParcaiDb {
    /// Record or touch a filament (Debt-012) in the registry and in its own file.
    pub fn ensure_filament(
        &self,
        filament_id: FilamentId,
        credential_id: &str,
        filament_handle_hash: Option<&str>,
        agent_id_label: Option<&str>,
    ) -> Result<(), DbError> {
        let now = now_secs();
        let upsert = r#"
            INSERT INTO filaments (filament_id, credential_id, filament_handle_hash, agent_id_label, created_at, last_active_at)
            VALUES (?1, ?2, ?3, ?4, ?5, ?5)
            ON CONFLICT(filament_id) DO UPDATE SET last_active_at = excluded.last_active_at;
            "#;
        let id = filament_id.to_string();
        self.conn.execute(
            upsert,
            params![id, credential_id, filament_handle_hash, agent_id_label, now],
        )?;
        let file = self.file(filament_id)?;
        file.execute(
            upsert,
            params![id, credential_id, filament_handle_hash, agent_id_label, now],
        )?;
        file.execute(
            "INSERT OR IGNORE INTO filament_state (filament_id, state, updated_at) VALUES (?1, 'IDLE', ?2)",
            params![id, now],
        )?;
        Ok(())
    }

    /// Whether the runtime has issued this filament.
    pub fn filament_exists(&self, filament_id: FilamentId) -> Result<bool, DbError> {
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
    pub fn filament_for_label(&self, label: &str) -> Result<Option<FilamentId>, DbError> {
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
    pub fn record_sever(&self, filament_id: FilamentId) -> Result<(), DbError> {
        self.file(filament_id)?.execute(
            "INSERT INTO filament_controls (filament_id, kind, created_at) VALUES (?1, 'sever', ?2)",
            params![filament_id.to_string(), now_secs()],
        )?;
        Ok(())
    }

    /// Whether the newest control row for this filament is a sever.
    pub fn is_severed(&self, filament_id: FilamentId) -> Result<bool, DbError> {
        let kind: Option<String> = self
            .file(filament_id)?
            .query_row(
                "SELECT kind FROM filament_controls WHERE filament_id = ?1 ORDER BY control_id DESC LIMIT 1",
                params![filament_id.to_string()],
                |row| row.get(0),
            )
            .optional()?;
        Ok(kind.as_deref() == Some("sever"))
    }

    /// Append a read-only stub. The sequence is the next one in this filament.
    pub fn record_observation(&self, row: ObservationInsert<'_>) -> Result<u64, DbError> {
        let file = self.file(row.filament_id)?;
        let last: Option<i64> = file.query_row(
            "SELECT MAX(seq) FROM observations WHERE filament_id = ?1",
            params![row.filament_id.to_string()],
            |row| row.get(0),
        )?;
        let seq = last.unwrap_or(0) as u64 + 1;
        file.execute(
            r#"
            INSERT INTO observations (
                filament_id, seq, after_step_id, tool_name, args_json, status,
                latency_ms, result_sha256, result_bytes, created_at
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10);
            "#,
            params![
                row.filament_id.to_string(),
                seq as i64,
                row.after_step_id as i64,
                row.tool_name,
                row.args_json,
                row.status,
                row.latency_ms,
                row.result_sha256,
                row.result_bytes,
                now_secs(),
            ],
        )?;
        Ok(seq)
    }

    /// Every read stub, oldest sequence first.
    pub fn dump_observations(&self) -> Result<Vec<ObservationRecord>, DbError> {
        let mut out = Vec::new();
        for filament_id in self.filament_ids()? {
            let file = self.file(filament_id)?;
            let mut stmt = file.prepare(
                r#"
                SELECT filament_id, seq, after_step_id, tool_name, args_json, status,
                       latency_ms, result_sha256, result_bytes
                FROM observations;
                "#,
            )?;
            for row in stmt.query_map([], row_to_observation)? {
                out.push(row?);
            }
        }
        out.sort_by_key(|row| (row.filament_id.to_string(), row.seq));
        Ok(out)
    }

    /// Highest step id recorded for this filament, or 0 before its first step.
    pub fn last_step(&self, filament_id: FilamentId) -> Result<u64, DbError> {
        let last: Option<i64> = self.file(filament_id)?.query_row(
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
    ) -> Result<Option<DuplicateMatch>, DbError> {
        let cutoff = now_secs().saturating_sub(window.as_secs() as i64);

        let found = self
            .conn
            .query_row(
                r#"
                SELECT filament_id, step_id, idempotency_token, status
                FROM action_index
                WHERE credential_id = ?1
                  AND action_hash = ?2
                  AND status IN ('COMMITTED', 'PENDING')
                  AND policy_outcome = 'allowed'
                  AND created_at >= ?3
                ORDER BY created_at DESC
                LIMIT 1;
                "#,
                params![credential_id, action_hash, cutoff],
                |row| {
                    let filament_id_str: String = row.get(0)?;
                    let step_id_val: u64 = row.get(1)?;
                    let token: String = row.get(2)?;
                    let status: String = row.get(3)?;
                    Ok((filament_id_str, step_id_val, token, status))
                },
            )
            .optional()?;

        match found {
            None => Ok(None),
            Some((filament_id_str, step_id_val, token, status)) => {
                let filament_id = parse_filament_id(&filament_id_str)?;
                let step_id = StepId::new(step_id_val)
                    .ok_or_else(|| DbError::InvalidData("step_id is 0".into()))?;

                if status == "COMMITTED" {
                    let output_json: Option<String> = self.file(filament_id)?.query_row(
                        "SELECT output_json FROM steps WHERE filament_id = ?1 AND step_id = ?2",
                        params![filament_id_str, step_id_val],
                        |row| row.get(0),
                    )?;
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
    /// already in flight, this returns [`DbError::ConcurrentInFlight`].
    pub fn record_pending_step(
        &self,
        step: StepInsert<'_>,
        policy_outcome: PolicyOutcome,
    ) -> Result<(), DbError> {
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
        let in_flight = |res: rusqlite::Result<usize>| match res {
            Ok(_) => Ok(()),
            Err(rusqlite::Error::SqliteFailure(err, Some(ref msg)))
                if err.code == ErrorCode::ConstraintViolation
                    && (msg.contains("idx_steps_inflight_action_hash")
                        || msg.contains("idx_action_index_inflight")
                        || (msg.contains(".credential_id") && msg.contains(".action_hash"))) =>
            {
                Err(DbError::ConcurrentInFlight {
                    credential_id: credential_id.to_string(),
                    action_hash: action_hash.to_string(),
                })
            }
            Err(e) => Err(DbError::Sqlite(e)),
        };
        let file = self.file(filament_id)?;
        // The index row claims the cross-filament in-flight slot before the
        // filament file is written.
        in_flight(self.conn.execute(
            r#"
            INSERT INTO action_index (credential_id, action_hash, filament_id, step_id, idempotency_token, status, policy_outcome, created_at)
            VALUES (?1, ?2, ?3, ?4, ?5, 'PENDING', ?6, ?7);
            "#,
            params![
                credential_id,
                action_hash,
                filament_id.to_string(),
                step_id.get(),
                idempotency_token,
                policy_outcome.as_str(),
                now,
            ],
        ))?;
        let res = file.execute(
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
        let written = in_flight(res);
        if written.is_err() {
            self.conn.execute(
                "DELETE FROM action_index WHERE filament_id = ?1 AND step_id = ?2 AND status = 'PENDING'",
                params![filament_id.to_string(), step_id.get()],
            )?;
        }
        written
    }

    /// Record an action blocked before dispatch (e.g., destructive or uncompensated call in Enforcing mode).
    ///
    /// Logged as `BLOCKED` with `policy_outcome = 'blocked'`.
    /// Excluded from duplicate matching and token unique constraints (Debt-010).
    pub fn record_blocked_step(&self, step: StepInsert<'_>) -> Result<(), DbError> {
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
            INSERT INTO action_index (credential_id, action_hash, filament_id, step_id, idempotency_token, status, policy_outcome, created_at)
            VALUES (?1, ?2, ?3, ?4, ?5, 'BLOCKED', 'blocked', ?6);
            "#,
            params![
                credential_id,
                action_hash,
                filament_id.to_string(),
                step_id.get(),
                idempotency_token,
                now,
            ],
        )?;
        self.file(filament_id)?.execute(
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
    ) -> Result<(), DbError> {
        let now = now_secs();
        let json_str = serde_json::to_string(output)?;
        let count = self.file(filament_id)?.execute(
            r#"
            UPDATE steps
            SET status = 'COMMITTED', output_json = ?1, resolved_at = ?2
            WHERE filament_id = ?3 AND step_id = ?4 AND status = 'PENDING';
            "#,
            params![json_str, now, filament_id.to_string(), step_id.get()],
        )?;

        if count == 0 {
            return Err(DbError::StepNotFound {
                filament_id,
                step_id,
            });
        }
        self.index_status(filament_id, step_id, "COMMITTED")
    }

    /// Transition a `PENDING` step to `FAILED`.
    pub fn fail_step(
        &self,
        filament_id: FilamentId,
        step_id: StepId,
        error_detail: &str,
    ) -> Result<(), DbError> {
        let now = now_secs();
        let payload = serde_json::json!({ "error": error_detail });
        let json_str = serde_json::to_string(&payload)?;
        let count = self.file(filament_id)?.execute(
            r#"
            UPDATE steps
            SET status = 'FAILED', output_json = ?1, resolved_at = ?2
            WHERE filament_id = ?3 AND step_id = ?4 AND status = 'PENDING';
            "#,
            params![json_str, now, filament_id.to_string(), step_id.get()],
        )?;

        if count == 0 {
            return Err(DbError::StepNotFound {
                filament_id,
                step_id,
            });
        }
        self.index_status(filament_id, step_id, "FAILED")
    }

    /// Step ids still PENDING on this filament, oldest first. The CLI calls
    /// these Unknown: the call's outcome has not been recorded.
    pub fn pending_step_ids(&self, filament_id: FilamentId) -> Result<Vec<u64>, DbError> {
        if !self.filament_exists(filament_id)? {
            return Ok(Vec::new());
        }
        let file = self.file(filament_id)?;
        let mut stmt = file.prepare(
            "SELECT step_id FROM steps WHERE filament_id = ?1 AND status = 'PENDING' ORDER BY step_id",
        )?;
        let rows = stmt.query_map(params![filament_id.to_string()], |row| row.get::<_, i64>(0))?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row? as u64);
        }
        Ok(out)
    }

    /// Move every in-flight step on this filament to UNKNOWN. Returns those
    /// step ids, oldest first. A late `dispatch` finish no longer matches them.
    pub fn mark_pending_unknown(&self, filament_id: FilamentId) -> Result<Vec<u64>, DbError> {
        let ids = self.pending_step_ids(filament_id)?;
        for step in &ids {
            let Some(step_id) = StepId::new(*step) else {
                continue;
            };
            self.mark_step_unknown(filament_id, step_id)?;
        }
        Ok(ids)
    }

    /// PENDING -> UNKNOWN. The attempt is over and the write may or may not
    /// have landed. Compensation stays pending for a later resolve.
    pub fn mark_step_unknown(
        &self,
        filament_id: FilamentId,
        step_id: StepId,
    ) -> Result<(), DbError> {
        let count = self.file(filament_id)?.execute(
            "UPDATE steps SET status = 'UNKNOWN' WHERE filament_id = ?1 AND step_id = ?2 AND status = 'PENDING'",
            params![filament_id.to_string(), step_id.get()],
        )?;
        if count == 0 {
            return Err(DbError::StepNotFound {
                filament_id,
                step_id,
            });
        }
        self.index_status(filament_id, step_id, "UNKNOWN")
    }

    /// Close an UNKNOWN step after a probe. Does not touch the compensation
    /// row: the caller records the undo, the Pivot, or the discard.
    pub fn close_unknown(
        &self,
        filament_id: FilamentId,
        step_id: StepId,
        outcome: OperatorResolution,
        output: &Value,
    ) -> Result<(), DbError> {
        let status = match outcome {
            OperatorResolution::Committed => "COMMITTED",
            OperatorResolution::Failed => "FAILED",
        };
        let now = now_secs();
        let json_str = serde_json::to_string(output)?;
        let count = self.file(filament_id)?.execute(
            "UPDATE steps SET status = ?1, output_json = ?2, resolved_at = ?3
             WHERE filament_id = ?4 AND step_id = ?5 AND status = 'UNKNOWN'",
            params![
                status,
                json_str,
                now,
                filament_id.to_string(),
                step_id.get()
            ],
        )?;
        if count == 0 {
            return Err(DbError::StepNotFound {
                filament_id,
                step_id,
            });
        }
        self.index_status(filament_id, step_id, status)
    }

    /// Operator conclusion for one Unknown step. Only an UNKNOWN step moves,
    /// and only to COMMITTED or FAILED. A pending undo is discarded when the
    /// operator says the call did not land, and becomes undoable when they
    /// say it did.
    pub fn resolve_step(
        &self,
        filament_id: FilamentId,
        step_id: StepId,
        outcome: OperatorResolution,
    ) -> Result<(), DbError> {
        let status = self.step_status(filament_id, step_id)?;
        match status.as_deref() {
            None => {
                return Err(DbError::StepNotFound {
                    filament_id,
                    step_id,
                })
            }
            Some("UNKNOWN") => {}
            Some(status) => {
                return Err(DbError::StepSettled {
                    filament_id,
                    step_id,
                    status: status.to_string(),
                })
            }
        }
        let (status, output) = match outcome {
            OperatorResolution::Committed => (
                "COMMITTED",
                serde_json::json!({"resolved_by": "operator"}).to_string(),
            ),
            OperatorResolution::Failed => (
                "FAILED",
                serde_json::json!({"error": "operator resolved this step as not applied"})
                    .to_string(),
            ),
        };
        let now = now_secs();
        let count = self.file(filament_id)?.execute(
            "UPDATE steps SET status = ?1, output_json = ?2, resolved_at = ?3
             WHERE filament_id = ?4 AND step_id = ?5 AND status = 'UNKNOWN'",
            params![status, output, now, filament_id.to_string(), step_id.get()],
        )?;
        if count == 0 {
            return Err(DbError::StepNotFound {
                filament_id,
                step_id,
            });
        }
        self.index_status(filament_id, step_id, status)?;
        match outcome {
            OperatorResolution::Committed => {
                self.settle_compensation(filament_id, step_id, "RESOLVED")
            }
            OperatorResolution::Failed => {
                self.settle_compensation(filament_id, step_id, "DISCARDED")
            }
        }
    }

    fn step_status(
        &self,
        filament_id: FilamentId,
        step_id: StepId,
    ) -> Result<Option<String>, DbError> {
        if !self.filament_exists(filament_id)? {
            return Ok(None);
        }
        let file = self.file(filament_id)?;
        let status = file
            .query_row(
                "SELECT status FROM steps WHERE filament_id = ?1 AND step_id = ?2",
                params![filament_id.to_string(), step_id.get()],
                |row| row.get::<_, String>(0),
            )
            .optional()?;
        Ok(status)
    }

    /// Move a still-pending undo to `RESOLVED` or `DISCARDED`. A Pivot row is
    /// left alone: the operator did not ask to invent an inverse.
    fn settle_compensation(
        &self,
        filament_id: FilamentId,
        step_id: StepId,
        status: &str,
    ) -> Result<(), DbError> {
        let now = now_secs();
        let sql = if status == "RESOLVED" {
            "UPDATE compensations
             SET status = 'RESOLVED', handle_id = action_token,
                 undo_idempotency_token = 'undo-' || action_token, resolved_at = ?1
             WHERE filament_id = ?2 AND step_id = ?3 AND status = 'PENDING'"
        } else {
            "UPDATE compensations
             SET status = 'DISCARDED', resolved_at = ?1
             WHERE filament_id = ?2 AND step_id = ?3 AND status = 'PENDING'"
        };
        self.file(filament_id)?
            .execute(sql, params![now, filament_id.to_string(), step_id.get()])?;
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
    ) -> Result<i64, DbError> {
        let now = now_secs();
        let outcome_json = outcome.map(serde_json::to_string).transpose()?;
        let file = self.file(filament_id)?;
        file.execute(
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
        Ok(file.last_insert_rowid())
    }

    /// Retrieve one step record by (filament_id, step_id).
    pub fn get_step(
        &self,
        filament_id: FilamentId,
        step_id: StepId,
    ) -> Result<Option<StepRecord>, DbError> {
        let file = self.file(filament_id)?;
        let mut stmt = file.prepare(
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
    ) -> Result<Vec<StepAttemptRecord>, DbError> {
        let file = self.file(filament_id)?;
        let mut stmt = file.prepare(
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
                    Box::new(DbError::InvalidData("step_id is 0".into())),
                )
            })?;
            let kind = kind_str.parse::<AttemptKind>().map_err(|_| {
                rusqlite::Error::FromSqlConversionFailure(
                    3,
                    rusqlite::types::Type::Text,
                    Box::new(DbError::InvalidData("unknown kind".into())),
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
    pub fn dump_steps(&self) -> Result<Vec<StepRecord>, DbError> {
        let mut out = Vec::new();
        for filament_id in self.filament_ids()? {
            let file = self.file(filament_id)?;
            let mut stmt = file.prepare(
                r#"
                SELECT filament_id, step_id, credential_id, adapter_id, operation,
                       resource_urn, args_json, idempotency_token, action_hash,
                       hash_version, status, policy_outcome, policy_reason,
                       duplicate_of, created_at, resolved_at, output_json
                FROM steps;
                "#,
            )?;
            for row in stmt.query_map([], row_to_step_record)? {
                out.push(row?);
            }
        }
        out.sort_by_key(|step| (step.created_at, step.step_id.get()));
        Ok(out)
    }

    /// Compensation status for each step that has one. `COMPENSATED` means the
    /// undo has run. `RESOLVED` means it is saved and waiting.
    pub fn compensation_statuses(
        &self,
        filament_id: FilamentId,
    ) -> Result<BTreeMap<u64, String>, DbError> {
        let file = self.file(filament_id)?;
        let mut stmt =
            file.prepare("SELECT step_id, status FROM compensations WHERE step_id IS NOT NULL")?;
        let mut out = BTreeMap::new();
        let rows = stmt.query_map([], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
        })?;
        for row in rows {
            let (step_id, status) = row?;
            if step_id > 0 {
                out.insert(step_id as u64, status);
            }
        }
        Ok(out)
    }

    /// Aggregate summary of would-have-blocked steps for operator review before switching to Enforcing (Debt-020).
    pub fn would_have_blocked_report(&self) -> Result<Vec<WouldHaveBlockedSummary>, DbError> {
        let mut counts: BTreeMap<(String, String, String), i64> = BTreeMap::new();
        for filament_id in self.filament_ids()? {
            let file = self.file(filament_id)?;
            let mut stmt = file.prepare(
                r#"
                SELECT adapter_id, operation, COALESCE(policy_reason, 'unknown'), COUNT(*)
                FROM steps
                WHERE policy_outcome = 'would_have_blocked'
                GROUP BY adapter_id, operation, policy_reason;
                "#,
            )?;
            let rows = stmt.query_map([], |row| {
                Ok(((row.get(0)?, row.get(1)?, row.get(2)?), row.get(3)?))
            })?;
            for row in rows {
                let (key, count): ((String, String, String), i64) = row?;
                *counts.entry(key).or_insert(0) += count;
            }
        }
        let mut out: Vec<WouldHaveBlockedSummary> = counts
            .into_iter()
            .map(
                |((adapter_id, operation, reason), count)| WouldHaveBlockedSummary {
                    adapter_id,
                    operation,
                    reason,
                    count,
                },
            )
            .collect();
        out.sort_by_key(|summary| std::cmp::Reverse(summary.count));
        Ok(out)
    }

    /// Every registered filament, oldest first.
    fn filament_ids(&self) -> Result<Vec<FilamentId>, DbError> {
        let mut stmt = self
            .conn
            .prepare("SELECT filament_id FROM filaments ORDER BY created_at, rowid")?;
        let ids = stmt
            .query_map([], |row| row.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        ids.iter().map(|id| parse_filament_id(id)).collect()
    }

    /// Retrieve all resolved compensation handles for a filament (used by LIFO saga rollback).
    pub fn get_resolved_compensations(
        &self,
        filament_id: FilamentId,
        after_step_id: Option<StepId>,
    ) -> Result<Vec<CompensationHandle>, DbError> {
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

        let file = self.file(filament_id)?;
        let mut stmt = file.prepare(&query)?;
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
}

fn link_compensation_to_step(
    conn: &Connection,
    action_token: &str,
) -> Result<(), CompensationError> {
    conn.execute(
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

impl ParcaiDb {
    /// The undo ran. A later unwind skips this row.
    pub fn mark_compensated(&self, action_token: &str) -> Result<(), DbError> {
        let changed = self.with_token_file(action_token, |conn| {
            conn.execute(
                r#"
                UPDATE compensations
                SET status = 'COMPENSATED'
                WHERE action_token = ?1 AND status = 'RESOLVED'
                "#,
                params![action_token],
            )
        })??;
        if changed == 0 {
            return Err(DbError::InvalidData(format!(
                "compensation {action_token} was not resolved"
            )));
        }
        Ok(())
    }

    /// Compensations newer than `after_step_id`, newest step first, plus any
    /// PENDING step in that range. A PENDING step may or may not have landed,
    /// so the walk stops there instead of undoing older steps under it.
    /// `None` returns every such row in the filament.
    pub fn unwind_rows(
        &self,
        filament_id: FilamentId,
        after_step_id: Option<StepId>,
    ) -> Result<Vec<UnwindRow>, DbError> {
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
        let file = self.file(filament_id)?;
        let mut stmt = file.prepare(&query)?;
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
        drop(stmt);
        let mut pending_sql = String::from(
            "SELECT step_id, operation, status FROM steps WHERE filament_id = ?1 AND status IN ('PENDING', 'UNKNOWN')",
        );
        if after_step_id.is_some() {
            pending_sql.push_str(" AND step_id > ?2");
        }
        let mut pending_stmt = file.prepare(&pending_sql)?;
        let map_row = |row: &rusqlite::Row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
            ))
        };
        let open_rows: Vec<(i64, String, String)> = if let Some(step) = after_step_id {
            pending_stmt
                .query_map(params![run, step.get()], map_row)?
                .collect::<Result<Vec<_>, _>>()?
        } else {
            pending_stmt
                .query_map(params![run], map_row)?
                .collect::<Result<Vec<_>, _>>()?
        };
        let open_ids: std::collections::HashSet<u64> = open_rows
            .iter()
            .map(|(step_id, _, _)| *step_id as u64)
            .collect();
        out.retain(|row| !open_ids.contains(&row.step_id));
        for (step_id, operation, status) in open_rows {
            out.push(UnwindRow {
                step_id: step_id as u64,
                action_token: String::new(),
                status,
                operation,
                handle: None,
            });
        }
        out.sort_by_key(|row| std::cmp::Reverse(row.step_id));
        Ok(out)
    }

    /// The unwind passed this Pivot and did not invent an undo.
    pub fn mark_bypassed(&self, action_token: &str) -> Result<(), DbError> {
        let changed = self.with_token_file(action_token, |conn| {
            conn.execute(
                "UPDATE compensations SET bypassed_at = ?1 WHERE action_token = ?2 AND status = 'IRREVERSIBLE'",
                params![now_secs(), action_token],
            )
        })??;
        if changed == 0 {
            return Err(DbError::InvalidData(format!(
                "compensation {action_token} is not an irreversible row"
            )));
        }
        Ok(())
    }
}

// CompensationLog bodies, run on whichever file holds the token.

fn record_pending_on(
    conn: &Connection,
    pending: &PendingCompensation,
) -> Result<(), CompensationError> {
    let now = now_secs();
    let payload_json =
        serde_json::to_string(&pending.payload).map_err(|e| CompensationError::Conflict {
            action_token: format!("payload json error: {e}"),
        })?;

    // Check if row already exists
    let existing: Option<(String, String, String, String, String, String)> = conn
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
            conn.execute(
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
            link_compensation_to_step(conn, &pending.action_token)?;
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
                link_compensation_to_step(conn, &pending.action_token)?;
                Ok(())
            } else {
                Err(CompensationError::Conflict {
                    action_token: pending.action_token.clone(),
                })
            }
        }
    }
}

fn resolve_on(conn: &Connection, handle: CompensationHandle) -> Result<(), CompensationError> {
    let now = now_secs();
    let payload_json =
        serde_json::to_string(&handle.payload).map_err(|e| CompensationError::Unknown {
            action_token: format!("payload json error: {e}"),
        })?;

    let status: Option<String> = conn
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
            conn.execute(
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

fn discard_on(conn: &Connection, action_token: &str) -> Result<(), CompensationError> {
    let now = now_secs();
    let status: Option<String> = conn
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
            conn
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

fn retract_irreversible_on(conn: &Connection, action_token: &str) -> Result<(), CompensationError> {
    let now = now_secs();
    let changed = conn
        .execute(
            "UPDATE compensations SET status = 'DISCARDED', resolved_at = ?1
             WHERE action_token = ?2 AND status = 'IRREVERSIBLE'",
            params![now, action_token],
        )
        .map_err(|error| CompensationError::Unknown {
            action_token: format!("{error}"),
        })?;
    if changed > 0 {
        return Ok(());
    }
    let status: Option<String> = conn
        .query_row(
            "SELECT status FROM compensations WHERE action_token = ?1",
            params![action_token],
            |row| row.get(0),
        )
        .optional()
        .map_err(|error| CompensationError::Unknown {
            action_token: format!("{error}"),
        })?;
    match status.as_deref() {
        Some("DISCARDED") => Ok(()),
        Some(_) => Err(CompensationError::NotPending {
            action_token: action_token.to_string(),
        }),
        None => Err(CompensationError::Unknown {
            action_token: action_token.to_string(),
        }),
    }
}

fn record_irreversible_on(
    conn: &Connection,
    mark: &crate::compensation::IrreversibleCompensation,
) -> Result<(), CompensationError> {
    let now = now_secs();
    let existing: Option<String> = conn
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
            conn.execute(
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
            link_compensation_to_step(conn, &mark.action_token)?;
            Ok(())
        }
        Some(status) if status == "IRREVERSIBLE" => Ok(()),
        Some(_) => Err(CompensationError::Conflict {
            action_token: mark.action_token.clone(),
        }),
    }
}

/// The pending undo cannot be built. The same row becomes a Pivot.
fn settle_irreversible_on(
    conn: &Connection,
    mark: &crate::compensation::IrreversibleCompensation,
) -> Result<(), CompensationError> {
    let now = now_secs();
    let changed = conn
        .execute(
            r#"
            UPDATE compensations
            SET status = 'IRREVERSIBLE',
                inverse_operation = '',
                payload_json = '{}',
                resolved_at = ?1
            WHERE action_token = ?2 AND status = 'PENDING';
            "#,
            params![now, mark.action_token],
        )
        .map_err(|e| CompensationError::Conflict {
            action_token: format!("{e}"),
        })?;
    if changed == 1 {
        return Ok(());
    }
    let status: Option<String> = conn
        .query_row(
            "SELECT status FROM compensations WHERE action_token = ?1;",
            params![mark.action_token],
            |row| row.get(0),
        )
        .optional()
        .map_err(|e| CompensationError::Conflict {
            action_token: format!("db read error: {e}"),
        })?;
    match status {
        Some(status) if status == "IRREVERSIBLE" => Ok(()),
        Some(_) => Err(CompensationError::Conflict {
            action_token: mark.action_token.clone(),
        }),
        None => Err(CompensationError::Unknown {
            action_token: mark.action_token.clone(),
        }),
    }
}

impl CompensationLog for ParcaiDb {
    fn record_pending(&mut self, pending: &PendingCompensation) -> Result<(), CompensationError> {
        self.on_token(&pending.action_token, |conn| {
            record_pending_on(conn, pending)
        })
    }

    fn resolve(&mut self, handle: CompensationHandle) -> Result<(), CompensationError> {
        let token = handle.handle_id.clone();
        self.on_token(&token, |conn| resolve_on(conn, handle))
    }

    fn discard(&mut self, action_token: &str) -> Result<(), CompensationError> {
        self.on_token(action_token, |conn| discard_on(conn, action_token))
    }

    fn record_irreversible(
        &mut self,
        mark: &crate::compensation::IrreversibleCompensation,
    ) -> Result<(), CompensationError> {
        self.on_token(&mark.action_token, |conn| {
            record_irreversible_on(conn, mark)
        })
    }

    fn retract_irreversible(&mut self, action_token: &str) -> Result<(), CompensationError> {
        self.on_token(action_token, |conn| {
            retract_irreversible_on(conn, action_token)
        })
    }

    fn settle_irreversible(
        &mut self,
        mark: &crate::compensation::IrreversibleCompensation,
    ) -> Result<(), CompensationError> {
        self.on_token(&mark.action_token, |conn| {
            settle_irreversible_on(conn, mark)
        })
    }
}

impl ParcaiDb {
    fn on_token(
        &self,
        token: &str,
        body: impl FnOnce(&Connection) -> Result<(), CompensationError>,
    ) -> Result<(), CompensationError> {
        self.with_token_file(token, body)
            .map_err(|error| CompensationError::Unknown {
                action_token: format!("{error}"),
            })?
    }
}

fn row_to_observation(row: &rusqlite::Row) -> rusqlite::Result<ObservationRecord> {
    Ok(ObservationRecord {
        filament_id: parse_filament_id(&row.get::<_, String>(0)?).map_err(to_sqlite_err)?,
        seq: row.get::<_, i64>(1)? as u64,
        after_step_id: row.get::<_, i64>(2)? as u64,
        tool_name: row.get(3)?,
        args_json: row.get(4)?,
        status: row.get(5)?,
        latency_ms: row.get(6)?,
        result_sha256: row.get(7)?,
        result_bytes: row.get(8)?,
    })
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
            Box::new(DbError::InvalidData("step_id is 0".into())),
        )
    })?;
    let status = status_str.parse::<StepStatus>().map_err(|_| {
        rusqlite::Error::FromSqlConversionFailure(
            10,
            rusqlite::types::Type::Text,
            Box::new(DbError::InvalidData("invalid status".into())),
        )
    })?;
    let policy_outcome = outcome_str.parse::<PolicyOutcome>().map_err(|_| {
        rusqlite::Error::FromSqlConversionFailure(
            11,
            rusqlite::types::Type::Text,
            Box::new(DbError::InvalidData("invalid policy outcome".into())),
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

fn parse_filament_id(s: &str) -> Result<FilamentId, DbError> {
    uuid::Uuid::parse_str(s)
        .map(FilamentId::from_uuid)
        .map_err(|e| DbError::InvalidData(format!("invalid uuid for filament_id: {e}")))
}

fn to_sqlite_err(e: DbError) -> rusqlite::Error {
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
        let del_res = log.file(filament_id).unwrap().execute(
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
        let revert_res = log.file(filament_id).unwrap().execute(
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
        assert!(matches!(res, Err(DbError::ConcurrentInFlight { .. })));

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
