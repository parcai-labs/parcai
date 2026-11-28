//! Crash-safe compensation registration (Debt-005).
//!
//! The runtime records a [`PendingCompensation`] before dispatch, keyed by the
//! action's idempotency token, and completes it with provider-assigned
//! identifiers from the response or a probe. A crash between the side effect
//! and its registration therefore cannot leave a side effect with no undo.
//!
//! [`CompensationLog`] is the durable seam: the Step Log implements it over
//! SQLite or Postgres. [`CompensationStack`] is the in-memory implementation.
//! Rollback (popping and dispatching LIFO) is a separate backlog item.

use serde_json::Value;

use crate::adapter::{AdapterError, CompensationHandle, PendingCompensation, ResourceAdapter};

/// Why a [`CompensationLog`] operation failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CompensationError {
    /// An entry with this action token already exists with different content.
    Conflict { action_token: String },
    /// No entry exists for this action token.
    Unknown { action_token: String },
    /// The entry is no longer pending (already resolved or discarded).
    NotPending { action_token: String },
}

/// A committed call with no inverse. Recorded so an unwind can stop on it.
/// It is not an undo.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IrreversibleCompensation {
    pub action_token: String,
    pub adapter_id: String,
    pub operation: String,
    pub resource_ref: String,
}
#[derive(Debug, Clone, PartialEq)]
pub enum CompensationEntry {
    /// Recorded before dispatch; provider identifiers not yet known. Must be
    /// resolved (from the response or a probe) or discarded before rollback.
    Pending(PendingCompensation),
    /// Completed; safe to dispatch on rollback.
    Resolved(CompensationHandle),
    /// A probe confirmed the action never applied, so there is nothing to undo.
    Discarded(PendingCompensation),
    /// The call ran and has no inverse. Unwind stops here unless told to pass it.
    Irreversible(IrreversibleCompensation),
    /// A Pivot row written before the call, then discarded because the call
    /// did not land. It does not stop an unwind.
    Retracted(IrreversibleCompensation),
}

impl CompensationEntry {
    pub fn action_token(&self) -> &str {
        match self {
            Self::Pending(p) | Self::Discarded(p) => &p.action_token,
            Self::Resolved(h) => &h.handle_id,
            Self::Irreversible(mark) | Self::Retracted(mark) => &mark.action_token,
        }
    }
}

/// Where the runtime records compensations. Writes must be durable before they
/// return, because `dispatch` calls [`CompensationLog::record_pending`] before
/// any provider I/O.
pub trait CompensationLog {
    /// Record `pending` before dispatch. Recording the identical entry again
    /// (a ghost retry of the same step) succeeds without adding a second entry.
    fn record_pending(&mut self, pending: &PendingCompensation) -> Result<(), CompensationError>;

    /// Replace the pending entry for `handle.handle_id` with the resolved handle.
    fn resolve(&mut self, handle: CompensationHandle) -> Result<(), CompensationError>;

    /// Mark the pending entry as not needed because the action never applied.
    fn discard(&mut self, action_token: &str) -> Result<(), CompensationError>;

    /// Record that the call has no inverse, before any provider I/O.
    fn record_irreversible(
        &mut self,
        mark: &IrreversibleCompensation,
    ) -> Result<(), CompensationError>;

    /// The call did not land. Drop the Pivot mark so an unwind does not stop
    /// on it. The row stays, marked retracted or discarded.
    fn retract_irreversible(&mut self, action_token: &str) -> Result<(), CompensationError>;

    /// The call landed, and the pending undo cannot be built. Change that
    /// pending row into a Pivot. Recording a new irreversible row conflicts
    /// while the pending row still holds the token.
    fn settle_irreversible(
        &mut self,
        mark: &IrreversibleCompensation,
    ) -> Result<(), CompensationError>;
}

/// In-memory compensation stack, oldest entry first.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct CompensationStack {
    entries: Vec<CompensationEntry>,
}

impl CompensationStack {
    pub fn new() -> Self {
        Self::default()
    }

    /// All entries, oldest first. Rollback walks this in reverse.
    pub fn entries(&self) -> &[CompensationEntry] {
        &self.entries
    }

    pub fn get(&self, action_token: &str) -> Option<&CompensationEntry> {
        self.entries
            .iter()
            .find(|e| e.action_token() == action_token)
    }

    /// Entries still waiting for provider identifiers. Startup recovery probes
    /// these.
    pub fn pending(&self) -> impl Iterator<Item = &PendingCompensation> {
        self.entries.iter().filter_map(|e| match e {
            CompensationEntry::Pending(p) => Some(p),
            _ => None,
        })
    }

    fn position(&self, action_token: &str) -> Option<usize> {
        self.entries
            .iter()
            .position(|e| e.action_token() == action_token)
    }

    fn pending_position(&self, action_token: &str) -> Result<usize, CompensationError> {
        let index = self
            .position(action_token)
            .ok_or_else(|| CompensationError::Unknown {
                action_token: action_token.to_string(),
            })?;
        match self.entries[index] {
            CompensationEntry::Pending(_) => Ok(index),
            _ => Err(CompensationError::NotPending {
                action_token: action_token.to_string(),
            }),
        }
    }
}

impl CompensationLog for CompensationStack {
    fn record_pending(&mut self, pending: &PendingCompensation) -> Result<(), CompensationError> {
        match self.get(&pending.action_token) {
            None => {
                self.entries
                    .push(CompensationEntry::Pending(pending.clone()));
                Ok(())
            }
            Some(CompensationEntry::Pending(existing)) if existing == pending => Ok(()),
            Some(_) => Err(CompensationError::Conflict {
                action_token: pending.action_token.clone(),
            }),
        }
    }

    fn resolve(&mut self, handle: CompensationHandle) -> Result<(), CompensationError> {
        let index = self.pending_position(&handle.handle_id)?;
        self.entries[index] = CompensationEntry::Resolved(handle);
        Ok(())
    }

    fn discard(&mut self, action_token: &str) -> Result<(), CompensationError> {
        let index = self.pending_position(action_token)?;
        if let CompensationEntry::Pending(pending) = &self.entries[index] {
            self.entries[index] = CompensationEntry::Discarded(pending.clone());
        }
        Ok(())
    }

    fn retract_irreversible(&mut self, action_token: &str) -> Result<(), CompensationError> {
        let index = self
            .position(action_token)
            .ok_or_else(|| CompensationError::Unknown {
                action_token: action_token.to_string(),
            })?;
        match &self.entries[index] {
            CompensationEntry::Irreversible(mark) => {
                let mark = mark.clone();
                self.entries[index] = CompensationEntry::Retracted(mark);
                Ok(())
            }
            CompensationEntry::Retracted(_) => Ok(()),
            _ => Err(CompensationError::NotPending {
                action_token: action_token.to_string(),
            }),
        }
    }

    fn record_irreversible(
        &mut self,
        mark: &IrreversibleCompensation,
    ) -> Result<(), CompensationError> {
        match self.get(&mark.action_token) {
            None => {
                self.entries
                    .push(CompensationEntry::Irreversible(mark.clone()));
                Ok(())
            }
            Some(CompensationEntry::Irreversible(existing)) if existing == mark => Ok(()),
            Some(_) => Err(CompensationError::Conflict {
                action_token: mark.action_token.clone(),
            }),
        }
    }

    fn settle_irreversible(
        &mut self,
        mark: &IrreversibleCompensation,
    ) -> Result<(), CompensationError> {
        enum Found {
            Pending,
            Same,
            Conflict,
            Missing,
        }
        let found = match self.get(&mark.action_token) {
            Some(CompensationEntry::Pending(_)) => Found::Pending,
            Some(CompensationEntry::Irreversible(existing)) if existing == mark => Found::Same,
            Some(_) => Found::Conflict,
            None => Found::Missing,
        };
        match found {
            Found::Pending => {
                let index = self.pending_position(&mark.action_token)?;
                self.entries[index] = CompensationEntry::Irreversible(mark.clone());
                Ok(())
            }
            Found::Same => Ok(()),
            Found::Conflict => Err(CompensationError::Conflict {
                action_token: mark.action_token.clone(),
            }),
            Found::Missing => Err(CompensationError::Unknown {
                action_token: mark.action_token.clone(),
            }),
        }
    }
}

/// Complete the pending compensation for `action_token` using `outcome`, the
/// `execute` response or a probe's `provider_state`.
///
/// Runtime API, used by `dispatch` and by recovery after a probe finds the
/// action applied. On failure the entry stays pending.
pub fn resolve_compensation<A, L>(
    adapter: &A,
    log: &mut L,
    pending: &PendingCompensation,
    outcome: &Value,
) -> Result<CompensationHandle, AdapterError>
where
    A: ResourceAdapter + ?Sized,
    L: CompensationLog + ?Sized,
{
    let handle = adapter.resolve_compensation(pending, outcome)?;
    if handle.handle_id != pending.action_token {
        return Err(AdapterError::CompensationUnresolved {
            adapter_id: pending.adapter_id.clone(),
            operation: pending.operation.clone(),
            detail: "handle_id must equal the action's idempotency token".into(),
        });
    }
    log.resolve(handle.clone())
        .map_err(|e| AdapterError::CompensationUnresolved {
            adapter_id: pending.adapter_id.clone(),
            operation: pending.operation.clone(),
            detail: format!("{e:?}"),
        })?;
    Ok(handle)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn pending(token: &str) -> PendingCompensation {
        PendingCompensation {
            action_token: token.into(),
            adapter_id: "a".into(),
            operation: "create".into(),
            resource_ref: "r".into(),
            inverse_operation: "delete".into(),
            payload: json!({}),
        }
    }

    fn handle(token: &str) -> CompensationHandle {
        CompensationHandle {
            handle_id: token.into(),
            adapter_id: "a".into(),
            operation: "create".into(),
            resource_ref: "r".into(),
            inverse_operation: "delete".into(),
            payload: json!({"id": "x"}),
            idempotency_token: format!("undo-{token}"),
        }
    }

    #[test]
    fn recording_the_same_pending_twice_keeps_one_entry() {
        let mut stack = CompensationStack::new();
        stack.record_pending(&pending("t1")).unwrap();
        stack.record_pending(&pending("t1")).unwrap();
        assert_eq!(stack.entries().len(), 1);
    }

    #[test]
    fn recording_different_content_under_one_token_conflicts() {
        let mut stack = CompensationStack::new();
        stack.record_pending(&pending("t1")).unwrap();
        let mut other = pending("t1");
        other.inverse_operation = "other".into();
        assert_eq!(
            stack.record_pending(&other).unwrap_err(),
            CompensationError::Conflict {
                action_token: "t1".into()
            }
        );
    }

    #[test]
    fn resolve_replaces_pending_in_place_and_keeps_order() {
        let mut stack = CompensationStack::new();
        stack.record_pending(&pending("t1")).unwrap();
        stack.record_pending(&pending("t2")).unwrap();
        stack.resolve(handle("t1")).unwrap();
        let tokens: Vec<_> = stack.entries().iter().map(|e| e.action_token()).collect();
        assert_eq!(tokens, ["t1", "t2"]);
        assert!(matches!(
            stack.get("t1"),
            Some(CompensationEntry::Resolved(_))
        ));
        assert_eq!(stack.pending().count(), 1);
    }

    #[test]
    fn only_pending_entries_resolve_or_discard() {
        let mut stack = CompensationStack::new();
        assert_eq!(
            stack.resolve(handle("nope")).unwrap_err(),
            CompensationError::Unknown {
                action_token: "nope".into()
            }
        );
        stack.record_pending(&pending("t1")).unwrap();
        stack.resolve(handle("t1")).unwrap();
        let not_pending = CompensationError::NotPending {
            action_token: "t1".into(),
        };
        assert_eq!(stack.discard("t1").unwrap_err(), not_pending);
        assert_eq!(stack.resolve(handle("t1")).unwrap_err(), not_pending);
    }

    #[test]
    fn discard_keeps_the_entry_for_audit_but_not_as_pending() {
        let mut stack = CompensationStack::new();
        stack.record_pending(&pending("t1")).unwrap();
        stack.discard("t1").unwrap();
        assert!(matches!(
            stack.get("t1"),
            Some(CompensationEntry::Discarded(_))
        ));
        assert_eq!(stack.pending().count(), 0);
    }
}
