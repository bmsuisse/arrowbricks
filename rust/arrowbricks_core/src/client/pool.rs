//! The per-(catalog, schema) session pool both backends check sessions out of.

use std::collections::HashMap;
use std::sync::Mutex;

pub const MAX_SESSIONS_PER_KEY: usize = 8;

/// A SEA session (`POST /api/2.0/sql/sessions`) pinned to one (catalog,
/// schema) pair, reused across statement submissions instead of the
/// stateless default -- measured against a real workspace: ~20% faster
/// submit-to-terminal-state latency for a small query (mean 495ms -> 404ms,
/// 15 warm runs), which lines up with `databricks-sql-connector`'s own SEA
/// mode (which always creates a session at `connect()`) being consistently
/// faster than this crate's session-less submissions for the same query.
///
/// Two hard constraints, both confirmed against a real workspace, drive this
/// design instead of one shared session per client:
/// - Databricks rejects `session_id` combined with per-statement `catalog`/
///   `schema` (HTTP 400: "The session_id field cannot be set at the same
///   time as the catalog or schema fields") -- a session must be created
///   *for* a specific (catalog, schema) pair, so the pool is keyed on it.
/// - Two statements submitted **concurrently** on the *same* session_id can
///   make the server fail with an internal error (`"Cannot invoke
///   SparkSession.sessionState() because sparkSession is null"`, reproduced
///   directly) -- a session is safe for sequential reuse, not concurrent
///   sharing. So this is a real pool (checkout/checkin), not a single cached
///   id, sized so concurrently-executing `Cursor`s each get their own.
///
/// Pool exhaustion (every session for a key already checked out) and session
/// creation failure both fall back to a plain session-less submission for
/// that one call (catalog/schema passed on the statement itself, exactly
/// today's pre-session behavior) -- this path never blocks waiting for a
/// session and never surfaces a new error class to the caller; worst case is
/// exactly as fast as before this feature existed. Any statement that errors
/// while holding a pooled session has that session discarded rather than
/// returned to the pool -- conservative (a plain query error, e.g. bad SQL,
/// still throws away a perfectly good session), but guarantees a session
/// that might be in the same bad state behind the SparkSession-null crash
/// above is never handed to a second caller.
pub(super) type SessionKey = (Option<String>, Option<String>);

/// Generic checkout/checkin pool keyed by (catalog, schema) -- shared by
/// SEA's session ids (`Pool<String>`) and Thrift's session handles
/// (`Pool<thrift::SessionHandle>`), which had this exact logic duplicated
/// twice over before this. See `checkout_session`/`thrift_checkout_session`
/// for the constraints that shape it (session pinned to one (catalog,
/// schema) pair, safe for sequential reuse only, checkout never blocks on
/// exhaustion).
pub(super) struct Pool<T> {
    // ponytail: fixed cap, not a constructor kwarg -- nothing's asked to
    // tune this yet; raise (or expose one) if a workload needs more
    // concurrent sessions per (catalog, schema) pair than this.
    idle: Mutex<HashMap<SessionKey, Vec<T>>>,
    total: Mutex<HashMap<SessionKey, usize>>,
}

// Manual impl instead of `#[derive(Default)]`: the derive would wrongly
// require `T: Default` even though neither field actually needs it.
impl<T> Default for Pool<T> {
    fn default() -> Self {
        Self {
            idle: Mutex::new(HashMap::new()),
            total: Mutex::new(HashMap::new()),
        }
    }
}

impl<T> Pool<T> {
    pub(super) fn take(&self, key: &SessionKey) -> Option<T> {
        self.idle.lock().unwrap().get_mut(key).and_then(Vec::pop)
    }

    /// Reserves a slot for `key` if under `MAX_SESSIONS_PER_KEY`. The
    /// increment happens before the caller's own creation call so two
    /// concurrent callers can't both squeeze past the cap; call `release` if
    /// creation then fails.
    pub(super) fn reserve(&self, key: &SessionKey) -> bool {
        let mut total = self.total.lock().unwrap();
        let count = total.entry(key.clone()).or_insert(0);
        if *count >= MAX_SESSIONS_PER_KEY {
            return false;
        }
        *count += 1;
        true
    }

    pub(super) fn release(&self, key: &SessionKey) {
        let mut total = self.total.lock().unwrap();
        if let Some(count) = total.get_mut(key) {
            *count = count.saturating_sub(1);
        }
    }

    pub(super) fn put(&self, key: SessionKey, item: T) {
        self.idle.lock().unwrap().entry(key).or_default().push(item);
    }

    /// Returns `item` to the pool for reuse (`keep = true`) or discards it,
    /// releasing its reservation instead (`keep = false`).
    pub(super) fn checkin(&self, key: SessionKey, item: T, keep: bool) {
        if keep {
            self.put(key, item);
        } else {
            self.release(&key);
        }
    }

    /// Takes every idle item and drops their reservations too -- otherwise a
    /// client reused after `close()` would see `total` stuck at the old
    /// count and `reserve` would refuse forever once it reached the cap.
    pub(super) fn drain_idle(&self) -> Vec<T> {
        let drained: Vec<(SessionKey, Vec<T>)> = self.idle.lock().unwrap().drain().collect();
        let mut total = self.total.lock().unwrap();
        let mut items = Vec::new();
        for (key, v) in drained {
            if let Some(count) = total.get_mut(&key) {
                *count = count.saturating_sub(v.len());
            }
            items.extend(v);
        }
        items
    }

    /// Takes the idle items of one key (and frees their reservations) -- used
    /// when one of them proved stale, since the rest of that key's idle
    /// sessions went stale with it (a warehouse restart invalidates them all).
    pub(super) fn drain_key(&self, key: &SessionKey) -> Vec<T> {
        let items = self.idle.lock().unwrap().remove(key).unwrap_or_default();
        if let Some(count) = self.total.lock().unwrap().get_mut(key) {
            *count = count.saturating_sub(items.len());
        }
        items
    }

    /// `reserve` as an RAII guard: the slot is released again if the guard
    /// is dropped without `defuse()` -- i.e. when the caller's future is
    /// cancelled (timeout, `asyncio.wait_for`) while it is still creating
    /// the session, which a plain `reserve`/`release` pair leaked.
    pub(super) fn reserve_guard<'a>(&'a self, key: &SessionKey) -> Option<Reservation<'a, T>> {
        self.reserve(key).then(|| Reservation {
            pool: self,
            key: key.clone(),
            armed: true,
        })
    }
}

pub(super) struct Reservation<'a, T> {
    pool: &'a Pool<T>,
    key: SessionKey,
    armed: bool,
}

impl<T> Reservation<'_, T> {
    /// The session was created and now owns the slot (returned via `checkin`).
    pub(super) fn defuse(mut self) {
        self.armed = false;
    }
}

impl<T> Drop for Reservation<'_, T> {
    fn drop(&mut self) {
        if self.armed {
            self.pool.release(&self.key);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reservation_guard_releases_its_slot_unless_defused() {
        let pool: Pool<String> = Pool::default();
        let key: SessionKey = (None, None);
        for _ in 0..MAX_SESSIONS_PER_KEY * 2 {
            // Dropped without `defuse` -- as when a caller is cancelled
            // mid-create -- so the slot must come back every time.
            assert!(pool.reserve_guard(&key).is_some());
        }
        let held: Vec<_> = (0..MAX_SESSIONS_PER_KEY)
            .map(|_| pool.reserve_guard(&key).unwrap())
            .collect();
        assert!(pool.reserve_guard(&key).is_none(), "cap reached while all are held");
        drop(held);
        assert!(pool.reserve_guard(&key).is_some());
    }

    #[test]
    fn drain_idle_frees_the_reservations_of_what_it_drains() {
        let pool: Pool<String> = Pool::default();
        let key: SessionKey = (Some("c".into()), None);
        for i in 0..MAX_SESSIONS_PER_KEY {
            pool.reserve_guard(&key).unwrap().defuse();
            pool.checkin(key.clone(), format!("s{i}"), true);
        }
        assert!(!pool.reserve(&key), "full");
        assert_eq!(pool.drain_idle().len(), MAX_SESSIONS_PER_KEY);
        assert!(
            pool.reserve(&key),
            "a client reused after close() must be able to pool again"
        );
    }
}
