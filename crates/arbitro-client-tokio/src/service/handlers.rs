//! Which handler a request is for.

use std::sync::{Arc, Mutex, MutexGuard};

use super::Request;
use crate::workers::Handler;

pub(super) type Run = Handler<Request, Vec<u8>>;

/// By method, in the order they were added.
#[derive(Default)]
pub(super) struct Handlers(Mutex<Vec<(Vec<u8>, Run)>>);

impl Handlers {
    fn all(&self) -> MutexGuard<'_, Vec<(Vec<u8>, Run)>> {
        self.0.lock().expect("nobody panics holding it")
    }

    pub fn add(&self, method: &[u8], run: Run) {
        self.all().push((method.to_vec(), run));
    }

    pub fn remove(&self, run: &Run) {
        self.all().retain(|(_, other)| !Arc::ptr_eq(other, run));
    }

    /// The one that names the most of `method`, and of two the newer one.
    pub fn find(&self, method: &[u8]) -> Option<Run> {
        let all = self.all();
        let takes = |name: &[u8]| match method.strip_prefix(name) {
            Some(rest) => rest.is_empty() || rest[0] == b'.',
            None => false,
        };
        let best = all.iter().filter(|(name, _)| takes(name)).max_by_key(|(name, _)| name.len());
        best.map(|(_, run)| Arc::clone(run))
    }
}
