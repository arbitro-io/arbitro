//! F37: what `list_streams` and `list_consumers` answered, for a second. They
//! ask every shard, and dashboards ask often.

use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::shard::router::ShardRouter;

const TTL: Duration = Duration::from_secs(1);

/// Id and name.
pub type StreamList = Vec<(u32, Vec<u8>)>;
/// Consumer, stream and queue id, and whether it is paused.
pub type ConsumerList = Vec<(u32, u32, u32, bool)>;

#[derive(Default)]
pub(super) struct ListCache {
    streams: Option<(Instant, Arc<StreamList>)>,
    consumers: Option<(Instant, Arc<ConsumerList>)>,
}

fn fresh<T>(cached: &Option<(Instant, Arc<T>)>) -> Option<Arc<T>> {
    let (at, list) = cached.as_ref()?;
    (at.elapsed() < TTL).then(|| Arc::clone(list))
}

impl ShardRouter {
    pub fn cached_list_streams(&self) -> Option<Arc<StreamList>> {
        fresh(&self.list_cache.lock().streams)
    }

    pub fn store_list_streams(&self, list: StreamList) -> Arc<StreamList> {
        let list = Arc::new(list);
        self.list_cache.lock().streams = Some((Instant::now(), Arc::clone(&list)));
        list
    }

    pub fn cached_list_consumers(&self) -> Option<Arc<ConsumerList>> {
        fresh(&self.list_cache.lock().consumers)
    }

    pub fn store_list_consumers(&self, list: ConsumerList) -> Arc<ConsumerList> {
        let list = Arc::new(list);
        self.list_cache.lock().consumers = Some((Instant::now(), Arc::clone(&list)));
        list
    }

    /// Whoever created or deleted something sees it in the next list.
    pub fn invalidate_list_cache(&self) {
        *self.list_cache.lock() = ListCache::default();
    }
}
