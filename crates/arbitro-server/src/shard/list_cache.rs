//! F37: which streams and consumers there are, over all shards. The answer is
//! kept for a second: it asks every shard, and dashboards ask often.

use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::shard::handle::SendError;
use crate::shard::router::ShardRouter;

const TTL: Duration = Duration::from_secs(1);

/// Id and name.
pub type StreamList = Vec<(u32, Vec<u8>)>;
/// Consumer, stream and queue id, and whether it is paused.
pub type ConsumerList = Vec<(u32, u32, u32, bool)>;

#[derive(Default)]
pub(super) struct ListCache {
    /// How many there were. A list made during one of them is not kept.
    changes: u64,
    streams: Option<(Instant, Arc<StreamList>)>,
    consumers: Option<(Instant, Arc<ConsumerList>)>,
}

fn fresh<T>(cached: &Option<(Instant, Arc<T>)>) -> Option<Arc<T>> {
    let (at, list) = cached.as_ref()?;
    (at.elapsed() < TTL).then(|| Arc::clone(list))
}

/// M20: of all shards or an error. Nobody would notice what is missing.
impl ShardRouter {
    /// By id.
    pub async fn list_streams(&self) -> Result<Arc<StreamList>, SendError> {
        let changes = {
            let cache = self.list_cache.lock();
            if let Some(list) = fresh(&cache.streams) {
                return Ok(list);
            }
            cache.changes
        };
        let mut all = StreamList::new();
        for shard in 0..self.shard_count() {
            all.extend(self.shard(shard).list_streams().await?.streams);
        }
        all.sort_unstable_by_key(|(id, _)| *id);
        let all = Arc::new(all);
        let mut cache = self.list_cache.lock();
        if cache.changes == changes {
            cache.streams = Some((Instant::now(), Arc::clone(&all)));
        }
        Ok(all)
    }

    /// By id.
    pub async fn list_consumers(&self) -> Result<Arc<ConsumerList>, SendError> {
        let changes = {
            let cache = self.list_cache.lock();
            if let Some(list) = fresh(&cache.consumers) {
                return Ok(list);
            }
            cache.changes
        };
        let mut all = ConsumerList::new();
        for shard in 0..self.shard_count() {
            all.extend(self.shard(shard).list_consumers().await?.consumers);
        }
        all.sort_unstable_by_key(|(id, ..)| *id);
        let all = Arc::new(all);
        let mut cache = self.list_cache.lock();
        if cache.changes == changes {
            cache.consumers = Some((Instant::now(), Arc::clone(&all)));
        }
        Ok(all)
    }

    /// Whoever changed something sees it in the next list.
    pub fn invalidate_list_cache(&self) {
        let mut cache = self.list_cache.lock();
        *cache = ListCache { changes: cache.changes + 1, ..ListCache::default() };
    }
}
