//! Whose turn it is in a group.

use arbitro_engine_v2::catalog::match_table::MatchEntry;
use arbitro_engine_v2::types::{QueueId, SubscriptionId};

/// By `QueueId`, the first subscription that may come after the one that took
/// the group's last message.
///
/// The seq of a message cannot tell whose turn it is: the whole shard counts on
/// with it. With as many others stored after each message of a group, the same
/// member would get them all.
#[derive(Default)]
pub(super) struct Turns(Vec<u32>);

impl Turns {
    /// Put the members of each group in the order in which they are asked.
    #[inline]
    pub(super) fn order(&self, matches: &mut [MatchEntry]) {
        let by_group = |m: &MatchEntry| (m.queue_id.0, m.subscription_id.0);
        if !matches.is_sorted_by_key(by_group) {
            matches.sort_unstable_by_key(by_group);
        }
        for members in matches.chunk_by_mut(|a, b| a.queue_id == b.queue_id) {
            let queue = members[0].queue_id;
            if queue == QueueId(0) || members.len() == 1 {
                continue;
            }
            let next = self.0.get(queue.0 as usize).copied().unwrap_or(0);
            let first = members.partition_point(|m| m.subscription_id.0 < next);
            members.rotate_left(first % members.len());
        }
    }

    #[inline]
    pub(super) fn took(&mut self, queue: QueueId, who: SubscriptionId) {
        let i = queue.0 as usize;
        if i >= self.0.len() {
            self.0.resize(i + 1, 0);
        }
        self.0[i] = who.0.wrapping_add(1);
    }
}
