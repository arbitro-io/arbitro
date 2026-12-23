//! Subscriptions: every client counts its own from 1, so the connection makes
//! them unique.

use arbitro_engine_v2::types::{ConsumerId, SubscriptionId};

use super::{Inner, NameRegistry};

impl Inner {
    fn uncount_subscriptions(&mut self, connection_id: u64, n: u32) {
        if let Some(held) = self.subscription_counts.get_mut(&connection_id) {
            *held = held.saturating_sub(n);
            if *held == 0 {
                self.subscription_counts.remove(&connection_id);
            }
        }
    }
}

impl NameRegistry {
    /// The broker's id for a subscription, and whether it is new. The same one
    /// is the same id again.
    ///
    /// `None`: the connection has as many as it may. One whose subscribe then
    /// fails is taken back with [`Self::forget_subscription`].
    pub fn resolve_subscription(
        &self,
        connection_id: u64,
        client_id: u32,
        consumer: ConsumerId,
    ) -> Option<(SubscriptionId, bool)> {
        let mut g = self.inner.lock();
        let key = (connection_id, client_id);
        if let Some(entry) = g.subscriptions.get_mut(&key) {
            entry.1 = consumer;
            return Some((entry.0, false));
        }
        let held = g.subscription_counts.get(&connection_id).copied().unwrap_or(0);
        if g.max_subscriptions_per_conn > 0 && held >= g.max_subscriptions_per_conn {
            return None;
        }
        let id = SubscriptionId(g.next_subscription);
        g.next_subscription += 1;
        g.subscriptions.insert(key, (id, consumer));
        g.subscription_counts.insert(connection_id, held + 1);
        Some((id, true))
    }

    pub fn subscription_for(&self, connection_id: u64, client_id: u32) -> Option<SubscriptionId> {
        self.inner.lock().subscriptions.get(&(connection_id, client_id)).map(|e| e.0)
    }

    /// 0 = as many as it wants.
    pub fn set_max_subscriptions_per_conn(&self, max: u32) {
        self.inner.lock().max_subscriptions_per_conn = max;
    }

    pub fn forget_subscription(&self, connection_id: u64, client_id: u32) {
        let mut g = self.inner.lock();
        if g.subscriptions.remove(&(connection_id, client_id)).is_some() {
            g.uncount_subscriptions(connection_id, 1);
        }
    }

    /// An Unsubscribe that names only the consumer ends all of them.
    pub fn drop_consumer_subscriptions(&self, connection_id: u64, consumer: ConsumerId) {
        let mut g = self.inner.lock();
        let before = g.subscriptions.len();
        g.subscriptions.retain(|&(conn, _), &mut (_, c)| conn != connection_id || c != consumer);
        let dropped = (before - g.subscriptions.len()) as u32;
        g.uncount_subscriptions(connection_id, dropped);
    }

    /// The connection is gone.
    pub fn drop_connection_subscriptions(&self, connection_id: u64) {
        let mut g = self.inner.lock();
        g.subscriptions.retain(|&(conn, _), _| conn != connection_id);
        g.subscription_counts.remove(&connection_id);
    }
}
