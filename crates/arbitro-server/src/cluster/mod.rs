//! Several brokers that agree on which streams and consumers there are.
//!
//! With `ARBITRO_CLUSTER_PEERS` set, creating and deleting them goes through
//! raft: the leader takes the request, and every node carries it out.
//!
//! Nothing else is shared. A message stays on the node that took it, whatever
//! `replicas` its stream asks for: `replication` has the way to the other
//! nodes, but nobody sends anything over it yet.

pub(crate) mod agreement;
pub(crate) mod boot;
pub mod replication;
pub mod security;
pub mod storage;
pub mod transport;
