//! The shortest metadata log that leads to the same catalog.
//!
//! Records do not name the ids: whoever reads them gives out the same ones by
//! giving them out in the same order. Ids that are free now are therefore taken
//! by fillers first, and given back in the order in which they became free.
//! Older brokers read this log as well.

use std::collections::{BTreeMap, HashSet};

use arbitro_common::id_pool::PoolSnapshot;
use arbitro_engine_v2::common::wire_hash_32;
use arbitro_engine_v2::types::{ConsumerId, StreamId};
use arbitro_proto::v2::cold::{CreateConsumer, CreateStream};

use super::records;
use crate::common::NameRegistry;

/// `streams` and `consumers`: by id, the record that created each.
pub(super) fn commands(
    names: &NameRegistry,
    streams: &BTreeMap<u32, Vec<u8>>,
    consumers: &BTreeMap<u32, Vec<u8>>,
) -> Result<Vec<Vec<u8>>, &'static str> {
    let (stream_ids, consumer_ids) = names.id_pools();
    // Id 0 is no consumer's.
    if !accounted(&stream_ids, 0, streams) || !accounted(&consumer_ids, 1, consumers) {
        return Err("there are ids in use that no record explains");
    }
    let mut out = Vec::with_capacity(streams.len() + consumers.len());
    let mut names_of_fillers = BTreeMap::new();
    let mut wire_ids: HashSet<u32> = (0..stream_ids.next_slot)
        .filter_map(|id| names.stream_wire(StreamId(id)))
        .collect();
    for id in 0..stream_ids.next_slot {
        out.push(streams.get(&id).cloned().unwrap_or_else(|| {
            let name = filler_name(id, |name| wire_ids.insert(wire_hash_32(name)));
            let record = records::create_stream(&filler_stream(&name));
            names_of_fillers.insert(id, name);
            record
        }));
    }
    let first = StreamId(0);
    let host = names_of_fillers.get(&0).map(|name| wire_hash_32(name));
    let host = host.or_else(|| names.stream_wire(first)).unwrap_or(0);
    for id in 1..consumer_ids.next_slot {
        out.push(consumers.get(&id).cloned().unwrap_or_else(|| {
            let name = filler_name(id, |name| names.consumer_id(first, name).is_none());
            records::create_consumer(&filler_consumer(host, name), 0)
        }));
    }
    let freed = consumer_ids.free_slots.iter();
    out.extend(freed.map(|&id| records::delete_consumer(ConsumerId(id))));
    let freed = stream_ids.free_slots.iter();
    out.extend(freed.map(|id| records::delete_stream(&names_of_fillers[id])));
    for (consumer, _, progress) in names.progress_snapshot() {
        let done = progress.iter().filter(|(_, done)| **done > 0);
        out.extend(done.map(|(slice, done)| records::progress(consumer, slice, *done)));
    }
    Ok(out)
}

/// Every id from `first` on is either free or explained.
fn accounted(ids: &PoolSnapshot, first: u32, records: &BTreeMap<u32, Vec<u8>>) -> bool {
    let free: HashSet<u32> = ids.free_slots.iter().copied().collect();
    (first..ids.next_slot).all(|id| free.contains(&id) != records.contains_key(&id))
}

fn filler_name(id: u32, mut unused: impl FnMut(&[u8]) -> bool) -> Vec<u8> {
    let mut name = format!("free-{id}").into_bytes();
    while !unused(&name) {
        name.push(b'-');
    }
    name
}

fn filler_stream(name: &[u8]) -> CreateStream {
    CreateStream {
        name: name.to_vec(),
        filter: Vec::new(),
        max_msgs: 0,
        max_bytes: 0,
        max_age_secs: 0,
        replicas: 1,
        journal_kind: 0,
        retention: 0,
        discard: 0,
        idempotency_window_ms: 0,
    }
}

/// In fanout: it takes no queue id.
fn filler_consumer(stream_id: u32, name: Vec<u8>) -> CreateConsumer {
    CreateConsumer {
        stream_id,
        name,
        group: b"free".to_vec(),
        subject: Vec::new(),
        max_inflight: 0,
        ack_policy: 0,
        deliver_policy: 0,
        deliver_mode: 0,
        ack_wait_ms: 0,
        start_seq: 0,
        subject_limits: Vec::new(),
        max_nack: None,
    }
}
