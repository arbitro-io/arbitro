//! What the metadata log says about a stream, a consumer or its progress.
//!
//! The bodies are those of `arbitro_proto::metadata`. Logs of older brokers
//! have to be read, and older brokers have to read ours.

use arbitro_common::{Done, Slice};
use arbitro_engine_v2::types::ConsumerId;
use arbitro_proto::metadata::{
    build_consumer_progress, build_create_consumer, build_create_stream, build_cursor_update,
    build_delete_consumer, build_delete_stream, ConsumerProgressView, MetadataCommandView,
    CMD_CONSUMER_PROGRESS, CMD_CREATE_CONSUMER, CMD_CREATE_STREAM, CMD_CURSOR_UPDATE,
    CMD_DELETE_CONSUMER, CMD_DELETE_STREAM,
};
use arbitro_proto::v2::cold::{CreateConsumer, CreateStream, SubjectLimit};
use arbitro_proto::v2::header::HEADER_SIZE;
use arbitro_proto::v2::manager::consumer_mgmt::CreateConsumerFrame;
use arbitro_proto::v2::manager::stream_mgmt::CreateStreamFrame;
use arbitro_proto::v2::manager::{self, subject_limits_tail_len};
use arbitro_proto::wire::manager::{CreateConsumerView, DeleteConsumerView};
use arbitro_proto::wire::stream::{CreateStreamView, DeleteStreamView};

pub(super) enum Record {
    CreateStream(CreateStream),
    DeleteStream { name: Vec<u8> },
    CreateConsumer(CreateConsumer),
    DeleteConsumer(ConsumerId),
    Progress { consumer: ConsumerId, slice: Slice, done: Done },
}

/// All it costs when it is broken is that some messages come twice.
pub(super) fn is_progress(command: &[u8]) -> bool {
    matches!(command.first(), Some(&(CMD_CURSOR_UPDATE | CMD_CONSUMER_PROGRESS)))
}

/// `None`: broken, or of a kind only a newer broker knows.
pub(super) fn read(command: &[u8]) -> Option<Record> {
    let view = MetadataCommandView::new(command)?;
    let body = view.body();
    match view.command_type() {
        CMD_CREATE_STREAM => read_stream(body).map(Record::CreateStream),
        CMD_DELETE_STREAM => {
            let name = DeleteStreamView::try_new(body)?.try_name()?.to_vec();
            Some(Record::DeleteStream { name })
        }
        CMD_CREATE_CONSUMER => read_consumer(body).map(Record::CreateConsumer),
        CMD_DELETE_CONSUMER => {
            let id = DeleteConsumerView::try_new(body)?.try_consumer_id()?;
            Some(Record::DeleteConsumer(ConsumerId(id)))
        }
        CMD_CURSOR_UPDATE => {
            let (consumer, rest) = body.split_first_chunk::<4>()?;
            Some(Record::Progress {
                consumer: ConsumerId(u32::from_le_bytes(*consumer)),
                slice: Slice { filters: Vec::new().into(), origin: 1 },
                done: Done::up_to(u64::from_le_bytes(*rest.first_chunk::<8>()?)),
            })
        }
        CMD_CONSUMER_PROGRESS => {
            let view = ConsumerProgressView::new(body)?;
            let filters = view.filters().map(<[u8]>::to_vec).collect();
            Some(Record::Progress {
                consumer: ConsumerId(view.consumer_id),
                slice: Slice { filters, origin: view.origin },
                done: Done { top: view.done, open: view.open().collect() },
            })
        }
        _ => None,
    }
}

pub(super) fn create_stream(asked: &CreateStream) -> Vec<u8> {
    let CreateStream { name, filter, .. } = asked;
    let mut frame = vec![0; CreateStreamFrame::wire_size(name.len(), filter.len())];
    CreateStreamFrame::encode_into(
        &mut frame,
        0,
        name,
        filter,
        asked.max_msgs,
        asked.max_bytes,
        asked.max_age_secs,
        asked.replicas,
        asked.journal_kind,
        asked.retention,
        asked.discard,
        asked.idempotency_window_ms,
    );
    build_create_stream(&frame[HEADER_SIZE..])
}

fn read_stream(body: &[u8]) -> Option<CreateStream> {
    let view = CreateStreamView::try_new(body)?;
    Some(CreateStream {
        name: view.try_name()?.to_vec(),
        filter: view.try_filter()?.to_vec(),
        max_msgs: view.max_msgs(),
        max_bytes: view.max_bytes(),
        max_age_secs: view.max_age_secs(),
        replicas: view.replicas(),
        journal_kind: view.journal_kind(),
        retention: view.retention(),
        discard: view.discard(),
        idempotency_window_ms: view.idempotency_window_ms(),
    })
}

pub(super) fn delete_stream(name: &[u8]) -> Vec<u8> {
    // `DeleteStreamFixed`: the length of the name and six spare bytes.
    let mut body = (name.len() as u64).to_le_bytes().to_vec();
    body.extend_from_slice(name);
    build_delete_stream(&body)
}

/// `start_seq` is where it starts in fact, which the client may not know.
pub(super) fn create_consumer(asked: &CreateConsumer, start_seq: u64) -> Vec<u8> {
    let CreateConsumer { name, group, subject, .. } = asked;
    let limits = asked.subject_limits.iter();
    let limits = limits.map(|s| manager::SubjectLimit { pattern: &s.pattern, limit: s.limit });
    let limits: Vec<_> = limits.collect();
    let tail = subject_limits_tail_len(&limits);
    let size = CreateConsumerFrame::wire_size(name.len(), group.len(), subject.len(), tail);
    let mut frame = vec![0; size];
    CreateConsumerFrame::encode_into(
        &mut frame,
        0,
        asked.stream_id,
        name,
        group,
        subject,
        // An older broker limits one without acks by it, for ever.
        if asked.ack_policy == 0 { 0 } else { asked.max_inflight },
        asked.ack_policy,
        asked.deliver_policy,
        asked.deliver_mode,
        asked.ack_wait_ms,
        start_seq,
        &limits,
    );
    build_create_consumer(&frame[HEADER_SIZE..])
}

fn read_consumer(body: &[u8]) -> Option<CreateConsumer> {
    let view = CreateConsumerView::try_new(body)?;
    let (name, group, subject) = (view.try_name()?, view.try_group()?, view.try_subject()?);
    let limits = view.subject_limits();
    let limits = limits.map(|s| SubjectLimit { pattern: s.pattern.to_vec(), limit: s.limit });
    Some(CreateConsumer {
        stream_id: view.stream_id(),
        name: name.to_vec(),
        group: group.to_vec(),
        subject: subject.to_vec(),
        max_inflight: view.max_inflight(),
        ack_policy: view.ack_policy(),
        deliver_policy: view.deliver_policy(),
        deliver_mode: view.deliver_mode(),
        ack_wait_ms: view.ack_wait_ms(),
        start_seq: view.start_seq(),
        subject_limits: limits.collect(),
        // The record has no place for it. Nothing goes by it yet.
        max_nack: None,
    })
}

pub(super) fn delete_consumer(id: ConsumerId) -> Vec<u8> {
    // `DeleteConsumerAction`: the id and four spare bytes.
    build_delete_consumer(&u64::from(id.raw()).to_le_bytes())
}

/// One or two records. Older brokers know the first, which cannot say all.
pub(super) fn progress(consumer: ConsumerId, slice: &Slice, done: &Done, out: &mut Vec<Vec<u8>>) {
    let plain = slice.filters.is_empty() && slice.origin == 1;
    if plain {
        out.push(build_cursor_update(consumer.raw(), done.floor()));
    }
    if !plain || !done.open.is_empty() {
        let Slice { filters, origin } = slice;
        out.push(build_consumer_progress(consumer.raw(), *origin, done.top, &done.open, filters));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn a_consumer() -> CreateConsumer {
        CreateConsumer {
            stream_id: 7,
            name: b"billing".to_vec(),
            group: b"workers".to_vec(),
            subject: b"orders.>".to_vec(),
            max_inflight: 32,
            ack_policy: 1,
            deliver_policy: 2,
            deliver_mode: 1,
            ack_wait_ms: 9_000,
            start_seq: 41,
            subject_limits: vec![SubjectLimit { pattern: b"orders.*".to_vec(), limit: 3 }],
            max_nack: None,
        }
    }

    #[test]
    fn what_is_written_is_what_is_read() {
        let stream = CreateStream {
            name: b"orders".to_vec(),
            filter: b"orders.>".to_vec(),
            max_msgs: 1,
            max_bytes: 2,
            max_age_secs: 3,
            replicas: 4,
            journal_kind: 5,
            retention: 2,
            discard: 1,
            idempotency_window_ms: 6,
        };
        let record = create_stream(&stream);
        let Some(Record::CreateStream(read_back)) = read(&record) else {
            panic!("not a stream");
        };
        assert_eq!(create_stream(&read_back), record);
        assert_eq!(read_back.idempotency_window_ms, 6);

        let record = create_consumer(&a_consumer(), 50);
        let Some(Record::CreateConsumer(read_back)) = read(&record) else {
            panic!("not a consumer");
        };
        assert_eq!(create_consumer(&read_back, 50), record);
        assert_eq!((read_back.start_seq, read_back.subject_limits[0].limit), (50, 3));

        let name = read(&delete_stream(b"orders"));
        assert!(matches!(name, Some(Record::DeleteStream { name }) if name == b"orders"));
        let id = read(&delete_consumer(ConsumerId(300)));
        assert!(matches!(id, Some(Record::DeleteConsumer(ConsumerId(300)))));
    }

    #[test]
    fn progress_is_read_back_and_an_older_broker_gets_the_floor() {
        let slice = |filters: Vec<Vec<u8>>, origin| Slice { filters: filters.into(), origin };
        let of = |slice: &Slice, done: &Done| {
            let mut records = Vec::new();
            progress(ConsumerId(3), slice, done, &mut records);
            let last = match read(records.last().unwrap()) {
                Some(Record::Progress { consumer: ConsumerId(3), slice, done }) => (slice, done),
                _ => panic!("not the progress of 3"),
            };
            (records.iter().map(|r| r[0]).collect::<Vec<_>>(), last)
        };
        let holes = Done { top: 9, open: vec![4, 7] };
        let (plain, narrow) = (slice(vec![], 1), slice(vec![b"a.>".to_vec()], 1));
        let (all, none) = (CMD_CONSUMER_PROGRESS, CMD_CURSOR_UPDATE);
        assert_eq!(of(&plain, &Done::up_to(9)), (vec![none], (plain.clone(), Done::up_to(9))));
        assert_eq!(of(&plain, &holes), (vec![none, all], (plain.clone(), holes.clone())));
        assert_eq!(of(&narrow, &holes), (vec![all], (narrow.clone(), holes.clone())));

        let mut records = Vec::new();
        progress(ConsumerId(3), &plain, &holes, &mut records);
        assert_eq!(records[0], build_cursor_update(3, 3));
    }

    /// The log may say anything: nothing of it may take the broker down.
    #[test]
    fn half_a_record_is_none() {
        let whole = [
            create_stream(&CreateStream { name: b"s".to_vec(), ..empty_stream() }),
            create_consumer(&CreateConsumer { subject_limits: vec![], ..a_consumer() }, 1),
            delete_stream(b"orders"),
            delete_consumer(ConsumerId(1)),
            build_cursor_update(1, 2),
        ];
        for record in whole {
            assert!(read(&record).is_some());
            for end in 0..record.len() {
                assert!(read(&record[..end]).is_none(), "{:?} up to {end}", record);
            }
        }
        assert!(read(&[200, 1, 2]).is_none());
    }

    fn empty_stream() -> CreateStream {
        CreateStream {
            name: Vec::new(),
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
}
