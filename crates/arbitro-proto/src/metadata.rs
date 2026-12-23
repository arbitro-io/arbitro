//! Zerocopy metadata commands, as the metadata log keeps them.
//!
//! Every metadata mutation (create/delete stream/consumer) is encoded as raw bytes:
//!
//! ```text
//! [1 command_type][body...]
//! ```
//!
//! The body is the **same wire bytes** as the TCP frame body for that action,
//! so the views of the wire (CreateStreamView, etc.) read it.
//!
//! ## Command types
//!
//! | Code | Action | Body |
//! |------|--------|------|
//! | 0x01 | CreateStream | CreateStreamFixed + variable (name + filter) |
//! | 0x02 | DeleteStream | DeleteStreamFixed + variable (name) |
//! | 0x03 | CreateConsumer | CreateConsumerFixed + variable (name + group + subject + limits) |
//! | 0x04 | DeleteConsumer | DeleteConsumerAction (8B fixed) |
//! | 0x05 | CursorUpdate | consumer_id + seq (12B fixed) |
//! | 0x06 | ConsumerProgress | `ConsumerProgressView` |

/// Command type discriminators.
pub const CMD_CREATE_STREAM: u8 = 0x01;
pub const CMD_DELETE_STREAM: u8 = 0x02;
pub const CMD_CREATE_CONSUMER: u8 = 0x03;
pub const CMD_DELETE_CONSUMER: u8 = 0x04;
/// Consumer cursor update: `[4 consumer_id LE][8 last_acked_seq LE]`.
pub const CMD_CURSOR_UPDATE: u8 = 0x05;
/// How far a consumer got with one set of filters. A broker that does not
/// know it skips it, and delivers again what it would have said.
pub const CMD_CONSUMER_PROGRESS: u8 = 0x06;

/// Zero-copy view over a metadata command buffer.
///
/// The buffer layout is `[1 command_type][body...]`.
/// Body is identical to the wire frame body for that action.
pub struct MetadataCommandView<'a> {
    buf: &'a [u8],
}

impl<'a> MetadataCommandView<'a> {
    /// Wrap a raw byte slice. Returns `None` if buffer is empty.
    #[inline]
    pub fn new(buf: &'a [u8]) -> Option<Self> {
        if buf.is_empty() {
            return None;
        }
        Some(Self { buf })
    }

    /// The command type byte.
    #[inline]
    pub fn command_type(&self) -> u8 {
        self.buf[0]
    }

    /// The body bytes (everything after the 1-byte discriminator).
    /// This is the exact wire frame body — pass directly to Views.
    #[inline]
    pub fn body(&self) -> &'a [u8] {
        &self.buf[1..]
    }

    /// Total length of the command (1 + body).
    #[inline]
    pub fn len(&self) -> usize {
        self.buf.len()
    }

    /// Whether the command is empty (should never be true after new()).
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }

    /// The full raw bytes (type + body).
    #[inline]
    pub fn as_bytes(&self) -> &'a [u8] {
        self.buf
    }
}

// ── Builder helpers ────────────────────────────────────────────────────────

/// Build a metadata command by prepending the type byte to existing wire body bytes.
///
/// This is the only allocation in the metadata path — one Vec per management op.
/// Called on cold path only (create/delete stream/consumer).
#[inline]
pub fn build_command(command_type: u8, wire_body: &[u8]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(1 + wire_body.len());
    buf.push(command_type);
    buf.extend_from_slice(wire_body);
    buf
}

/// Build a CreateStream metadata command from wire body bytes.
#[inline]
pub fn build_create_stream(wire_body: &[u8]) -> Vec<u8> {
    build_command(CMD_CREATE_STREAM, wire_body)
}

/// Build a DeleteStream metadata command from wire body bytes.
#[inline]
pub fn build_delete_stream(wire_body: &[u8]) -> Vec<u8> {
    build_command(CMD_DELETE_STREAM, wire_body)
}

/// Build a CreateConsumer metadata command from wire body bytes.
#[inline]
pub fn build_create_consumer(wire_body: &[u8]) -> Vec<u8> {
    build_command(CMD_CREATE_CONSUMER, wire_body)
}

/// Build a DeleteConsumer metadata command from wire body bytes.
#[inline]
pub fn build_delete_consumer(wire_body: &[u8]) -> Vec<u8> {
    build_command(CMD_DELETE_CONSUMER, wire_body)
}

/// Build a cursor update metadata command.
/// Body layout: `[4 consumer_id LE][8 last_acked_seq LE]`.
#[inline]
pub fn build_cursor_update(consumer_id: u32, last_acked_seq: u64) -> Vec<u8> {
    let mut body = Vec::with_capacity(12);
    body.extend_from_slice(&consumer_id.to_le_bytes());
    body.extend_from_slice(&last_acked_seq.to_le_bytes());
    build_command(CMD_CURSOR_UPDATE, &body)
}

const PROGRESS_FIXED: usize = 4 + 8 + 8 + 4;

/// Build a consumer progress metadata command.
pub fn build_consumer_progress(
    consumer_id: u32,
    origin: u64,
    done: u64,
    open: &[u64],
    filters: &[Vec<u8>],
) -> Vec<u8> {
    let named: usize = filters.iter().map(|f| 2 + f.len()).sum();
    let mut body = Vec::with_capacity(PROGRESS_FIXED + 8 * open.len() + named);
    body.extend_from_slice(&consumer_id.to_le_bytes());
    body.extend_from_slice(&origin.to_le_bytes());
    body.extend_from_slice(&done.to_le_bytes());
    body.extend_from_slice(&(open.len() as u32).to_le_bytes());
    for seq in open {
        body.extend_from_slice(&seq.to_le_bytes());
    }
    for filter in filters {
        body.extend_from_slice(&(filter.len() as u16).to_le_bytes());
        body.extend_from_slice(filter);
    }
    build_command(CMD_CONSUMER_PROGRESS, &body)
}

/// View over the body of a [`CMD_CONSUMER_PROGRESS`] command:
/// `[4 consumer_id LE][8 origin LE][8 done LE][4 count LE]([8 seq LE])*([2 len LE][filter])*`.
pub struct ConsumerProgressView<'a> {
    pub consumer_id: u32,
    /// First seq the consumer's deliver policy allowed.
    pub origin: u64,
    /// Everything the filters admit is finished up to here, but for `open`.
    pub done: u64,
    open: &'a [[u8; 8]],
    filters: &'a [u8],
}

impl<'a> ConsumerProgressView<'a> {
    /// `None` when the body is not a whole record.
    pub fn new(body: &'a [u8]) -> Option<Self> {
        let (consumer_id, rest) = body.split_first_chunk::<4>()?;
        let (origin, rest) = rest.split_first_chunk::<8>()?;
        let (done, rest) = rest.split_first_chunk::<8>()?;
        let (count, rest) = rest.split_first_chunk::<4>()?;
        let open = 8usize.checked_mul(u32::from_le_bytes(*count) as usize)?;
        let (open, filters) = rest.split_at_checked(open)?;
        let view = Self {
            consumer_id: u32::from_le_bytes(*consumer_id),
            origin: u64::from_le_bytes(*origin),
            done: u64::from_le_bytes(*done),
            open: open.as_chunks().0,
            filters,
        };
        let named: usize = view.filters().map(|f| 2 + f.len()).sum();
        (named == filters.len()).then_some(view)
    }

    /// Given and not finished, in order.
    pub fn open(&self) -> impl Iterator<Item = u64> + 'a {
        self.open.iter().map(|seq| u64::from_le_bytes(*seq))
    }

    pub fn filters(&self) -> impl Iterator<Item = &'a [u8]> {
        let mut rest = self.filters;
        std::iter::from_fn(move || {
            let (len, tail) = rest.split_first_chunk::<2>()?;
            let (filter, tail) = tail.split_at_checked(u16::from_le_bytes(*len) as usize)?;
            rest = tail;
            Some(filter)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::manager::{
        CreateConsumerFixed, CreateConsumerView, DeleteConsumerAction, DeleteConsumerView,
    };
    use crate::wire::stream::{CreateStreamFixed, CreateStreamView, DeleteStreamView};
    use zerocopy::byteorder::little_endian::{U16, U32, U64};
    use zerocopy::IntoBytes;

    #[test]
    fn roundtrip_create_stream() {
        // Build wire body: CreateStreamFixed + name + filter
        let fixed = CreateStreamFixed {
            name_len: U16::new(6),
            filter_len: U16::new(8),
            max_msgs: U64::new(1_000_000),
            max_bytes: U64::new(1 << 30),
            max_age_secs: U64::new(86400),
            replicas: 1,
            journal_kind: 0,
            retention: 0,
            discard: 0,
            idempotency_window_ms: U32::new(0),
            _pad: U32::new(0),
        };
        let mut body = Vec::new();
        body.extend_from_slice(fixed.as_bytes());
        body.extend_from_slice(b"orders");
        body.extend_from_slice(b"orders.>");

        let cmd = build_create_stream(&body);
        let view = MetadataCommandView::new(&cmd).unwrap();

        assert_eq!(view.command_type(), CMD_CREATE_STREAM);
        let stream_view = CreateStreamView::new(view.body());
        assert_eq!(stream_view.name(), b"orders");
        assert_eq!(stream_view.filter(), b"orders.>");
        assert_eq!(stream_view.max_msgs(), 1_000_000);
        assert_eq!(stream_view.replicas(), 1);
    }

    #[test]
    fn roundtrip_delete_stream() {
        let fixed = crate::wire::stream::DeleteStreamFixed {
            name_len: U16::new(6),
            _pad: [0; 6],
        };
        let mut body = Vec::new();
        body.extend_from_slice(fixed.as_bytes());
        body.extend_from_slice(b"orders");

        let cmd = build_delete_stream(&body);
        let view = MetadataCommandView::new(&cmd).unwrap();

        assert_eq!(view.command_type(), CMD_DELETE_STREAM);
        let del_view = DeleteStreamView::new(view.body());
        assert_eq!(del_view.name(), b"orders");
    }

    #[test]
    fn roundtrip_create_consumer() {
        let fixed = CreateConsumerFixed {
            name_len: U16::new(7),
            subj_len: U16::new(8),
            stream_id: U32::new(42),
            max_inflight: U16::new(100),
            ack_policy: 1,
            deliver_policy: 0,
            deliver_mode: 0,
            _pad: 0,
            group_len: U16::new(0),
            ack_wait_ms: U32::new(30000),
            start_seq: U64::new(0),
        };
        let mut body = Vec::new();
        body.extend_from_slice(fixed.as_bytes());
        body.extend_from_slice(b"worker1"); // name
                                            // group_len=0 → no group bytes
        body.extend_from_slice(b"orders.>"); // subject

        let cmd = build_create_consumer(&body);
        let view = MetadataCommandView::new(&cmd).unwrap();

        assert_eq!(view.command_type(), CMD_CREATE_CONSUMER);
        let cv = CreateConsumerView::new(view.body());
        assert_eq!(cv.stream_id(), 42);
        assert_eq!(cv.name(), b"worker1");
        assert_eq!(cv.subject(), b"orders.>");
        assert_eq!(cv.max_inflight(), 100);
    }

    #[test]
    fn roundtrip_delete_consumer() {
        let fixed = DeleteConsumerAction {
            consumer_id: U32::new(99),
            _pad: U32::new(0),
        };
        let cmd = build_delete_consumer(fixed.as_bytes());
        let view = MetadataCommandView::new(&cmd).unwrap();

        assert_eq!(view.command_type(), CMD_DELETE_CONSUMER);
        let dv = DeleteConsumerView::new(view.body());
        assert_eq!(dv.consumer_id(), 99);
    }

    #[test]
    fn roundtrip_consumer_progress() {
        for filters in [vec![], vec![b"a.>".to_vec(), b"b".to_vec()]] {
            let cmd = build_consumer_progress(7, 3, 99, &[5, 60], &filters);
            let body = MetadataCommandView::new(&cmd).unwrap().body();
            let view = ConsumerProgressView::new(body).unwrap();
            assert_eq!((view.consumer_id, view.origin, view.done), (7, 3, 99));
            assert_eq!(view.open().collect::<Vec<_>>(), [5, 60]);
            assert_eq!(view.filters().collect::<Vec<_>>(), filters);
            assert!(ConsumerProgressView::new(&body[..body.len() - 1]).is_none());
            assert!(ConsumerProgressView::new(&body[..23]).is_none());
        }
    }

    #[test]
    fn empty_buffer_returns_none() {
        assert!(MetadataCommandView::new(&[]).is_none());
    }
}
