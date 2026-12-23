//! `delayed.log`: the messages that wait, for the next start of the broker.

use std::fs::{File, OpenOptions};
use std::io::{self, BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use arbitro_store::EntryRef;
use zerocopy::byteorder::little_endian::{U16, U32, U64};
use zerocopy::{FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned};

use super::journal::Waiting;
use crate::config::FsyncPolicy;
use crate::persistence::durable_file::replace_file;

/// In front of each message's subject and payload.
#[derive(FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
#[repr(C)]
struct Header {
    /// Never 0: a page that a power cut left empty is not a message.
    deliver_at_ms: U64,
    stream_id: U32,
    subject_len: U16,
    payload_len: U32,
    flags: u8,
    done: u8,
}
const HEADER: usize = size_of::<Header>();
const _: () = assert!(HEADER == 20);
const DONE_AT: u64 = std::mem::offset_of!(Header, done) as u64;

/// Done records are cleaned out once they take more than this, and more than
/// the ones that wait.
const MAX_DONE_BYTES: u64 = 1 << 20;

/// Where in the log a message is.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct Record {
    offset: u64,
    len: u64,
}

pub(super) struct DelayedLog {
    path: PathBuf,
    file: File,
    fsync: FsyncPolicy,
    /// Where the next record goes.
    end: u64,
    done_bytes: u64,
    buf: Vec<u8>,
}

impl DelayedLog {
    /// Open the log and give every message that still waits to `each`.
    pub fn open(
        dir: &Path,
        fsync: FsyncPolicy,
        mut each: impl FnMut(EntryRef<'_>, Record),
    ) -> io::Result<Self> {
        std::fs::create_dir_all(dir)?;
        let path = dir.join("delayed.log");
        let mut log = Self {
            file: open_file(&path)?,
            path,
            fsync,
            end: 0,
            done_bytes: 0,
            buf: Vec::new(),
        };
        let size = log.file.metadata()?.len();
        let mut input = BufReader::new(&log.file);
        while let Some(done) = read_record(&mut input, size - log.end, &mut log.buf)? {
            let record = Record {
                offset: log.end,
                len: log.buf.len() as u64,
            };
            match decode(&log.buf).filter(|_| !done) {
                Some(entry) => each(entry, record),
                None => log.done_bytes += record.len,
            }
            log.end += record.len;
        }
        if log.end < size {
            // The broker died before it answered the publisher.
            tracing::warn!(at = log.end, size, "delayed.log ends in half a record");
            log.file.set_len(log.end)?;
        }
        Ok(log)
    }

    pub fn append(&mut self, entry: &EntryRef<'_>) -> io::Result<Record> {
        self.buf.clear();
        encode(&mut self.buf, entry);
        self.file.seek(SeekFrom::Start(self.end))?;
        let written = self.file.write_all(&self.buf).and_then(|()| self.sync());
        if let Err(e) = written {
            // The publisher hears it was refused: it must not come back.
            self.file.set_len(self.end)?;
            return Err(e);
        }
        let record = Record {
            offset: self.end,
            len: self.buf.len() as u64,
        };
        self.end += record.len;
        Ok(record)
    }

    pub fn mark_done(&mut self, records: &[Record]) -> io::Result<()> {
        for record in records {
            self.file.seek(SeekFrom::Start(record.offset + DONE_AT))?;
            self.file.write_all(&[1])?;
            self.done_bytes += record.len;
        }
        self.sync()
    }

    pub fn needs_cleaning(&self) -> bool {
        self.done_bytes > MAX_DONE_BYTES.max(self.end - self.done_bytes)
    }

    /// Nothing waits any more.
    pub fn clear(&mut self) -> io::Result<()> {
        self.file.set_len(0)?;
        (self.end, self.done_bytes) = (0, 0);
        self.sync()
    }

    /// Keep only `waiting`, whose records move.
    pub fn rewrite(&mut self, mut waiting: Vec<&mut Waiting>) -> io::Result<()> {
        let buf = &mut self.buf;
        replace_file(&self.path, |out| {
            for message in &waiting {
                buf.clear();
                encode(buf, &message.entry());
                out.write_all(buf)?;
            }
            Ok(())
        })?;
        self.file = open_file(&self.path)?;
        (self.end, self.done_bytes) = (0, 0);
        for message in &mut waiting {
            let len = (HEADER + message.size()) as u64;
            message.record = Record {
                offset: self.end,
                len,
            };
            self.end += len;
        }
        Ok(())
    }

    fn sync(&self) -> io::Result<()> {
        match self.fsync {
            FsyncPolicy::Every => self.file.sync_data(),
            FsyncPolicy::None => Ok(()),
        }
    }
}

fn open_file(path: &Path) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.create(true).truncate(false).read(true).write(true).open(path)
}

fn encode(buf: &mut Vec<u8>, entry: &EntryRef<'_>) {
    let header = Header {
        deliver_at_ms: entry.deliver_at_ms.into(),
        stream_id: entry.stream_id.into(),
        subject_len: (entry.subject.len() as u16).into(),
        payload_len: (entry.payload.len() as u32).into(),
        flags: entry.flags,
        done: 0,
    };
    buf.extend_from_slice(header.as_bytes());
    buf.extend_from_slice(entry.subject);
    buf.extend_from_slice(entry.payload);
}

/// Read the next record into `buf` and say whether it is done. `None` if there
/// is no whole one in the `left` bytes.
fn read_record(input: &mut impl Read, left: u64, buf: &mut Vec<u8>) -> io::Result<Option<bool>> {
    if left < HEADER as u64 {
        return Ok(None);
    }
    buf.resize(HEADER, 0);
    input.read_exact(buf)?;
    let Ok(header) = Header::ref_from_bytes(buf) else {
        return Ok(None);
    };
    let body = u64::from(header.subject_len.get()) + u64::from(header.payload_len.get());
    let done = header.done != 0;
    if header.deliver_at_ms.get() == 0 || left - (HEADER as u64) < body {
        return Ok(None);
    }
    buf.resize(HEADER + body as usize, 0);
    input.read_exact(&mut buf[HEADER..])?;
    Ok(Some(done))
}

fn decode(record: &[u8]) -> Option<EntryRef<'_>> {
    let (header, body) = Header::ref_from_prefix(record).ok()?;
    let (subject, payload) = body.split_at_checked(header.subject_len.get().into())?;
    Some(EntryRef {
        stream_id: header.stream_id.get(),
        subject,
        payload,
        flags: header.flags,
        deliver_at_ms: header.deliver_at_ms.get(),
    })
}
