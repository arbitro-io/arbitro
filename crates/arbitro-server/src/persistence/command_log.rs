//! The file of the metadata log: commands, one after the other.
//!
//! ```text
//! [4 len_le][4 crc32_le][len bytes payload] ...
//! ```
//!
//! The payload is `[1 command_type][body...]`, see `arbitro_proto::metadata`.
//! What the commands mean is in `catalog/`. Cold path only.

use std::fs::{File, OpenOptions};
use std::io::{self, BufReader, Read, Seek, SeekFrom, Write};
use std::path::PathBuf;

use arbitro_store::replace_file;

use crate::config::FsyncPolicy;

/// Audit #10: longer than any command there is. A length beyond it is not a
/// length, and must not be allocated.
pub const MAX_REPLAY_ENTRY_LEN: usize = 1 << 20;

pub struct CommandLog {
    path: PathBuf,
    /// Opened when there is something to write.
    file: Option<File>,
    /// Where the last whole command ends.
    end: u64,
    /// Behind `end` is half a command. What is written after it is lost.
    torn: bool,
    fsync_policy: FsyncPolicy,
}

impl CommandLog {
    /// Open or create the log at `path`. [`Self::commands`] and then
    /// [`Self::cut_after`] come before anything is written to it.
    pub fn open_with_policy(
        path: impl Into<PathBuf>,
        fsync_policy: FsyncPolicy,
    ) -> io::Result<Self> {
        let path = path.into();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let file = OpenOptions::new().create(true).append(true).open(&path)?;
        let end = file.metadata()?.len();
        Ok(Self { path, file: Some(file), end, torn: false, fsync_policy })
    }

    /// Its size in bytes.
    pub fn size(&self) -> u64 {
        self.end
    }

    /// Everything that was written, from the start. `spare`: nothing after this
    /// command goes by it.
    pub fn commands(&self, spare: fn(&[u8]) -> bool) -> io::Result<Commands> {
        let file = BufReader::new(File::open(&self.path)?);
        Ok(Commands { file, spare, payload: Vec::new(), at: 0, end: 0, missing: None })
    }

    /// Drop what is behind `end`, where [`Commands`] made no sense any more: a
    /// power cut or a full disk leaves half a command there. It goes into a
    /// file of its own.
    pub fn cut_after(&mut self, end: u64) -> io::Result<()> {
        if end >= self.end {
            return Ok(());
        }
        let aside = self.path.with_extension("log.broken");
        tracing::error!(bytes = self.end - end, ?aside, "the metadata log ends broken, cutting it");
        let copied = File::open(&self.path).and_then(|mut log| {
            log.seek(SeekFrom::Start(end))?;
            io::copy(&mut log, &mut File::create(&aside)?)
        });
        if let Err(e) = copied {
            tracing::warn!(error = %e, "the broken end of the metadata log is not kept");
        }
        (self.end, self.torn) = (end, true);
        self.heal()
    }

    /// Write commands after the others, all of them or none.
    pub fn append(&mut self, commands: &[Vec<u8>]) -> io::Result<()> {
        let framed = framed(commands)?;
        self.heal()?;
        if let Err(e) = self.write(&framed) {
            self.torn = true;
            if let Err(e) = self.heal() {
                tracing::error!(error = %e, "the metadata log ends broken, the next write cuts it");
            }
            return Err(e);
        }
        self.end += framed.len() as u64;
        Ok(())
    }

    fn write(&mut self, bytes: &[u8]) -> io::Result<()> {
        let file = match &mut self.file {
            Some(file) => file,
            closed => closed.insert(OpenOptions::new().append(true).open(&self.path)?),
        };
        file.write_all(bytes)?;
        // H17: a RepOk is a promise that the kernel must not break.
        match self.fsync_policy {
            FsyncPolicy::Every => file.sync_data(),
            FsyncPolicy::None => Ok(()),
        }
    }

    fn heal(&mut self) -> io::Result<()> {
        if self.torn {
            // Not through `file`: Windows does not cut what is open to append.
            OpenOptions::new().write(true).open(&self.path)?.set_len(self.end)?;
            self.torn = false;
        }
        Ok(())
    }

    /// Put `commands` in the place of all there is, also when the power goes.
    pub fn rewrite(&mut self, commands: &[Vec<u8>]) -> io::Result<()> {
        let framed = framed(commands)?;
        self.heal()?;
        // The old one is another file after this.
        self.file = None;
        let replaced = replace_file(&self.path, |out| out.write_all(&framed));
        self.end = std::fs::metadata(&self.path)?.len();
        replaced
    }
}

fn framed(commands: &[Vec<u8>]) -> io::Result<Vec<u8>> {
    let mut out = Vec::with_capacity(commands.iter().map(|c| 8 + c.len()).sum());
    for command in commands {
        if command.is_empty() || command.len() > MAX_REPLAY_ENTRY_LEN {
            let why = format!("a metadata command of {} bytes", command.len());
            return Err(io::Error::new(io::ErrorKind::InvalidInput, why));
        }
        out.extend_from_slice(&(command.len() as u32).to_le_bytes());
        out.extend_from_slice(&crc32fast::hash(command).to_le_bytes());
        out.extend_from_slice(command);
    }
    Ok(out)
}

/// The commands of a log, in the order they were written.
pub struct Commands {
    file: BufReader<File>,
    spare: fn(&[u8]) -> bool,
    payload: Vec<u8>,
    at: u64,
    end: u64,
    /// Where a broken one ends that is not spare.
    missing: Option<u64>,
}

impl Commands {
    /// `None` at the end, or where the file makes no sense any more. An error
    /// when one is missing before others.
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> io::Result<Option<&[u8]>> {
        loop {
            let Some(len) = self.word()? else {
                return Ok(None);
            };
            // Zeros are what a power cut leaves of a file that had grown.
            if len == 0 {
                continue;
            }
            if len as usize > MAX_REPLAY_ENTRY_LEN {
                tracing::warn!(len, at = self.at, "no command of the metadata log is that long");
                return Ok(None);
            }
            let Some(crc) = self.word()? else {
                return Ok(None);
            };
            let mut payload = std::mem::take(&mut self.payload);
            payload.resize(len as usize, 0);
            let whole = self.fill(&mut payload)?;
            self.payload = payload;
            if !whole {
                return Ok(None);
            }
            if crc32fast::hash(&self.payload) == crc {
                break;
            }
            tracing::error!(at = self.at, "a command of the metadata log is broken, skipping it");
            if !(self.spare)(&self.payload) {
                self.missing.get_or_insert(self.at);
            }
        }
        if let Some(at) = self.missing {
            let why = format!("the command before byte {at} is broken, and the next ones need it");
            return Err(io::Error::new(io::ErrorKind::InvalidData, why));
        }
        self.end = self.at;
        Ok(Some(&self.payload))
    }

    /// Where the last command that made sense ends.
    pub fn end(&self) -> u64 {
        self.end
    }

    fn word(&mut self) -> io::Result<Option<u32>> {
        let mut word = [0; 4];
        Ok(self.fill(&mut word)?.then(|| u32::from_le_bytes(word)))
    }

    /// `false`: the file ends before `buf` is full.
    fn fill(&mut self, buf: &mut [u8]) -> io::Result<bool> {
        match self.file.read_exact(buf) {
            Ok(()) => self.at += buf.len() as u64,
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(false),
            Err(e) => return Err(e),
        }
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    fn open(dir: &Path) -> CommandLog {
        CommandLog::open_with_policy(dir.join("metadata.log"), FsyncPolicy::None).unwrap()
    }

    /// Open it as a start of the broker does.
    fn read(dir: &Path) -> (CommandLog, Vec<Vec<u8>>) {
        let mut log = open(dir);
        let (mut commands, mut all) = (log.commands(|_| true).unwrap(), Vec::new());
        while let Some(command) = commands.next().unwrap() {
            all.push(command.to_vec());
        }
        log.cut_after(commands.end()).unwrap();
        (log, all)
    }

    fn add_bytes(dir: &Path, bytes: &[u8]) {
        let mut file = OpenOptions::new().append(true).open(dir.join("metadata.log")).unwrap();
        file.write_all(bytes).unwrap();
    }

    fn commands(names: &[&str]) -> Vec<Vec<u8>> {
        names.iter().map(|n| n.as_bytes().to_vec()).collect()
    }

    /// Whatever is behind the last whole command, the next one is found.
    #[test]
    fn what_is_written_after_a_broken_end_is_read_back() {
        let half = |len: u32| [&len.to_le_bytes()[..], &7u32.to_le_bytes(), b"half"].concat();
        let wrong_crc = half(4);
        // Audit #10: the last one declares 4 GiB, which nobody may allocate.
        for end in [vec![], vec![9], vec![0; 11], half(100), wrong_crc, half(u32::MAX)] {
            let dir = tempfile::tempdir().unwrap();
            open(dir.path()).append(&commands(&["one", "two"])).unwrap();
            add_bytes(dir.path(), &end);
            let (mut log, all) = read(dir.path());
            assert_eq!(all, commands(&["one", "two"]), "after {end:?}");
            log.append(&commands(&["three"])).unwrap();
            assert_eq!(read(dir.path()).1, commands(&["one", "two", "three"]), "after {end:?}");
        }
    }

    #[test]
    fn a_broken_command_in_the_middle_costs_only_itself() {
        let dir = tempfile::tempdir().unwrap();
        open(dir.path()).append(&commands(&["one", "two", "three"])).unwrap();
        let path = dir.path().join("metadata.log");
        let mut bytes = std::fs::read(&path).unwrap();
        bytes[8 + 3 + 8] ^= 1;
        std::fs::write(&path, bytes).unwrap();
        assert_eq!(read(dir.path()).1, commands(&["one", "three"]));
        // Unless the next ones go by it.
        let mut all = open(dir.path()).commands(|_| false).unwrap();
        assert_eq!(all.next().unwrap(), Some(&b"one"[..]));
        assert_eq!(all.next().unwrap_err().kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn a_rewritten_log_goes_on_from_there() {
        let dir = tempfile::tempdir().unwrap();
        let mut log = open(dir.path());
        log.append(&commands(&["one", "two", "three"])).unwrap();
        log.rewrite(&commands(&["all"])).unwrap();
        assert_eq!(log.size(), 11);
        log.append(&commands(&["four"])).unwrap();
        assert_eq!(read(dir.path()).1, commands(&["all", "four"]));
    }

    /// A length that reading refuses would hide everything after it.
    #[test]
    fn a_command_too_long_to_be_read_back_is_not_written() {
        let dir = tempfile::tempdir().unwrap();
        let mut log = open(dir.path());
        let huge = vec![vec![1; MAX_REPLAY_ENTRY_LEN + 1]];
        assert_eq!(log.append(&huge).unwrap_err().kind(), io::ErrorKind::InvalidInput);
        assert_eq!(log.size(), 0);
    }
}
