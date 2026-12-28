//! Single-writer durable records for submission attempts, separate from fills.
use std::{
    fs::{File, OpenOptions},
    io::{self, BufRead, BufReader, Write},
    path::Path,
};

pub struct SubmissionLog {
    file: File,
    failed: bool,
}

impl SubmissionLog {
    /// Keep the file locked through replay and every later append. The parent
    /// directory must already exist on a filesystem supporting durable sync.
    pub fn open(path: &Path, mut replay: impl FnMut(&[u8]) -> io::Result<()>) -> io::Result<Self> {
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(path)?;
        file.try_lock()?;
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        File::open(parent)?.sync_all()?;
        let mut reader = BufReader::new(&file);
        let mut line = Vec::new();
        loop {
            line.clear();
            if reader.read_until(b'\n', &mut line)? == 0 {
                break;
            }
            if line.pop() != Some(b'\n') || line.is_empty() {
                return Err(io::Error::other("incomplete submission record"));
            }
            replay(&line)?;
        }
        file.sync_all()?;
        Ok(Self {
            file,
            failed: false,
        })
    }

    /// After an I/O failure, force a fresh replay before allowing any writes.
    pub fn append(&mut self, record: &[u8]) -> io::Result<()> {
        if self.failed || record.is_empty() || record.contains(&b'\n') {
            return Err(io::Error::other(
                "submission log unavailable or invalid record",
            ));
        }
        self.failed = true;
        self.file.write_all(record)?;
        self.file.write_all(b"\n")?;
        self.file.sync_all()?;
        self.failed = false;
        Ok(())
    }
}
