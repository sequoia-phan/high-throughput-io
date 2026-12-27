//! The log files on disk: naming, rotation by day and size, and retention.
//!
//! The first file of a day is `app_YYYY-MM-DD.log`, later ones are
//! `app_YYYY-MM-DD.N.log`. Other files in the directory are never touched.

use crate::metrics;
use chrono::NaiveDate;
use std::io::{Error, Result, SeekFrom};
use std::path::{Path, PathBuf};
use std::time::Instant;
use tokio::fs::{File, OpenOptions};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// A file that reached this size is closed and a new one is started.
    pub max_file_bytes: u64,
    /// The oldest files are deleted so that all of them together, including a
    /// full current file, stay within this size.
    pub max_total_bytes: u64,
}

/// Position of a file in the sequence; orders files from oldest to newest.
type Key = (NaiveDate, u32);

fn file_name((date, n): Key) -> String {
    match n {
        0 => format!("app_{date}.log"),
        n => format!("app_{date}.{n}.log"),
    }
}

fn parse_name(name: &str) -> Option<Key> {
    let stem = name.strip_prefix("app_")?.strip_suffix(".log")?;
    let (date, n) = match stem.split_once('.') {
        Some((date, n)) => (date, n.parse().ok().filter(|n| *n > 0)?),
        None => (stem, 0),
    };
    let key = (date.parse().ok()?, n);
    (file_name(key) == name).then_some(key)
}

struct Active {
    key: Key,
    file: File,
    len: u64,
}

pub struct LogFiles {
    dir: PathBuf,
    limits: Limits,
    active: Option<Active>,
}

impl LogFiles {
    pub fn new(dir: PathBuf, limits: Limits) -> Self {
        Self {
            dir,
            limits,
            active: None,
        }
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Appends one line and flushes it to the file (no fsync), rotating first
    /// if needed. On error nothing of the line stays in the file, so the
    /// sender can safely retry it.
    pub async fn append(
        &mut self,
        line: &str,
        today: NaiveDate,
    ) -> std::result::Result<(), String> {
        self.prepare(today).await.map_err(|e| {
            metrics::RUST_DISK_WRITE_FAILURES_TOTAL.inc();
            format!("open log file in {}: {e}", self.dir.display())
        })?;
        let active = self.active.as_mut().expect("prepare opened a file");

        if let Err(e) = active.file.write_all(line.as_bytes()).await {
            metrics::RUST_DISK_WRITE_FAILURES_TOTAL.inc();
            self.discard_partial_write().await;
            return Err(format!("write: {e}"));
        }
        let started = Instant::now();
        if let Err(e) = active.file.flush().await {
            metrics::RUST_DISK_FLUSH_FAILURES_TOTAL.inc();
            self.discard_partial_write().await;
            return Err(format!("flush: {e}"));
        }
        metrics::RUST_DISK_FLUSH_DURATION.observe(started.elapsed().as_secs_f64());
        active.len += line.len() as u64;
        Ok(())
    }

    /// Makes sure a file for `today` with room left is open.
    pub async fn prepare(&mut self, today: NaiveDate) -> Result<()> {
        // A clock that steps back must not reopen an older file.
        let key = match &self.active {
            Some(a) if a.key.0 >= today && a.len < self.limits.max_file_bytes => return Ok(()),
            Some(a) if a.key.0 >= today => (a.key.0, a.key.1 + 1),
            _ => self.latest_for(today)?,
        };
        let mut next = self.open(key).await?;
        if next.len >= self.limits.max_file_bytes {
            next = self.open((key.0, key.1 + 1)).await?;
        }
        self.close().await?;
        log_info!("log file opened", "file": file_name(next.key), "bytes": next.len);
        self.active = Some(next);
        self.delete_oldest();
        Ok(())
    }

    /// Fsyncs and closes the current file, if any.
    pub async fn close(&mut self) -> Result<()> {
        match self.active.take() {
            Some(a) => a.file.sync_all().await,
            None => Ok(()),
        }
    }

    async fn open(&self, key: Key) -> Result<Active> {
        let mut file = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(self.dir.join(file_name(key)))
            .await?;
        let mut len = file.metadata().await?.len();
        if len > 0 {
            // A crash can leave a partial last line; end it so that the next
            // record starts on its own line.
            file.seek(SeekFrom::End(-1)).await?;
            if file.read_u8().await? != b'\n' {
                file.write_all(b"\n").await?;
                file.flush().await?;
                len += 1;
            }
        }
        Ok(Active { key, file, len })
    }

    /// Cuts the file back to its last complete record and closes it; the next
    /// append opens it again.
    async fn discard_partial_write(&mut self) {
        if let Some(a) = self.active.take()
            && let Err(e) = a.file.set_len(a.len).await
        {
            log_warn!("could not remove a partial record", "file": file_name(a.key), "error": e.to_string());
        }
    }

    /// All log files from oldest to newest, with their sizes.
    fn list(&self) -> Result<Vec<(Key, u64)>> {
        let mut files = Vec::new();
        for entry in std::fs::read_dir(&self.dir)? {
            let entry = entry?;
            if let Some(key) = entry.file_name().to_str().and_then(parse_name)
                && entry.file_type()?.is_file()
            {
                files.push((key, entry.metadata()?.len()));
            }
        }
        files.sort_unstable();
        Ok(files)
    }

    fn latest_for(&self, date: NaiveDate) -> Result<Key> {
        let n = self
            .list()?
            .iter()
            .filter(|(k, _)| k.0 == date)
            .map(|(k, _)| k.1)
            .max();
        Ok((date, n.unwrap_or(0)))
    }

    /// Deletes the oldest closed files until the rest fit in the total limit
    /// next to a full current file. Failures are logged: they must not stop
    /// new records from being written.
    fn delete_oldest(&self) {
        if let Err(e) = self.try_delete_oldest() {
            log_error!("log retention failed", "dir": self.dir.display().to_string(), "error": e.to_string());
        }
    }

    fn try_delete_oldest(&self) -> std::result::Result<(), Error> {
        let active = self.active.as_ref().map(|a| a.key);
        let closed: Vec<_> = self
            .list()?
            .into_iter()
            .filter(|(k, _)| Some(*k) != active)
            .collect();
        let budget = self
            .limits
            .max_total_bytes
            .saturating_sub(self.limits.max_file_bytes);
        let mut total: u64 = closed.iter().map(|(_, len)| len).sum();
        for (key, len) in closed {
            if total <= budget {
                break;
            }
            std::fs::remove_file(self.dir.join(file_name(key)))?;
            total -= len;
            metrics::RUST_LOG_FILES_DELETED_TOTAL.inc();
            log_warn!("deleted old log file to stay within the size limit", "file": file_name(key), "bytes": len);
        }
        Ok(())
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    pub fn temp_dir(name: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("rust_engine_test_{}_{}", name, std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn day(d: u32) -> NaiveDate {
        NaiveDate::from_ymd_opt(2026, 12, d).unwrap()
    }

    fn logs(dir: &Path, file: u64, total: u64) -> LogFiles {
        LogFiles::new(
            dir.into(),
            Limits {
                max_file_bytes: file,
                max_total_bytes: total,
            },
        )
    }

    fn names(dir: &Path) -> Vec<String> {
        let mut v: Vec<_> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        v.sort();
        v
    }

    fn read(dir: &Path, name: &str) -> String {
        std::fs::read_to_string(dir.join(name)).unwrap()
    }

    #[test]
    fn parses_only_its_own_names() {
        for key in [(day(1), 0), (day(31), 12)] {
            assert_eq!(parse_name(&file_name(key)), Some(key));
        }
        for other in [
            "app_2026-12-01.0.log",
            "app_2026-12-01.log.gz",
            "app_x.log",
            "notes.log",
            "app_2026-12-01.01.log",
        ] {
            assert_eq!(parse_name(other), None, "{other}");
        }
    }

    #[tokio::test]
    async fn rotates_by_size_and_day() {
        let dir = temp_dir("rotate");
        let mut l = logs(&dir, 10, 1000);
        for (line, d) in [("aaaa\n", 1), ("bbbb\n", 1), ("cccc\n", 1), ("dddd\n", 2)] {
            l.append(line, day(d)).await.unwrap();
        }
        assert_eq!(read(&dir, "app_2026-12-01.log"), "aaaa\nbbbb\n");
        assert_eq!(read(&dir, "app_2026-12-01.1.log"), "cccc\n");
        assert_eq!(read(&dir, "app_2026-12-02.log"), "dddd\n");
    }

    #[tokio::test]
    async fn restart_continues_the_newest_file_and_ends_a_torn_line() {
        let dir = temp_dir("restart");
        std::fs::write(dir.join("app_2026-12-01.log"), "full file\n").unwrap();
        std::fs::write(dir.join("app_2026-12-01.1.log"), "torn").unwrap();
        logs(&dir, 10, 1000).append("new\n", day(1)).await.unwrap();
        assert_eq!(read(&dir, "app_2026-12-01.1.log"), "torn\nnew\n");
    }

    #[tokio::test]
    async fn deletes_oldest_files_only() {
        let dir = temp_dir("retention");
        for name in [
            "app_2026-11-01.log",
            "app_2026-12-01.log",
            "app_2026-12-01.2.log",
            "app_2026-12-01.10.log",
            "keep.txt",
        ] {
            std::fs::write(dir.join(name), "0123456789").unwrap();
        }
        // 30 bytes in total, 10 reserved for the current file: two may stay.
        logs(&dir, 10, 30).append("x\n", day(2)).await.unwrap();
        assert_eq!(
            names(&dir),
            [
                "app_2026-12-01.10.log",
                "app_2026-12-01.2.log",
                "app_2026-12-02.log",
                "keep.txt"
            ]
        );
    }

    #[tokio::test]
    async fn clock_step_back_keeps_the_current_file() {
        let dir = temp_dir("clock");
        let mut l = logs(&dir, 100, 1000);
        l.append("a\n", day(2)).await.unwrap();
        l.append("b\n", day(1)).await.unwrap();
        assert_eq!(names(&dir), ["app_2026-12-02.log"]);
    }

    #[tokio::test]
    async fn failed_write_leaves_no_partial_record() {
        let dir = temp_dir("partial");
        let mut l = logs(&dir, 100, 1000);
        l.append("good\n", day(1)).await.unwrap();
        l.active
            .as_mut()
            .unwrap()
            .file
            .write_all(b"par")
            .await
            .unwrap();
        l.active.as_mut().unwrap().file.flush().await.unwrap();
        l.discard_partial_write().await;
        l.append("next\n", day(1)).await.unwrap();
        assert_eq!(read(&dir, "app_2026-12-01.log"), "good\nnext\n");
    }
}
