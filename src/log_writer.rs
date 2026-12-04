use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard};

use anyhow::Context;
use tracing_subscriber::fmt::MakeWriter;

/// 日志文件默认最大容量：30 MiB
pub const MAX_LOG_FILE_SIZE: u64 = 30 * 1024 * 1024;

/// 压缩移动文件数据块时的固定缓冲区大小（64 KiB），避免大内存峰值
const COPY_BUF_SIZE: usize = 64 * 1024;

/// 查找换行符对齐位置时的最大向后扫描字节数（64 KiB）
const NEWLINE_SCAN_LIMIT: usize = 64 * 1024;

/// 供 `tracing_subscriber` 使用的线程安全日志文件写入工厂
#[derive(Clone)]
pub struct RotatingFileMakeWriter {
    inner: Arc<Mutex<RotatingLogFile>>,
}

impl RotatingFileMakeWriter {
    /// 打开或创建指定路径的日志文件，并限制文件最大字节数为 `max_size`
    pub fn new(path: &Path, max_size: u64) -> anyhow::Result<Self> {
        let file = RotatingLogFile::open(path, max_size)
            .with_context(|| format!("failed to open log file: {}", path.display()))?;
        Ok(Self {
            inner: Arc::new(Mutex::new(file)),
        })
    }
}

/// 持有互斥锁守卫的单次写入句柄
pub struct RotatingFileGuard<'a> {
    guard: MutexGuard<'a, RotatingLogFile>,
}

impl Write for RotatingFileGuard<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.guard.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.guard.flush()
    }
}

impl<'a> MakeWriter<'a> for RotatingFileMakeWriter {
    type Writer = RotatingFileGuard<'a>;

    fn make_writer(&'a self) -> Self::Writer {
        let guard = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        RotatingFileGuard { guard }
    }
}

/// 固定大小上限的日志文件：超出 `max_size` 时淘汰最早的旧日志并覆盖重写
pub struct RotatingLogFile {
    file: File,
    max_size: u64,
    current_size: u64,
}

impl RotatingLogFile {
    /// 打开或创建日志文件；若已有文件已超出 `max_size`，启动时立即裁剪旧内容
    pub fn open(path: &Path, max_size: u64) -> io::Result<Self> {
        assert!(max_size > 0, "max_size must be greater than 0");
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)?;
        }

        // 注意：不能使用 `.append(true)`，否则 POSIX 系统下每次 write 都会强制追加到文件末尾，
        // 导致覆盖重写旧日志时的 seek(0) 失效。
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .open(path)?;

        let initial_size = file.metadata()?.len();
        let mut logger = Self {
            file,
            max_size,
            current_size: initial_size,
        };

        if initial_size > max_size {
            let target_keep = max_size * 2 / 3;
            logger.compact_to(target_keep)?;
        } else {
            logger.file.seek(SeekFrom::Start(initial_size))?;
        }

        Ok(logger)
    }

    /// 丢弃文件前部的旧日志，使剩余大小不超过 `target_keep`，并将文件指针置于新末尾
    fn compact_to(&mut self, target_keep: u64) -> io::Result<()> {
        if self.current_size <= target_keep {
            self.file.seek(SeekFrom::Start(self.current_size))?;
            return Ok(());
        }

        if target_keep == 0 {
            self.file.seek(SeekFrom::Start(0))?;
            self.file.set_len(0)?;
            self.current_size = 0;
            return Ok(());
        }

        let min_discard = self.current_size - target_keep;
        let cut_offset = self.find_aligned_cut_offset(min_discard)?;

        if cut_offset >= self.current_size {
            self.file.seek(SeekFrom::Start(0))?;
            self.file.set_len(0)?;
            self.current_size = 0;
            return Ok(());
        }

        let mut copy_buf = vec![0u8; COPY_BUF_SIZE];
        let mut read_pos = cut_offset;
        let mut write_pos = 0u64;

        while read_pos < self.current_size {
            let to_read = ((self.current_size - read_pos) as usize).min(COPY_BUF_SIZE);
            self.file.seek(SeekFrom::Start(read_pos))?;
            let n = self.file.read(&mut copy_buf[..to_read])?;
            if n == 0 {
                break;
            }
            self.file.seek(SeekFrom::Start(write_pos))?;
            self.file.write_all(&copy_buf[..n])?;
            read_pos += n as u64;
            write_pos += n as u64;
        }

        self.file.set_len(write_pos)?;
        self.file.seek(SeekFrom::Start(write_pos))?;
        self.current_size = write_pos;
        Ok(())
    }

    /// 从 `min_discard` 起向后查找最近的换行符，尽量保证保留下来的首行日志完整
    fn find_aligned_cut_offset(&mut self, min_discard: u64) -> io::Result<u64> {
        let remaining = self.current_size.saturating_sub(min_discard);
        let scan_len = (remaining as usize).min(NEWLINE_SCAN_LIMIT);
        if scan_len == 0 {
            return Ok(min_discard);
        }

        let mut scan_buf = vec![0u8; scan_len];
        self.file.seek(SeekFrom::Start(min_discard))?;
        let mut total_read = 0usize;
        while total_read < scan_len {
            let n = self.file.read(&mut scan_buf[total_read..scan_len])?;
            if n == 0 {
                break;
            }
            if let Some(pos) = scan_buf[total_read..total_read + n]
                .iter()
                .position(|&b| b == b'\n')
            {
                return Ok(min_discard + (total_read + pos + 1) as u64);
            }
            total_read += n;
        }

        Ok(min_discard)
    }
}

impl Write for RotatingLogFile {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }

        let incoming_len = buf.len() as u64;
        if incoming_len >= self.max_size {
            let max_usize = self.max_size as usize;
            let min_start = buf.len() - max_usize;
            let slice = &buf[min_start..];
            let aligned = if min_start > 0 {
                match slice.iter().position(|&b| b == b'\n') {
                    Some(pos) if pos + 1 < slice.len() => &slice[pos + 1..],
                    _ => slice,
                }
            } else {
                slice
            };

            self.file.seek(SeekFrom::Start(0))?;
            self.file.write_all(aligned)?;
            let new_len = aligned.len() as u64;
            self.file.set_len(new_len)?;
            self.current_size = new_len;
            return Ok(buf.len());
        }

        if self.current_size + incoming_len > self.max_size {
            // 触发淘汰时保留约 2/3 容量的新日志，避免每次写入都频繁移动文件块
            let target_keep = (self.max_size * 2 / 3).min(self.max_size - incoming_len);
            self.compact_to(target_keep)?;
        }

        self.file.write_all(buf)?;
        self.current_size += incoming_len;
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn unique_temp_log_path(tag: &str) -> std::path::PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!(
            "quarkdrive_webdav_log_test_{}_{}_{}.log",
            tag,
            std::process::id(),
            nanos
        ))
    }

    #[test]
    fn test_overwrites_old_logs_when_exceeding_max_size() {
        let path = unique_temp_log_path("overwrite");
        {
            // 上限设为 100 字节，每行 25 字节
            let mut logger = RotatingLogFile::open(&path, 100).unwrap();
            for i in 1..=6 {
                let line = format!("line-{:02}-abcdefghijklmnop\n", i);
                assert_eq!(line.len(), 25);
                logger.write_all(line.as_bytes()).unwrap();

                let metadata = fs::metadata(&path).unwrap();
                assert!(
                    metadata.len() <= 100,
                    "log file size {} exceeded 100 bytes at step {}",
                    metadata.len(),
                    i
                );
            }
        }

        let content = fs::read_to_string(&path).unwrap();
        assert!(content.len() <= 100);
        // 旧日志已被覆盖淘汰，最新日志完整保留
        assert!(!content.contains("line-01-"));
        assert!(!content.contains("line-02-"));
        assert!(content.contains("line-05-"));
        assert!(content.contains("line-06-"));
        // 首行对齐完整，没有半截残留
        assert!(content.starts_with("line-"));

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn test_single_oversized_write_stays_within_limit() {
        let path = unique_temp_log_path("oversized");
        {
            let mut logger = RotatingLogFile::open(&path, 50).unwrap();
            logger.write_all(b"old-line\n").unwrap();
            let big = b"first-part-1234567890\nsecond-part-1234567890\nthird-part-end\n";
            assert!(big.len() > 50);
            logger.write_all(big).unwrap();
        }

        let content = fs::read_to_string(&path).unwrap();
        assert!(content.len() <= 50);
        assert!(!content.contains("old-line"));
        assert!(content.ends_with("third-part-end\n"));

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn test_existing_oversized_file_compacted_on_open() {
        let path = unique_temp_log_path("startup_compact");
        let initial = (1..=10)
            .map(|i| format!("entry-{:02}-0123456789\n", i))
            .collect::<String>();
        fs::write(&path, &initial).unwrap();
        assert!(fs::metadata(&path).unwrap().len() > 80);

        {
            let mut logger = RotatingLogFile::open(&path, 80).unwrap();
            logger.write_all(b"entry-11-0123456789\n").unwrap();
        }

        let content = fs::read_to_string(&path).unwrap();
        assert!(content.len() <= 80);
        assert!(!content.contains("entry-01-"));
        assert!(content.contains("entry-10-"));
        assert!(content.contains("entry-11-"));

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn test_tracing_subscriber_make_writer_integration() {
        let path = unique_temp_log_path("tracing_integration");
        let writer = RotatingFileMakeWriter::new(&path, 250).unwrap();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .without_time()
            .with_writer(writer)
            .finish();

        tracing::subscriber::with_default(subscriber, || {
            for i in 1..=10 {
                tracing::info!("message_index={:02}", i);
            }
        });

        let metadata = fs::metadata(&path).unwrap();
        assert!(metadata.len() <= 250);
        let content = fs::read_to_string(&path).unwrap();
        assert!(!content.contains("message_index=01"));
        assert!(content.contains("message_index=10"));
        assert!(!content.contains('\x1b'));

        let _ = fs::remove_file(&path);
    }
}
