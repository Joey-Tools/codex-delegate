use std::fs::{File, OpenOptions};
use std::io::{self, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;
use std::thread;
use std::time::{Duration, Instant};

use chrono::Utc;
use serde_json::json;

pub struct Locks {
    _files: Vec<HeldLock>,
}

struct HeldLock(File);

impl Drop for HeldLock {
    fn drop(&mut self) {
        unsafe { libc::flock(self.0.as_raw_fd(), libc::LOCK_UN) };
    }
}

impl Locks {
    pub fn acquire(
        directory: &Path,
        keys: &[String],
        job_id: &str,
        deadline: Instant,
    ) -> io::Result<Self> {
        loop {
            if let Some(locks) = Self::try_acquire(directory, keys, job_id)? {
                return Ok(locks);
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "lock acquisition timed out",
                ));
            }
            thread::sleep(remaining.min(Duration::from_millis(20)));
        }
    }

    pub fn try_acquire(
        directory: &Path,
        keys: &[String],
        job_id: &str,
    ) -> io::Result<Option<Self>> {
        let mut keys = keys.to_vec();
        keys.sort_unstable();
        keys.dedup();
        let mut files = Vec::with_capacity(keys.len());
        for key in keys {
            if key.is_empty()
                || key.len() > 240
                || !key
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_%".contains(&b))
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "invalid lock key",
                ));
            }

            let file = OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .mode(0o600)
                .custom_flags(libc::O_CLOEXEC | libc::O_NOFOLLOW | libc::O_NONBLOCK)
                .open(directory.join(format!("{key}.lock")))?;
            if !file.metadata()?.is_file() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "expected a regular lock file",
                ));
            }
            loop {
                if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0 {
                    break;
                }
                let error = io::Error::last_os_error();
                match error.kind() {
                    io::ErrorKind::Interrupted => continue,
                    io::ErrorKind::WouldBlock => return Ok(None),
                    _ => return Err(error),
                }
            }
            let mut held = HeldLock(file);
            held.0.set_len(0)?;
            writeln!(
                held.0,
                "{}",
                json!({"pid": std::process::id(), "job_id": job_id, "acquired_at": Utc::now()})
            )?;
            files.push(held);
        }
        Ok(Some(Self { _files: files }))
    }
}

pub fn resource_key(key: &str) -> io::Result<String> {
    use std::fmt::Write as _;
    if key.trim().is_empty() || key.len() > 75 || key.contains('\0') {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "resource key must contain 1–75 UTF-8 bytes",
        ));
    }
    let mut result = String::from("resource-");
    for byte in key.bytes() {
        if byte.is_ascii_alphanumeric() || b"-_".contains(&byte) {
            result.push(char::from(byte));
        } else {
            write!(result, "%{byte:02X}").expect("writing to a String");
        }
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::MetadataExt;
    use std::sync::{Arc, Barrier};

    #[test]
    fn reversed_lock_sets_complete_concurrently() {
        let directory = tempfile::tempdir().unwrap();
        let barrier = Arc::new(Barrier::new(2));
        thread::scope(|scope| {
            for keys in [["thread-t", "resource-r"], ["resource-r", "thread-t"]] {
                let barrier = Arc::clone(&barrier);
                let path = directory.path();
                scope.spawn(move || {
                    let keys = keys.map(str::to_string);
                    barrier.wait();
                    let _held = Locks::acquire(
                        path,
                        &keys,
                        "test",
                        Instant::now() + Duration::from_secs(2),
                    )
                    .unwrap();
                    thread::sleep(Duration::from_millis(10));
                });
            }
        });
    }

    #[test]
    fn contention_preserves_inode_and_sets_cloexec() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path();
        let key = ["thread-t".into()];
        let first = Locks::try_acquire(path, &key, "first").unwrap().unwrap();
        let file = path.join("thread-t.lock");
        let inode = file.metadata().unwrap().ino();
        let metadata = std::fs::read_to_string(&file).unwrap();
        let flags = unsafe { libc::fcntl(first._files[0].0.as_raw_fd(), libc::F_GETFD) };
        assert!(flags >= 0);
        assert_ne!(flags & libc::FD_CLOEXEC, 0);
        assert!(Locks::try_acquire(path, &key, "second").unwrap().is_none());
        let error = Locks::acquire(
            path,
            &key,
            "second",
            Instant::now() + Duration::from_millis(30),
        )
        .err()
        .expect("contended acquisition must time out");
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert_eq!(std::fs::read_to_string(&file).unwrap(), metadata);

        drop(first);
        let _second = Locks::try_acquire(path, &key, "second").unwrap().unwrap();
        assert_eq!(file.metadata().unwrap().ino(), inode);
        let metadata: serde_json::Value =
            serde_json::from_slice(&std::fs::read(file).unwrap()).unwrap();
        assert_eq!(metadata["job_id"], "second");
    }

    #[test]
    fn contention_releases_the_partially_acquired_set() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path();
        let thread = ["thread-t".into()];
        let resource = ["resource-r".to_string()];
        let _blocker = Locks::try_acquire(path, &thread, "blocker")
            .unwrap()
            .unwrap();
        assert!(
            Locks::try_acquire(path, &[thread[0].clone(), resource[0].clone()], "second")
                .unwrap()
                .is_none()
        );
        assert!(
            Locks::try_acquire(path, &resource, "third")
                .unwrap()
                .is_some()
        );
        assert_ne!(resource_key("a/b").unwrap(), resource_key("a%2Fb").unwrap());
    }
}
