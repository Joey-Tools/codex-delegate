use std::fs::{self, File, Metadata, OpenOptions};
use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::encoding::{base64url, decode_base64url, sha256};
use super::{App, BridgeError, Result};

const PREFIX_LIMIT: u64 = 4096;

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct BridgeCursor {
    version: u8,
    app: App,
    session_id: String,
    path: PathBuf,
    dev: u64,
    ino: u64,
    pub byte_offset: u64,
    prefix_sha256: String,
    prefix_len: u64,
}

impl BridgeCursor {
    pub fn decode(token: &str, app: App, session_id: &str) -> Result<Self> {
        let cursor = decode_base64url(token)
            .and_then(|bytes| serde_json::from_slice::<Self>(&bytes).ok())
            .filter(|cursor| {
                cursor.version == 1
                    && cursor.app == app
                    && cursor.session_id == session_id
                    && cursor.path.is_absolute()
                    && cursor.prefix_len == cursor.byte_offset.min(PREFIX_LIMIT)
                    && cursor.prefix_sha256.len() == 64
                    && cursor.prefix_sha256.bytes().all(|b| b.is_ascii_hexdigit())
            });
        cursor.ok_or_else(|| BridgeError::new("invalid_cursor", "invalid cursor or wrong session"))
    }

    pub fn encode(&self) -> Result<String> {
        let bytes = serde_json::to_vec(self)
            .map_err(|error| BridgeError::new("log_error", error.to_string()))?;
        Ok(base64url(&bytes))
    }

    fn validate_target(&self, path: &Path, metadata: &Metadata) -> Result<()> {
        if self.path != path {
            return Err(BridgeError::new(
                "invalid_cursor",
                "cursor path does not match the session",
            ));
        }
        check_identity((self.dev, self.ino), metadata)?;
        check_len(self.byte_offset, metadata)
    }

    fn validate_content(&self, file: &mut File, prefix: &[u8]) -> Result<()> {
        if sha256(&prefix[..self.prefix_len as usize]) != self.prefix_sha256 {
            return Err(BridgeError::new(
                "prefix_rewritten",
                "log prefix does not match the cursor",
            ));
        }
        if self.byte_offset != 0 {
            file.seek(SeekFrom::Start(self.byte_offset - 1))?;
            let mut last = [0];
            file.read_exact(&mut last).map_err(short_log)?;
            if last[0] != b'\n' {
                return Err(BridgeError::new(
                    "invalid_cursor",
                    "offset is not a record boundary",
                ));
            }
        }
        Ok(())
    }
}

pub(super) struct Record {
    pub start: u64,
    pub value: Value,
}

pub(super) struct Snapshot {
    pub records: Vec<Record>,
    pub end: u64,
    identity: (u64, u64),
    prefix: Vec<u8>,
}

impl Snapshot {
    pub fn cursor(&self, app: App, session_id: &str, path: &Path, offset: u64) -> BridgeCursor {
        let prefix_len = offset.min(PREFIX_LIMIT);
        BridgeCursor {
            version: 1,
            app,
            session_id: session_id.to_owned(),
            path: path.to_owned(),
            dev: self.identity.0,
            ino: self.identity.1,
            byte_offset: offset,
            prefix_sha256: sha256(&self.prefix[..prefix_len as usize]),
            prefix_len,
        }
    }
}

pub(super) fn snapshot(
    path: &Path,
    cursor: Option<&BridgeCursor>,
    from_cursor: bool,
) -> Result<Snapshot> {
    let mut file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
        .map_err(|error| {
            if error.raw_os_error() == Some(libc::ELOOP) {
                BridgeError::new("file_replaced", "log path refers to a symbolic link")
            } else {
                error.into()
            }
        })?;
    let metadata = file.metadata()?;
    if let Some(cursor) = cursor {
        cursor.validate_target(path, &metadata)?;
    }
    if !metadata.is_file() {
        return Err(BridgeError::new("log_error", "log is not a regular file"));
    }
    let identity = (metadata.dev(), metadata.ino());
    let prefix_before = prefix(&mut file, metadata.len().min(PREFIX_LIMIT))?;
    if let Some(cursor) = cursor {
        cursor.validate_content(&mut file, &prefix_before)?;
    }
    let start = if from_cursor {
        cursor.map_or(0, |cursor| cursor.byte_offset)
    } else {
        0
    };
    file.seek(SeekFrom::Start(start))?;
    // Freeze the read at the opened length. Appends, including an LF arriving
    // mid-read, become visible in the next snapshot.
    let mut reader = BufReader::new((&mut file).take(metadata.len() - start));
    let mut line = Vec::new();
    let mut records = Vec::new();
    let mut end = start;
    let mut consumed = start;
    loop {
        line.clear();
        let size = reader.read_until(b'\n', &mut line)?;
        consumed += size as u64;
        if line.last() != Some(&b'\n') {
            break;
        }
        let value = std::str::from_utf8(&line)
            .ok()
            .and_then(|text| serde_json::from_str::<Value>(text).ok())
            .filter(Value::is_object)
            .ok_or_else(|| {
                BridgeError::new("log_error", format!("invalid JSONL record at byte {end}"))
            })?;
        records.push(Record { start: end, value });
        end = consumed;
    }

    // Identity is device/inode. Length below the captured extent is truncation.
    // The bounded prefix detects content replacement without treating append
    // timestamps or other metadata changes as evidence of rewriting.
    let current = fs::symlink_metadata(path)?;
    check_identity(identity, &current)?;
    check_len(metadata.len(), &current)?;
    if consumed != metadata.len() {
        return Err(BridgeError::new(
            "file_truncated",
            "log shortened during snapshot",
        ));
    }
    if prefix(&mut file, metadata.len().min(PREFIX_LIMIT))? != prefix_before {
        return Err(BridgeError::new(
            "prefix_rewritten",
            "log prefix changed during snapshot",
        ));
    }
    Ok(Snapshot {
        records,
        end,
        identity,
        prefix: prefix_before,
    })
}

fn check_identity(identity: (u64, u64), metadata: &Metadata) -> Result<()> {
    if (metadata.dev(), metadata.ino()) != identity {
        return Err(BridgeError::new(
            "file_replaced",
            "log device or inode changed",
        ));
    }
    Ok(())
}

fn check_len(offset: u64, metadata: &Metadata) -> Result<()> {
    if metadata.len() < offset {
        return Err(BridgeError::new(
            "file_truncated",
            "log is shorter than the validated extent",
        ));
    }
    Ok(())
}

fn prefix(file: &mut File, len: u64) -> Result<Vec<u8>> {
    let mut data = vec![0; len as usize];
    file.seek(SeekFrom::Start(0))?;
    file.read_exact(&mut data).map_err(short_log)?;
    Ok(data)
}

fn short_log(error: io::Error) -> BridgeError {
    if error.kind() == io::ErrorKind::UnexpectedEof {
        BridgeError::new("file_truncated", "log shortened during validation")
    } else {
        error.into()
    }
}
