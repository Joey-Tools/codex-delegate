use std::collections::BTreeMap;
use std::env;
use std::fs::{self, DirBuilder, File, OpenOptions};
use std::io::{self, BufReader, Read, Write};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use uuid::Uuid;

const DESKTOP_CODEX: &str =
    "/Applications/ChatGPT.app/Contents/Resources/codex-cli/CodexCLI.app/Contents/MacOS/codex";

#[derive(Debug, Clone)]
pub struct Paths {
    pub home: PathBuf,
    pub exchange: PathBuf,
}

impl Paths {
    pub fn from_env() -> io::Result<Self> {
        let home = env::var_os("CODEX_DELEGATE_HOME")
            .map(PathBuf::from)
            .map_or_else(|| user_home().map(|p| p.join(".codex-delegate")), Ok)?;
        let exchange = env::var_os("CODEX_DELEGATE_EXCHANGE_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|| {
                PathBuf::from(format!("/tmp/codex-delegate-{}", unsafe {
                    libc::geteuid()
                }))
            });
        Ok(Self {
            home: std::path::absolute(home)?,
            exchange: std::path::absolute(exchange)?,
        })
    }

    pub fn prepare(&self) -> io::Result<()> {
        private_dir(&self.home)?;
        private_dir(&self.exchange)?;
        let home = self.home.canonicalize()?;
        let exchange = self.exchange.canonicalize()?;
        if home.starts_with(&exchange) || exchange.starts_with(&home) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "broker home and exchange must be separate directories",
            ));
        }
        for root in [&self.home, &self.exchange] {
            private_dir(&root.join("jobs"))?;
        }
        private_dir(&self.home.join("locks"))
    }

    pub fn config(&self) -> PathBuf {
        self.home.join("config.json")
    }

    pub fn job(&self, id: &str) -> PathBuf {
        self.home.join("jobs").join(id)
    }

    pub fn exchange_job(&self, id: &str) -> PathBuf {
        self.exchange.join("jobs").join(id)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    pub hub_thread_id: String,
    pub codex_bin: PathBuf,
    pub codex_home: PathBuf,
    #[serde(default)]
    pub project_cache: BTreeMap<String, CachedProject>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CachedProject {
    pub project_id: String,
    pub updated_at: DateTime<Utc>,
}

impl Config {
    pub fn defaults(hub_thread_id: String) -> io::Result<Self> {
        Ok(Self {
            hub_thread_id,
            codex_bin: default_codex_bin(),
            codex_home: codex_home_override()?
                .map_or_else(|| user_home().map(|p| p.join(".codex")), Ok)?,
            project_cache: BTreeMap::new(),
        })
    }
}

pub fn codex_home_override() -> io::Result<Option<PathBuf>> {
    env::var_os("CODEX_HOME")
        .map(std::path::absolute)
        .transpose()
}

pub fn normalize_bin(path: PathBuf) -> io::Result<PathBuf> {
    if path.components().count() > 1 || path.as_os_str().as_encoded_bytes().contains(&b'/') {
        std::path::absolute(path)
    } else {
        Ok(path)
    }
}

pub(crate) fn user_home() -> io::Result<PathBuf> {
    env::var_os("HOME")
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .ok_or_else(|| io::Error::other("HOME is unset"))
}

fn default_codex_bin() -> PathBuf {
    let executable = std::ffi::CString::new(DESKTOP_CODEX).expect("static executable path");
    if Path::new(DESKTOP_CODEX).is_file()
        && unsafe { libc::access(executable.as_ptr(), libc::X_OK) } == 0
    {
        PathBuf::from(DESKTOP_CODEX)
    } else {
        PathBuf::from("codex")
    }
}

pub(crate) fn private_dir(path: &Path) -> io::Result<()> {
    let created = match DirBuilder::new().mode(0o700).create(path) {
        Ok(()) => true,
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => false,
        Err(error) => return Err(error),
    };
    let metadata = fs::symlink_metadata(path)?;
    if !metadata.is_dir()
        || metadata.uid() != unsafe { libc::geteuid() }
        || metadata.mode() & 0o077 != 0
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "{} must be a private directory owned by this user",
                path.display()
            ),
        ));
    }
    if created {
        File::open(path.parent().expect("private directory has a parent"))?.sync_all()?;
    }
    Ok(())
}

pub(crate) fn read_json<T: DeserializeOwned>(path: &Path) -> io::Result<T> {
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)?;
    if !file.metadata()?.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "expected a regular JSON file",
        ));
    }
    serde_json::from_reader(BufReader::new(file)).map_err(io::Error::from)
}

pub(crate) fn read_optional<T: DeserializeOwned>(path: &Path) -> io::Result<Option<T>> {
    match read_json(path) {
        Ok(value) => Ok(Some(value)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

pub(crate) fn read_exchange<T: DeserializeOwned>(path: &Path) -> io::Result<Option<T>> {
    const MAX_BYTES: u64 = 1024 * 1024;
    let file = match OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
    {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    if !file.metadata()?.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "expected a regular exchange file",
        ));
    }
    let mut bytes = Vec::new();
    file.take(MAX_BYTES + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MAX_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "exchange JSON exceeds 1 MiB",
        ));
    }
    serde_json::from_slice(&bytes)
        .map(Some)
        .map_err(io::Error::from)
}

pub(crate) fn write_json(path: &Path, value: &impl Serialize) -> io::Result<()> {
    let parent = path.parent().expect("ledger path has a parent");
    let temp = parent.join(format!(".{}.tmp", Uuid::new_v4()));
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&temp)?;
    let result = (|| {
        serde_json::to_writer_pretty(&mut file, value)?;
        file.write_all(b"\n")?;
        file.sync_all()?;
        fs::rename(&temp, path)?;
        File::open(parent)?.sync_all()
    })();
    if result.is_err() {
        let _ = fs::remove_file(temp);
    }
    result
}
