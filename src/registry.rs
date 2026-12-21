use std::collections::BTreeMap;
use std::io;
use std::path::Path;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::config::{read_optional, write_json};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ThreadEntry {
    pub thread_id: String,
    pub cwd: String,
    pub title: String,
    pub project_id: Option<String>,
    pub created_at: DateTime<Utc>,
    pub last_used_at: DateTime<Utc>,
    pub label: Option<String>,
}

pub(crate) type Registry = BTreeMap<String, ThreadEntry>;

pub(crate) fn read(home: &Path) -> io::Result<Registry> {
    Ok(read_optional(&home.join("registry.json"))?.unwrap_or_default())
}

pub(crate) fn write(home: &Path, registry: &Registry) -> io::Result<()> {
    write_json(&home.join("registry.json"), registry)
}
