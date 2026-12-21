use std::path::{Component, Path};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use thiserror::Error;

pub const SCHEMA_VERSION_V1: &str = "v1";

#[derive(Debug, Error, PartialEq, Eq)]
pub enum SchemaError {
    #[error("unsupported schema_version '{0}'; expected '{SCHEMA_VERSION_V1}'")]
    UnsupportedVersion(String),
    #[error("field '{0}' must not be empty")]
    EmptyField(&'static str),
    #[error("field '{field}' mismatch: expected '{expected}', got '{actual}'")]
    IdentityMismatch {
        field: &'static str,
        expected: String,
        actual: String,
    },
    #[error("timeout_sec must be greater than 0")]
    InvalidTimeout,
    #[error("artifact path '{0}' must be a safe relative path within the job artifacts directory")]
    UnsafeArtifactPath(String),
    #[error("duplicate check id '{0}'")]
    DuplicateCheckId(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskMode {
    ComputerUse,
    Browser,
    Hybrid,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum TargetEnvironment {
    Local,
    Worktree {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        branch: Option<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskSpec {
    pub schema_version: String,
    pub job_id: String,
    pub attempt_id: String,
    pub mode: TaskMode,
    pub goal: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_cwd: Option<String>,
    #[serde(default)]
    pub allow_projectless: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_app: Option<String>,
    #[serde(default)]
    pub steps: Vec<String>,
    #[serde(default)]
    pub assertions: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lock_key: Option<String>,
    pub timeout_sec: u64,
    pub artifacts_dir: String,
    pub result_path: String,
}

impl TaskSpec {
    pub fn validate(&self) -> Result<(), SchemaError> {
        if self.schema_version != SCHEMA_VERSION_V1 {
            return Err(SchemaError::UnsupportedVersion(self.schema_version.clone()));
        }
        require_non_empty("job_id", &self.job_id)?;
        require_non_empty("attempt_id", &self.attempt_id)?;
        require_non_empty("goal", &self.goal)?;
        require_non_empty("artifacts_dir", &self.artifacts_dir)?;
        require_non_empty("result_path", &self.result_path)?;
        if self.timeout_sec == 0 {
            return Err(SchemaError::InvalidTimeout);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResultStatus {
    Pass,
    Fail,
    BlockedNeedsUser,
    Incomplete,
    Timeout,
    Error,
}

impl ResultStatus {
    pub(crate) const ALL: [Self; 6] = [
        Self::Pass,
        Self::Fail,
        Self::BlockedNeedsUser,
        Self::Incomplete,
        Self::Timeout,
        Self::Error,
    ];
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckResult {
    pub id: String,
    pub passed: bool,
    pub evidence: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskResult {
    pub schema_version: String,
    pub job_id: String,
    pub attempt_id: String,
    pub thread_id: String,
    pub status: ResultStatus,
    pub summary: String,
    #[serde(default)]
    pub checks: Vec<CheckResult>,
    #[serde(default)]
    pub failed_artifacts: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_action_hint: Option<String>,
}

impl TaskResult {
    pub(crate) const REQUIRED_FIELDS: [&str; 6] = [
        "schema_version",
        "job_id",
        "attempt_id",
        "thread_id",
        "status",
        "summary",
    ];

    pub(crate) fn json_schema() -> Value {
        let nonblank = json!({"type": "string", "pattern": r"\S"});
        json!({
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "title": "TaskResult v1",
            "type": "object",
            "required": Self::REQUIRED_FIELDS,
            "properties": {
                "schema_version": {"const": SCHEMA_VERSION_V1},
                "job_id": {"type": "string", "description": "Copy job_id from spec.json."},
                "attempt_id": {"type": "string", "description": "Copy attempt_id from spec.json."},
                "thread_id": {"type": "string", "description": "Use the thread ID in the dispatch message."},
                "status": {"type": "string", "enum": ResultStatus::ALL},
                "summary": nonblank,
                "checks": {
                    "type": "array",
                    "default": [],
                    "description": "Each check must have a distinct id.",
                    "items": {
                        "type": "object",
                        "required": ["id", "passed", "evidence"],
                        "properties": {
                            "id": nonblank,
                            "passed": {"type": "boolean"},
                            "evidence": nonblank
                        }
                    }
                },
                "failed_artifacts": {
                    "type": "array",
                    "default": [],
                    "items": {
                        "type": "string",
                        "description": "Use a nonblank path relative to the spec's artifacts_dir. No absolute paths, '..' components, or NUL characters. Include at least one file or directory name.",
                        "pattern": r"\S",
                        "not": {"pattern": r"^/|(^|/)\.\.(/|$)|^\.(?:/+\.)*/*$|\u0000"}
                    }
                },
                "next_action_hint": {"type": ["string", "null"]}
            },
            "examples": [{
                "schema_version": SCHEMA_VERSION_V1,
                "job_id": "example-job",
                "attempt_id": "example-attempt",
                "thread_id": "example-thread",
                "status": ResultStatus::Fail,
                "summary": "The dashboard did not load.",
                "checks": [{"id": "dashboard-visible", "passed": false, "evidence": "The page displayed an error banner."}],
                "failed_artifacts": ["screenshots/dashboard.png"],
                "next_action_hint": "Inspect the dashboard request."
            }]
        })
    }

    pub fn validate_for(
        &self,
        expected_job_id: &str,
        expected_attempt_id: &str,
        expected_thread_id: &str,
    ) -> Result<(), SchemaError> {
        if self.schema_version != SCHEMA_VERSION_V1 {
            return Err(SchemaError::UnsupportedVersion(self.schema_version.clone()));
        }
        require_exact("job_id", expected_job_id, &self.job_id)?;
        require_exact("attempt_id", expected_attempt_id, &self.attempt_id)?;
        require_exact("thread_id", expected_thread_id, &self.thread_id)?;
        require_non_empty("summary", &self.summary)?;

        let mut seen_check_ids = std::collections::HashSet::with_capacity(self.checks.len());
        for check in &self.checks {
            require_non_empty("checks[].id", &check.id)?;
            require_non_empty("checks[].evidence", &check.evidence)?;
            if !seen_check_ids.insert(check.id.as_str()) {
                return Err(SchemaError::DuplicateCheckId(check.id.clone()));
            }
        }

        for artifact in &self.failed_artifacts {
            validate_relative_artifact_path(artifact)?;
        }

        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpawnReceipt {
    pub schema_version: String,
    pub job_id: String,
    pub attempt_id: String,
    pub created: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub child_thread_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolved_cwd: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl SpawnReceipt {
    pub fn validate_for(
        &self,
        expected_job_id: &str,
        expected_attempt_id: &str,
    ) -> Result<(), SchemaError> {
        if self.schema_version != SCHEMA_VERSION_V1 {
            return Err(SchemaError::UnsupportedVersion(self.schema_version.clone()));
        }
        require_exact("job_id", expected_job_id, &self.job_id)?;
        require_exact("attempt_id", expected_attempt_id, &self.attempt_id)?;
        if self.created {
            let tid = self.child_thread_id.as_deref().unwrap_or("");
            require_non_empty("child_thread_id", tid)?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobPhase {
    Pending,
    Spawning,
    Queued,
    Running,
    Completed,
    Failed,
    Unknown,
}

fn require_non_empty(field: &'static str, value: &str) -> Result<(), SchemaError> {
    if value.trim().is_empty() {
        return Err(SchemaError::EmptyField(field));
    }
    Ok(())
}

fn require_exact(field: &'static str, expected: &str, actual: &str) -> Result<(), SchemaError> {
    if actual != expected {
        return Err(SchemaError::IdentityMismatch {
            field,
            expected: expected.to_string(),
            actual: actual.to_string(),
        });
    }
    Ok(())
}

pub fn validate_relative_artifact_path(raw: &str) -> Result<(), SchemaError> {
    if raw.trim().is_empty() || raw.contains('\0') {
        return Err(SchemaError::UnsafeArtifactPath(raw.to_string()));
    }
    let path = Path::new(raw);
    if path.is_absolute() {
        return Err(SchemaError::UnsafeArtifactPath(raw.to_string()));
    }
    let mut has_normal = false;
    for component in path.components() {
        match component {
            Component::Normal(_) => has_normal = true,
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return Err(SchemaError::UnsafeArtifactPath(raw.to_string()));
            }
        }
    }
    if !has_normal {
        return Err(SchemaError::UnsafeArtifactPath(raw.to_string()));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_spec() -> TaskSpec {
        TaskSpec {
            schema_version: SCHEMA_VERSION_V1.to_string(),
            job_id: "job-001".to_string(),
            attempt_id: "att-001".to_string(),
            mode: TaskMode::Hybrid,
            goal: "Verify login flow renders dashboard without console errors".to_string(),
            target_cwd: Some("/Users/example/repo".to_string()),
            allow_projectless: false,
            target_url: Some("http://localhost:3000".to_string()),
            target_app: None,
            steps: vec!["Open http://localhost:3000".to_string()],
            assertions: vec!["Dashboard heading is visible".to_string()],
            lock_key: None,
            timeout_sec: 600,
            artifacts_dir: "/tmp/codex-delegate-501/jobs/job-001/artifacts".to_string(),
            result_path: "/tmp/codex-delegate-501/jobs/job-001/result.json".to_string(),
        }
    }

    fn sample_result() -> TaskResult {
        TaskResult {
            schema_version: SCHEMA_VERSION_V1.to_string(),
            job_id: "job-001".to_string(),
            attempt_id: "att-001".to_string(),
            thread_id: "01a299cc-217d-70e2-b4d6-db1d8a59f5bc".to_string(),
            status: ResultStatus::Fail,
            summary: "Dashboard failed to load after login".to_string(),
            checks: vec![CheckResult {
                id: "dashboard-visible".to_string(),
                passed: false,
                evidence: "500 error banner displayed".to_string(),
            }],
            failed_artifacts: vec!["failure-dashboard.png".to_string()],
            next_action_hint: Some("Inspect backend /api/session handler".to_string()),
        }
    }

    #[test]
    fn valid_spec_round_trips_and_validates() {
        let spec = sample_spec();
        spec.validate().expect("sample spec should be valid");
        let encoded = serde_json::to_string(&spec).expect("serialize spec");
        let decoded: TaskSpec = serde_json::from_str(&encoded).expect("deserialize spec");
        assert_eq!(decoded, spec);
    }

    #[test]
    fn spec_rejects_bad_version_and_zero_timeout() {
        let mut bad_ver = sample_spec();
        bad_ver.schema_version = "v2".to_string();
        assert_eq!(
            bad_ver.validate(),
            Err(SchemaError::UnsupportedVersion("v2".to_string()))
        );

        let mut bad_timeout = sample_spec();
        bad_timeout.timeout_sec = 0;
        assert_eq!(bad_timeout.validate(), Err(SchemaError::InvalidTimeout));
    }

    #[test]
    fn result_validates_identity_and_artifacts() {
        let res = sample_result();
        res.validate_for("job-001", "att-001", "01a299cc-217d-70e2-b4d6-db1d8a59f5bc")
            .expect("valid result should pass");

        assert_eq!(
            res.validate_for("job-001", "att-999", "01a299cc-217d-70e2-b4d6-db1d8a59f5bc"),
            Err(SchemaError::IdentityMismatch {
                field: "attempt_id",
                expected: "att-999".to_string(),
                actual: "att-001".to_string(),
            })
        );
    }

    #[test]
    fn result_rejects_unsafe_artifact_paths() {
        for bad in ["../escape.png", "/etc/passwd", "", ".", "a/\0b.png"] {
            let mut res = sample_result();
            res.failed_artifacts = vec![bad.to_string()];
            assert_eq!(
                res.validate_for("job-001", "att-001", "01a299cc-217d-70e2-b4d6-db1d8a59f5bc"),
                Err(SchemaError::UnsafeArtifactPath(bad.to_string())),
                "expected '{bad}' to be rejected"
            );
        }
    }

    #[test]
    fn result_rejects_duplicate_check_ids() {
        let mut res = sample_result();
        res.checks.push(CheckResult {
            id: "dashboard-visible".to_string(),
            passed: true,
            evidence: "duplicate".to_string(),
        });
        assert_eq!(
            res.validate_for("job-001", "att-001", "01a299cc-217d-70e2-b4d6-db1d8a59f5bc"),
            Err(SchemaError::DuplicateCheckId(
                "dashboard-visible".to_string()
            ))
        );
    }

    #[test]
    fn spawn_receipt_requires_child_thread_when_created() {
        let receipt = SpawnReceipt {
            schema_version: SCHEMA_VERSION_V1.to_string(),
            job_id: "job-002".to_string(),
            attempt_id: "att-002".to_string(),
            created: true,
            child_thread_id: None,
            project_id: None,
            resolved_cwd: None,
            error: None,
        };
        assert_eq!(
            receipt.validate_for("job-002", "att-002"),
            Err(SchemaError::EmptyField("child_thread_id"))
        );
    }
}
