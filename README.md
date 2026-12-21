# codex-delegate

Deterministic macOS broker and stdio MCP server for delegating long-running Computer Use and browser verification tasks from GitHub Copilot Desktop and Grok Build Desktop to native Codex Desktop threads.

## Design Goals

- **Live visibility in Codex Desktop**: Tasks run as genuine native Codex Desktop threads (`source = 'vscode'`) with full Computer Use (`SkyComputerUseService`) and browser support (`chrome` + in-app browser).
- **Minimal token usage & zero LLM polling**: Intermediate screenshots and retries stay on disk and inside Codex; callers wait via OS-level blocking or async process completion and receive a compact validated JSON result.
- **Per-thread concurrency**: Independent threads/windows execute concurrently by default, with per-thread `flock` serialization and optional shared `lock_key` coordination.
- **Crash-safe & schema-validated**: Exact `attempt_id` turn correlation, read-only SQLite WAL observation, and strict v1 JSON contracts.

See [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) for the full design specification and hardening invariants.

## CLI

Keep Codex Desktop running with a native Hub thread. Initialize the broker with its thread ID and create a worker for a registered local project.

```sh
codex-delegate init --hub-thread "$hub_thread_id"
codex-delegate thread create --cwd "$PWD" --title "Verification worker"
codex-delegate thread list --cwd "$PWD"
```

A minimal request file contains a goal. It can also specify a mode (`computer_use`, `browser`, or `hybrid`), target, steps, assertions, resource lock key, and execution timeout.

```json
{
  "goal": "Verify that the dashboard loads",
  "mode": "browser",
  "target_url": "http://localhost:3000",
  "assertions": ["The dashboard heading is visible"],
  "timeout_sec": 120
}
```

```sh
codex-delegate run --thread "$worker_thread_id" --spec request.json --timeout-sec 150
codex-delegate start --thread "$worker_thread_id" --spec request.json --idempotency-key dashboard-check
codex-delegate status --job-id "$job_id"
codex-delegate wait --job-id "$job_id" --timeout-sec 150
```

`start` returns the persisted job handle while a background process dispatches and observes the job. `run` and `wait` return the archived task result once the correlated turn is terminal. Their CLI timeout bounds the caller's wait. A request's `timeout_sec` bounds execution, including lock acquisition. If execution times out with a dispatch still unresolved, `status` exposes the recorded error and any validated result. A later `wait` can resume observation of the original attempt.

A repeated idempotency key returns the original job for the same target and normalized task fields. Full v1 `TaskSpec` input is supported. The broker derives its artifact and result paths from the private exchange directory.

Use `--thread new` with `target_cwd` in the input to spawn and verify a worker before dispatching. Projectless creation requires explicit `allow_projectless: true` in the input or `thread create --allow-projectless`.

The CLI uses `~/.codex-delegate` for its ledger and `/tmp/codex-delegate-<uid>` for exchange files. Set `CODEX_DELEGATE_HOME` and `CODEX_DELEGATE_EXCHANGE_DIR` to override those directories. `CODEX_HOME` selects the Codex database directory, and `--codex-bin` selects the queue executable. `mcp` is reserved for the next implementation and exits with code 2.

## Development

```bash
cargo fmt --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-features
```
