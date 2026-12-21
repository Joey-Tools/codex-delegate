# codex-delegate

Deterministic macOS broker and stdio MCP server for delegating long-running Computer Use and browser verification tasks from GitHub Copilot Desktop and Grok Build Desktop to native Codex Desktop threads.

## Design Goals

- **Live visibility in Codex Desktop**: Tasks run as genuine native Codex Desktop threads (`source = 'vscode'`) with full Computer Use (`SkyComputerUseService`) and browser support (`chrome` + in-app browser).
- **Minimal token usage & zero LLM polling**: Intermediate screenshots and retries stay on disk and inside Codex; callers wait via OS-level blocking or async process completion and receive a compact validated JSON result.
- **Per-thread concurrency**: Independent threads/windows execute concurrently by default, with per-thread `flock` serialization and optional shared `lock_key` coordination.
- **Crash-safe & schema-validated**: Exact `attempt_id` turn correlation, read-only SQLite WAL observation, and strict v1 JSON contracts.

See [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) for the full design specification and hardening invariants.

## Development

```bash
cargo fmt --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-features
```
