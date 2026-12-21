# codex-delegate Architecture Specification (v1)

`codex-delegate` is a single-binary macOS Rust CLI and stdio MCP server that allows host coding agents (such as GitHub Copilot Desktop and Grok Build Desktop) to deterministically delegate long-running Computer Use and browser verification tasks to native Codex Desktop threads, observe execution live in Codex Desktop UI, and receive compact structured JSON results with zero LLM polling.

## 1. Empirically Verified Codex Desktop Mechanics (0.179.0)

1. **Native queue dispatch**: `codex queue --thread <TID> --message <TEXT>` (using `/Applications/ChatGPT.app/Contents/Resources/codex-cli/CodexCLI.app/Contents/MacOS/codex`) writes into `~/.codex/queue_1.sqlite` (`queued_items` + `queued_thread_revisions`).
2. **Automatic background execution**: Codex Desktop's running `app-server` polls `queue_1.sqlite` and automatically executes queued turns for native Desktop threads (`source = 'vscode'`), even when idle and unfocused.
3. **Full CUA & Browser inheritance**: Queued turns run inside Codex Desktop's native runtime with `cua_repl` (`SkyComputerUseService` + Chrome + in-app browser) and the user's configured approval mode.
4. **Programmatic new thread creation**: Standalone `codex exec` creates `source = 'exec'` threads that Codex Desktop does not auto-dequeue. Instead, a single permanent lightweight **Hub** thread inside Codex Desktop calls `mcp__codex_app__list_projects` and `mcp__codex_app__create_thread(target={type:"project", projectId, environment:{type:"local"}})` to spawn genuine native Desktop threads (`source = 'vscode'`) in any registered project `cwd`. Subsequent turns on that child thread are dispatched directly via `codex queue --thread <child_tid>` with zero Hub overhead.
5. **Observability**: `~/.codex/thread_history_1.sqlite` tracks turns (`thread_turns`) and message items (`thread_items`), while `~/.codex/state_5.sqlite` tracks thread metadata (`threads`).

## 2. Hardening Invariants (Mandatory for Implementation)

All implementation PRs must uphold these six invariants:

### 2.1 Exact Turn Correlation via `attempt_id`
- Never claim a turn by "first turn after baseline ordinal/timestamp".
- Before calling `codex queue`, persist `job_id`, unique `attempt_id`, target `thread_id`, and exact dispatch intent.
- Embed `[codex-delegate job=<job_id> attempt=<attempt_id>]` verbatim in the enqueued user message.
- Correlate `(thread_id, turn_id)` strictly by scanning parsed `userMessage` entries in `thread_items` (ignoring assistant messages and tool outputs).
  - 0 matches after queue consumption timeout -> report `unknown_attribution` (never guess).
  - >1 matches -> report `conflict`.

### 2.2 Sandbox-Safe Exchange Directory vs. Persistent Ledger
- Codex Desktop's managed restricted sandbox allows writes to `/tmp` (`slash_tmp`), `$TMPDIR`, and the thread's `<cwd>`, but does **not** grant write access to `~/.codex-delegate/` without approval prompts.
- Therefore:
  - **Broker state / config / registry / locks / archived job ledgers** live in `~/.codex-delegate/` (owned exclusively by `codex-delegate`, mode `0700`).
  - **Per-job worker exchange directories** live under `/tmp/codex-delegate-<uid>/jobs/<job_id>/` (mode `0700`, containing `spec.json`, `result.json`, `spawn.json`, and `artifacts/`).
  - Workers write `result.json.tmp` in the same directory and atomically rename to `result.json`. Once validated, the broker archives the final `result.json` into `~/.codex-delegate/jobs/<job_id>/result.json`.

### 2.3 Separation of Result Publication, Turn Termination, and Lock Release
- A worker may publish `result.json` before its turn finishes cleaning up browser tabs or finalizing its assistant reply.
- Lock release **must wait** until the correlated `thread_turns` row reaches a terminal state (`completed`, `interrupted`, `failed`), or an explicit timeout/recovery boundary is hit.
- Locking granularity:
  - Always acquire a per-thread `flock` (`~/.codex-delegate/locks/thread-<tid>.lock`).
  - Optionally acquire a caller-specified resource `flock` (`~/.codex-delegate/locks/resource-<key>.lock`) when tasks share a window/app.
  - Different threads targeting independent windows/tabs run concurrently by default.
  - Lock files must never be unlinked/recreated (preserve inode identity), and lock FDs must set `FD_CLOEXEC` so child processes never inherit them.
  - Acquire multiple locks in canonical sorted key order to prevent deadlocks.

### 2.4 Crash Recovery & Non-Blind Retry
- Upstream Codex 0.179.0 starts a turn before removing its `queued_items` entry.
- Record dispatch intent on disk before invoking `codex queue`.
- On recovery after crash or timeout, inspect persisted intent + `queue_1.sqlite` + `thread_history_1.sqlite` while holding the lock. Never blindly re-enqueue when prior dispatch state is ambiguous.
- Support caller-provided `idempotency_key` on `start` / `run` so lost replies return the original job handle after verifying spec equality.

### 2.5 Read-Only SQLite WAL Access
- Open Codex databases (`state_5.sqlite`, `queue_1.sqlite`, `thread_history_1.sqlite`) strictly with `SQLITE_OPEN_READ_ONLY` (`mode=ro`). Never use `immutable=1`, `nolock=1`, or copy only the main `.sqlite` file without `-wal`/`-shm`.
- Use short-lived read transactions and immediately drop statements after each poll.
- Apply bounded backoff on `SQLITE_BUSY`.
- Detect inode/device changes (DB replacement/rotation) and reopen connections cleanly.
- Distinguish clearly between DB missing/permission error/schema mismatch vs. "readable, record not yet observed".

### 2.6 Hub Spawn Semantics & Non-Blocking MCP stdio
- Hub spawns a child thread and writes `spawn.json` (validated via `SpawnReceipt`), and the broker verifies the child exists in `state_5.sqlite` with the expected `cwd`.
- Never silently fall back to `projectless` when a caller specifies a `target_cwd` that is not registered as a Codex Desktop project; require explicit `allow_projectless: true`.
- MCP stdio server (`codex-delegate mcp`):
  - Newline-delimited JSON-RPC over `stdin`/`stdout`; all diagnostics go strictly to `stderr`.
  - Dedicated reader + serialized writer + concurrent worker tasks so `delegate_wait` never blocks `ping`, `notifications/cancelled`, or `delegate_status`.
  - Client disconnect or cancellation ends only the wait request; the underlying job remains persisted and queryable via `status` / `wait`.
  - Request frames are limited to 1 MiB. Tool JSON is limited to 256 KiB before duplication into the text and structured content fields. The server allows 14 general tool workers and reserves two separate workers for persisted status reads. Excess tool calls receive a retryable `server_busy` error.
