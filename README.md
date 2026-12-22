# codex-delegate

Deterministic macOS broker and stdio MCP server for delegating long-running Computer Use and browser verification tasks from GitHub Copilot Desktop and Grok Build Desktop to native Codex Desktop threads.

## Design Goals

- **Live visibility in Codex Desktop**: Tasks run as genuine native Codex Desktop threads (`source = 'vscode'`) with full Computer Use (`SkyComputerUseService`) and browser support (`chrome` + in-app browser).
- **Minimal token usage & zero LLM polling**: Intermediate screenshots and retries stay on disk and inside Codex; callers wait via OS-level blocking or async process completion and receive a compact validated JSON result.
- **Per-thread concurrency**: Independent threads/windows execute concurrently by default, with per-thread `flock` serialization and optional shared `lock_key` coordination.
- **Crash-safe & schema-validated**: Exact `attempt_id` turn correlation, read-only SQLite WAL observation, and strict v1 JSON contracts.

See [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) for the full design specification and hardening invariants.

## Install

Download the archive for your Mac and `SHA256SUMS.txt` from [GitHub Releases](https://github.com/Joey-Tools/codex-delegate/releases). Choose `aarch64-apple-darwin` for Apple Silicon or `x86_64-apple-darwin` for Intel. Both binaries target macOS 11 or later. Run the broker on a Mac with a compatible Codex Desktop installation.

```sh
archive=codex-delegate-aarch64-apple-darwin.tar.gz
grep -F "  $archive" SHA256SUMS.txt | shasum -a 256 -c &&
  tar -xzf "$archive" &&
  mkdir -p "$HOME/.local/bin" &&
  install -m 755 codex-delegate "$HOME/.local/bin/codex-delegate"
```

Add `~/.local/bin` to your shell's `PATH`, or use the absolute binary path in desktop MCP settings. From a source checkout, install with `cargo install --path .`.

## Quickstart

Keep Codex Desktop running and create a native thread to serve as the Hub. Copy its thread ID into `hub_thread_id`. From a local project registered in Codex Desktop, initialize the broker and create a worker. Copy the returned `thread_id` into `worker_thread_id`.

```sh
codex-delegate init --hub-thread "$hub_thread_id"
codex-delegate thread create --cwd "$PWD"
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

Use `--thread new` with `target_cwd` in the input to spawn and verify a worker before dispatching. Its title comes from the request's optional `title`, or from the goal and project directory. Standalone `thread create` defaults to `Delegate: <repo>` and accepts `--title`. Projectless creation requires explicit `allow_projectless: true` in the input or `thread create --allow-projectless`.

For a one-shot job, pass `--close` to `run` or `start`. The worker ends its final reply with a job status and `Safe to archive.` in the same turn. The broker marks the thread finished once the correlated turn ends and the result is `pass`, `fail`, `incomplete`, `error`, or `timeout`. A `blocked_needs_user` result keeps the thread available for follow-ups.

```sh
codex-delegate run --thread new --spec request.json --close
codex-delegate thread finish --thread "$worker_thread_id" --summary "Dashboard and sign-in checked"
codex-delegate thread list --include-finished
```

Use `thread finish` after the last round on a reusable worker. It marks the worker finished and posts a tool-free archive notice. It waits up to 60 seconds by default for the notice turn to end. Use `--timeout-sec` to set the budget or `--no-wait` to return as soon as the notice is queued. Finished workers are hidden from the default list. Archiving itself is a manual action in Codex Desktop.

The broker uses `~/.codex-delegate` for its ledger and `/tmp/codex-delegate-<uid>` for exchange files. Set `CODEX_DELEGATE_HOME` and `CODEX_DELEGATE_EXCHANGE_DIR` to override those directories. `CODEX_HOME` selects the Codex database directory, and `--codex-bin` selects the queue executable.

## GitHub Copilot Desktop setup

Use the `bash` tool in `mode="async"` to run the command below and collect its JSON when the process completes. This avoids spending tokens on status polling.

```sh
codex-delegate run --thread "$worker_thread_id" --spec request.json --timeout-sec 600
```

For optional MCP setup, add a local stdio server with command set to the absolute path of `codex-delegate` and a single argument, `mcp`. Use the same binary and broker environment as the CLI.

## Grok Build Desktop setup

Merge the following entry into `~/.cursor/mcp.json`, then enable the server in Grok Build and check that its tools appear. Substitute the absolute path on your Mac. [Grok Build configuration sources](https://docs.grok.com/build/agents-window/customize-cursor)

```json
{
  "mcpServers": {
    "codex-delegate": {
      "command": "/Users/yourname/.local/bin/codex-delegate",
      "args": ["mcp"]
    }
  }
}
```

Call `delegate_start` with `thread` and an inline `request` or `spec`. Save the returned `job_id` and use it with `delegate_wait`. If you submit with `thread: "new"`, `codex_url` is initially null while the Hub creates a worker. `delegate_status` then exposes the resolved thread ID after creation.

`delegate_wait` defaults to 180 seconds and `delegate_run` to 600 seconds. Both accept up to 900 seconds and return `status: "running"` with the job ID and phase when the wait budget expires. You can wait again on that ID. A cancelled wait or a disconnected MCP client leaves the Desktop job available through `delegate_status` or the CLI. Tool replies provide the same compact JSON in `structuredContent` and `content[0].text`.

Use `delegate_threads` to find workers in the current project or create a new worker via the Hub. For one-shot jobs, set `close_on_complete: true` on `delegate_run` or `delegate_start`. After the last round on a reusable worker, call `delegate_threads` with `action: "finish"`, the worker's `thread` ID, and an optional `summary`. It also accepts `no_wait` and `timeout_sec`; cancelling a wait leaves an already queued notice in place. To see finished workers, set `include_finished: true` with `action: "list"`. Set a common `lock_key` for jobs that share a window or app. Use separate worker threads for independent windows.

## Reverse Bridge

Codex Desktop and Codex Remote can discover sessions, read verbatim transcripts, and wait for submissions in GitHub Copilot Desktop or Grok Build Desktop through the read-only `codex-delegate bridge` CLI. The desktop operator uses Computer Use to verify the app, session, and draft before a single paste and submit.

```sh
codex-delegate bridge list --app copilot
codex-delegate bridge read --app "$app" --session "$id"
codex-delegate bridge prepare-send --app "$app" --session "$id" --message-file draft.txt
# Verify the target and submit the exact draft once in the desktop app.
codex-delegate bridge wait --app "$app" --session "$id" --after-cursor "$cursor" --expected-sha256 "$hash"
```

Set `app` to `copilot` or `grok` and copy `cursor` and `expected_sha256` from `prepare-send`. Bridge reports delivery, request state, and observation outcome separately. Answer Copilot questions on their real form and continue with `resume_cursor` and the same hash. A timeout ends observation, so continue waiting on the same submission.

Grok completion requires a stop receipt for the submission's generation. When the transcript provides only a submission timestamp, a `beforeSubmitPrompt` receipt carrying that timestamp identifies the generation. Grok's `--active-only` filter requires a matching activity receipt from the preceding five minutes.

Use `read --offset-chars` and `--max-chars` with `next_offset_chars` to fetch large replies. Offsets count Unicode scalar values across the selected messages in transcript order. Each slice carries its message's record offset, full byte length, and SHA-256. Keep the same filters and confirm the digest when reassembling a message.

The app homes default to `~/.copilot` and `~/.grok`. Use `CODEX_DELEGATE_COPILOT_HOME`, `CODEX_DELEGATE_GROK_HOME`, and `CODEX_DELEGATE_BRIDGE_GROK_HOOKS_DIR` to override the source paths. Optional Grok hook receipts default to `~/.codex-delegate/bridge/grok-hooks`. For details, see the [Reverse Bridge architecture](docs/BRIDGE_ARCHITECTURE.md).

## Installing the bundled skills

The skill folders are in `skills/` in the release archive and the source checkout. From either location, install the Worker and Reverse Bridge relay skills for Codex Desktop and the Caller skill for your client.

```sh
mkdir -p "$HOME/.agents/skills"
cp -R skills/codex-delegate-worker "$HOME/.agents/skills/"
cp -R skills/codex-bridge-relay "$HOME/.agents/skills/"

# GitHub Copilot Desktop
mkdir -p "$HOME/.copilot/skills"
cp -R skills/codex-delegate-caller "$HOME/.copilot/skills/"

# Grok Build Desktop
mkdir -p "$HOME/.cursor/skills"
cp -R skills/codex-delegate-caller "$HOME/.cursor/skills/"
```

The [Worker skill](skills/codex-delegate-worker/SKILL.md) defines how to execute a dispatched spec and publish a result. The [Caller skill](skills/codex-delegate-caller/SKILL.md) covers client selection, worker reuse, and resource locks. The [Reverse Bridge relay skill](skills/codex-bridge-relay/SKILL.md) covers the operator workflow.

## Development

```bash
cargo fmt --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-features
```
