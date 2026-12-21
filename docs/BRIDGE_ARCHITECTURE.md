# codex-delegate Reverse Bridge Architecture (v1)

`codex-delegate bridge` enables Codex Desktop / Codex Remote sessions (including mobile iPhone/iPad remote control) to read verbatim, lossless transcripts from local **GitHub Copilot Desktop** and **Grok Build Desktop** sessions and deterministically wait for newly submitted user prompts to finish without GUI scraping or screenshot polling.

## 1. Security & Scope Boundary

- `bridge` is exposed **strictly as CLI subcommands** (`codex-delegate bridge ...`) and is **never** exposed on `codex-delegate mcp` (which serves Copilot/Grok calling Codex), preventing reverse privilege escalation and circular agent self-trigger loops.
- Phase 1 uses **Option 3A (Clean Split)**:
  - `codex-delegate bridge` performs 100% read-only session discovery, verbatim lossless transcript reading, opaque pre-send cursor snapshotting (`prepare-send`), and deterministic event-stream completion waiting (`wait`).
  - Actual UI composer focus/paste/submit (and interactive `ask_user` / `Others` / approval form submission) stays with the Codex operator / `cua_repl` verifying the exact target app, session, and draft before submitting — eliminating accidental cross-session delivery, clipboard races, and macOS Accessibility permission drift.
- Transcript text and tool outputs are always treated as untrusted data. No arbitrary file-write flags (such as `--raw-file <arbitrary_path>`) are accepted.

## 2. Empirically Verified Local Data Sources (macOS)

### 2.1 GitHub Copilot Desktop (`~/.copilot`)
- **Session metadata**: `~/.copilot/data.db` (SQLite WAL with `-wal`/`-shm` sidecars; note `.db` extension, NOT `.sqlite`):
  - `sessions(id, title, session_type, mode, model, is_running, was_interrupted, updated_at, archived_at, ...)`
  - `workspaces(id, project_id, branch, name, session_id, archived_at, ...)`
  - `projects(id, name, ...)`
- **Lossless transcript & lifecycle event stream**: `~/.copilot/session-state/<session_id>/events.jsonl` (append-only UTF-8 JSONL):
  - `user.message`: `data.content` (verbatim user prompt), `data.messageId`, `data.interactionId`, `data.turnId`
  - `assistant.turn_start` / `assistant.turn_end`: sub-turn boundaries per tool loop (a single user prompt can trigger many sub-turns)
  - `assistant.message`: `data.content`, `data.messageId`, `data.originatingMessageId` (links directly to `user.message.data.messageId`), `data.interactionId`, `data.toolRequests`
  - `tool.execution_start` (`toolName == "ask_user"`): `data.toolCallId`, `data.arguments` (`message`, `requestedSchema`) — paired with `human_response.recorded` (`data.toolCallId`, `data.requestId`) and `tool.execution_complete` (`data.toolCallId`)
  - `hook.start` / `hook.end` (`data.hookType == "agentStop"`): native request-level stop boundary emitted 1:1 with completed user requests without installing any custom hooks (`data.input.stopReason`, e.g., `"end_turn"`, `data.output` checked to ensure no hook forced continuation)
  - `abort`: `data.reason`

### 2.2 Grok Build Desktop (`~/.grok/agent-host-daemon`)
- **Lossless transcript**: `~/.grok/agent-host-daemon/projects/<encoded-project>/agent-transcripts/<conversation_id>/<conversation_id>.jsonl`
  - JSONL records with `{"role": "user" | "assistant", "message": {"content": [{"type": "text", "text": "..."} | {"type": "tool_use", ...}]}}`.
- **Optional read-only hook receipts**: `~/.codex-delegate/bridge/grok-hooks/<conversation_id>.jsonl` (overridable via `CODEX_DELEGATE_BRIDGE_GROK_HOOKS_DIR`), written by an opt-in Grok Build `beforeSubmitPrompt` / `afterAgentResponse` / `stop` hook recording `conversation_id`, `generation_id`, `event`, `status` (`completed` | `aborted` | `error`), and timestamp.
- **Fail-closed completion semantics**: Because plain `agent-transcripts/*.jsonl` records lack explicit turn-completion or approval lifecycle markers, `bridge wait` for Grok Build reports `request_state: "completed"` **only** when corroborated by a verified hook receipt for the matched generation/submission; without hook evidence, `bridge wait` returns `request_state: "unknown"` along with the latest observed verbatim assistant text (never guessing completion from file quiescence).

## 3. Hardening Invariants

1. **Opaque Log Cursors**:
   - Every `prepare-send`, `read`, and `wait` produces/consumes an opaque JSON-base64 cursor binding: `app`, `session_id`, `path`, `dev`, `ino`, `byte_offset` (always aligned to a complete LF-terminated JSONL record), and `prefix_sha256` (hash of up to the first 4 KiB).
   - Incomplete trailing JSONL lines (no trailing `\n` or partial UTF-8/JSON) are held back for the next poll rather than failing or skipping.
   - File truncation, inode/device replacement, prefix rewrite, missing file, or permission denied produce distinct structured errors — never silently reading a new file from an old offset.
2. **Exact Request Attribution**:
   - `bridge wait` requires an explicit pre-send cursor (`--after-cursor`) and optional `--expected-sha256` (exact SHA-256 of the verbatim submitted UTF-8 text; never prefix matching).
   - For Copilot: locates the newly appended `user.message` after the cursor, captures `messageId` and `interactionId`, and collects all linked `assistant.message` records (`originatingMessageId == messageId` or matching `interactionId`). If multiple distinct matching submissions compete after the cursor, returns `delivery_state: "ambiguous"`.
   - Separates three orthogonal fields in every `wait` response:
     - `delivery_state`: `"unseen" | "matched" | "ambiguous"`
     - `request_state`: `"running" | "awaiting_user_input" | "completed" | "aborted" | "unknown"`
     - `observation_outcome`: `"terminal" | "paused_for_input" | "timeout" | "log_error"`
3. **Resumable `ask_user` & Timeout Handling**:
   - If a Copilot request emits `tool.execution_start` (`toolName == "ask_user"`) without a matching `human_response.recorded` / `tool.execution_complete`, `wait` re-reads once to avoid racing an instant answer, then returns `request_state: "awaiting_user_input"` with exact `tool_call_id`, `message`, `requested_schema`, and updated `resume_cursor` so the caller can resume waiting after the user answers.
   - Timeout ends only the wait observation and returns `resume_cursor`; callers never auto-resend on timeout.
4. **Verbatim UTF-8 & Bounded Pagination**:
   - `bridge read` returns exact UTF-8 message text in order, separating final assistant reply from intermediate tool commentary (optional `--include-commentary`), with `byte_len` and `sha256` per message and explicit pagination (`--offset-chars` / `--max-chars`) so large responses are retrievable byte-for-byte without truncation loss.
5. **SQLite WAL Compatibility**:
   - Read-only `mode=ro` short transactions with bounded `SQLITE_BUSY` backoff, supporting both `.db` (`data.db-wal`/`data.db-shm`) and `.sqlite` (`*-wal`/`*-shm`) sidecar conventions.

## 4. CLI Surface (Phase 1)

- `codex-delegate bridge list [--app copilot|grok|all] [--limit 20] [--active-only]`
- `codex-delegate bridge read --app copilot|grok --session <id> [--last-turns 2] [--after-cursor <cursor>] [--include-commentary] [--offset-chars 0] [--max-chars 32000]`
- `codex-delegate bridge prepare-send --app copilot|grok --session <id> [--message-file <path> | --message <text>]`
  - Returns `{ app, session_id, cursor, expected_sha256, session_state, warning? }` (snapshots current complete-record cursor and computes exact UTF-8 SHA-256 of the message to be submitted).
- `codex-delegate bridge wait --app copilot|grok --session <id> --after-cursor <cursor> [--expected-sha256 <hex>] [--timeout-sec 600]`
  - Blocks without LLM polling until terminal completion, `awaiting_user_input`, `aborted`, or `timeout`; outputs compact structured JSON with verbatim new assistant messages and `resume_cursor`.
