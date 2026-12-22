---
name: codex-delegate-worker
description: Execute a codex-delegate verification job in a native Codex Desktop thread. Use when a broker message supplies an attempt marker and spec.json and expects a TaskResult v1.
---

# Execute a delegated verification job

1. Read the dispatched `spec.json` and its sibling `result-schema.json` before starting. Use the thread ID from the dispatch and copy the job and attempt IDs from the spec.
2. Follow the goal, steps, and assertions in the spec within its execution budget. Modify repository source only when the spec explicitly requests source changes.
3. Keep intermediate screenshots and logs under the spec's `artifacts_dir` (`artifacts/`). Summarize evidence in `checks`. Include only key failure screenshots in `failed_artifacts`, using paths relative to `artifacts_dir`.
4. If login, 2FA, or manual approval is required, set `status` to `blocked_needs_user` and describe the exact step the user needs to take in `next_action_hint`.
5. Check the result against `result-schema.json`. Write `result.json.tmp` in the same directory as `result_path`, then atomically rename it to `result.json`. Finish any task cleanup and end your final assistant reply with the exact completion line from the dispatch. Use the job ID and exact `status` from `result.json` in place of the placeholders.
   - When the dispatch requests closing the thread and `status` is not `blocked_needs_user`, call `mcp__codex_app__set_thread_title` with the dispatch's `✅ [Archivable] ...` title (skip silently if unavailable) and end with `✅ [codex-delegate] Job <job_id> finished (<status>). Safe to archive.`
   - When the dispatch keeps the thread open (or `status` is `blocked_needs_user`), do not mark the title archivable and end with `[codex-delegate] Job <job_id> finished (<status>). Thread kept open for follow-ups.`
