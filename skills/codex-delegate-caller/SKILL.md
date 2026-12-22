---
name: codex-delegate-caller
description: Delegate browser or Computer Use verification to Codex Desktop from GitHub Copilot Desktop or Grok Build Desktop. Select a worker, coordinate shared UI resources, and collect a compact result without repeated status calls.
---

# Delegate a verification job

1. Write a request with a concrete goal, target, observable assertions, and execution budget. Use a unique idempotency key for each logical job and keep the same key if its submission reply is lost.
2. List registered workers for the project with `codex-delegate thread list --cwd "$PWD"` or `delegate_threads` with `action: "list"`. Reuse a suitable thread in that project. If none is suitable, or if you need a separate thread for concurrent work, create one through the configured Hub with `thread create --cwd "$PWD"` or `delegate_threads` with `action: "create"` and the project `cwd`. Enable projectless creation only when the task can run in that context.
   - **Recommended model & reasoning defaults** when creating a worker thread (unless the user specifies otherwise):
     - Computer Use or browser visual verification (default): `--model gpt-6.1-terra --thinking medium` (use `low` for simple fixed UI steps; escalate to `high` only for complex visual debugging or root-cause triage).
     - Code-heavy, non-visual, or deep-reasoning verification: `--model gpt-6.2-sol --thinking high`.
     - Dedicated Hub thread (`Codex Delegate Hub`): `gpt-6-luna` at `low`.
3. Set the same `lock_key` for jobs that share a window, app, or other exclusive UI resource. For independent windows, use different worker threads and omit the shared key. Each thread already runs one job at a time.
4. In GitHub Copilot Desktop, prefer the `bash` tool with `mode="async"` and let process completion deliver the result without polling calls.

   ```sh
   codex-delegate run --thread "$worker_thread_id" --spec request.json --timeout-sec 600
   ```

5. In Grok Build Desktop, use the `codex-delegate mcp` server. Call `delegate_start` with the thread and inline request, save the returned `job_id`, then call `delegate_wait` with that ID. A wait that returns `status: "running"` has reached its caller-side deadline. If you still need the result, wait again on the same ID. Use `delegate_status` for a status snapshot.
6. Read the returned result summary and checks. Open only relevant failure artifacts. When the result is `blocked_needs_user`, surface its `next_action_hint`.
