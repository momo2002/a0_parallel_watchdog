# a0_parallel_watchdog

**Parallel Watchdog** — wake idle parent agents when `parallel` jobs finish.

When you dispatch background jobs with `parallel` (`wait: false`) and then end your
turn, you go **idle**: your agent loop has no turns of its own, so nothing tells
you a job finished. The `[EXTRAS]` extras feed only appears on *your next turn* —
which may never come. This plugin closes that gap: it wakes the parent agent with
a short message whenever a parallel job reaches a terminal state.

## How it works

- Extension on the `job_loop` hook point (tick ~60 s) scans
  `context.data["_parallel_jobs"]` of every live context.
- A job in a **terminal state** (`success`, `error`, `timeout`, `cancelled`)\  without the `wake_reported` marker wakes its parent via
  `AgentContext.get(parent_context_id).communicate(UserMessage(...))`.
- Message per state:
  - `success` → "job finished, collect the result via `parallel` await/collect"
    (no resume instructions);
  - `error` / `timeout` / `cancelled` → includes the job id, the (truncated)
    error, and a resume hint (`call_subordinate context_id=<worker> reset:false`
    after inspecting the worker tree).
- `pending` / `running` jobs never wake (the job is still going).
- Idempotent: the `wake_reported` marker is set **only after a successful
  `communicate`** — a failed delivery retries on the next tick; one incident
  means one wake.
- Budget of 8 wakes per tick protects against wake storms; errors are
  truncated to 1000 chars against flooding/injection.
- `Extension.execute` never raises (live-loop contract) — every tick failure
  is logged and retried on the next tick.
- Note: jobs cancelled *on purpose* via `parallel action:"cancel"` are removed
  from the registry by the framework before the next tick, so they do not
  produce a wake — intentional.

## Wall-clock fuse (v0.4.0)

A hung job can sit in `running` forever: the deferred task never finishes, so
no terminal state ever arrives and the wake path never fires. The wall-clock
fuse closes that gap.

- `default_config.yaml` ships `max_wall_seconds: 3600` - a non-terminal job
  whose elapsed time (`started_at`, falling back to `created_at`, against the
  tick clock) reaches the limit is terminated and reported.
- Terminating a job calls `kill_process()` on the worker context (when the
  `worker_context_id` resolves) and `kill()` on `deferred_task` (when it is
  still alive). It **never** calls `reset()`, `AgentContext.remove()` or
  `remove_chat()` - the child context's `chat.json` and working tree survive
  for inspection and resume.
- The job is stamped as `timeout` with an error naming the limit and the
  elapsed time (`Parallel job exceeded max_wall_seconds (<limit>s;
  elapsed=<n>s).`), its UI log item is finalised with a `[timeout]` heading,
  and the parent is woken in the *same* tick through the normal wake path.
- A job that is already terminal is never touched by the fuse; a job without
  usable timestamps is never killed.
- Disabling: `max_wall_seconds: 0`, a negative value or `null` turns the fuse
  off. Invalid values (`true`, `"bad"`, NaN, infinity) fall back to the
  default with a logged warning, so a typo cannot silently disable it.
- Workflow extension: an *active* run under
  `<projects root>/*/.workflows/runs/*/state.json` that still has a pending
  entry for the job may carry `wall_limit_seconds`; the effective limit then
  becomes `max(base limit, wall_limit_seconds + 300 s grace)`. Runs in the
  `CLOSED`/`ABORTED` state, finished job entries and job statuses other than
  `running`/`queued`/`pending` do not extend anything. The projects root
  defaults to `/a0/usr/projects` and can be overridden with `WF_PROJECTS_ROOT`.
  This lookup runs only after the base limit was reached, so healthy ticks do
  no filesystem I/O.
- Cancelled-error race: killing the deferred task makes the background
  coroutine overwrite `state` with `cancelled` and a generic error. The next
  tick restores the truthful `timeout` state and the wall-timeout message
  (the markers are stamped on the job), so the parent sees the real reason.

## System prompt extension (v0.2.0)

A second extension, on the `system_prompt` hook point, appends a short
"watchdog-first async dispatch" section to the system prompt of every agent
running this plugin, so agents stop manually waiting/polling for async
subordinate jobs:

- after a `wait: false` dispatch, do NOT run manual await/poll cycles or
  busy-wait - the watchdog wakes the agent at terminal state;
- collect results on the wake / `[EXTRAS]` notice (a single spaced-out extra
  poll is allowed if genuinely needed);
- never delete a subordinate's working tree after a crash - inspect
  `git log` / `find` first.

The section text lives in the editable file `prompts/agent.system.watchdog.md`
(loaded via `agent.read_prompt`, the standard plugin-local prompt resolution);
an inline fallback constant covers a missing or unreadable file -
`Extension.execute` never raises.

Since v0.3.2 the same prompt file also carries a "Long-running terminal
commands" section: operations expected to run longer than ~1 minute go through
`parallel` job mode (`wait: false`) with a heartbeat, an explicit
`[POLL-RESULT]` end marker, and artifacts written to files - timeouts only
segment output reading, they do not kill the job, and the watchdog wakes the
agent on completion.

## Install

Clone or copy this directory into your Agent Zero plugins folder:

```
usr/plugins/a0_parallel_watchdog/
```

then restart the WebUI - `job_loop` extensions load at process start. No settings,
no configuration.

## Files

```
plugin.yaml                                 # manifest (loader reads plugin.yaml)
extensions/python/job_loop/watchdog.py      # tick + Extension (wake-on-terminal-state)
extensions/python/system_prompt/_10_watchdog_prompt.py  # system_prompt extension
prompts/agent.system.watchdog.md            # editable prompt text (+ inline fallback)
tests/test_parallel_watchdog.py             # unit tests (in-memory stubs)
```

## Tests

Run with the Agent Zero framework runtime:

```
python -m pytest tests/ -q
```

## Requirements

- Agent Zero framework with `helpers/job_loop.py` scheduler ticks and
  `helpers.parallel_tools.PARALLEL_JOBS_KEY` / `ParallelJob` registry.

## License

MIT