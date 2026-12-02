"""[D19-A] Watchdog for terminal states of ``parallel`` jobs (wake-on-error).

Framework seam: ``helpers.job_loop.scheduler_tick`` (~60 s) calls
``call_extensions_async("job_loop")``. This extension then scans
``context.data["_parallel_jobs"]`` of every live (parent) context and wakes
the idle parent when a job has finished in a terminal state (D19-A errata:
ANY terminal state - ``success``/``error``/``timeout``/``cancelled``) without
the ``wake_reported`` flag - otherwise the parent only learns about it from
[EXTRAS] on a manual await (~15 min), and a ``success`` result sits
uncollected until a human writes.

Wake: ``AgentContext.get(job.parent_context_id).communicate(UserMessage(...))``
with content: job_id, error, resume instruction (``call_subordinate`` with the
worker's ``context_id``, ``reset:false``, after inspecting ``git log``/``find``
in the worker tree). The ``wake_reported`` marker is set ONLY after a
successful ``communicate`` - a failed deliver means a retry on the next tick
(idempotency: one incident = one wake).

v0.4.0 adds a hard wall-clock fuse (``max_wall_seconds``, default 3600 s): a
non-terminal job whose elapsed time reaches the effective limit is terminated
(worker process + deferred task) and stamped as ``timeout`` so the wake path
reports it in the same tick. An active ``.workflows`` run may extend the limit
for its own job (``wall_limit_seconds`` plus a grace window). Child forensics
survive: the fuse never resets the worker context, never removes the child
context and never deletes its chat or working tree.

v0.4.2 (issue #56) persists the fingerprint of every terminal incident
(``state`` + ``completed_at``) per context in
``context.data["_parallel_watchdog_consumed"]``. The transient
``wake_reported`` job attribute is lost whenever a job object is rehydrated
(context data reload, process restart), which re-woke the parent for the same
finished job on every sweep while it never collected. A consumed fingerprint
suppresses that repeat wake even without the marker, and entries whose job id
vanished from ``_parallel_jobs`` are pruned so the store stays bounded.

HARD CONTRACT (the _roman_transport pattern): ``Extension.execute`` runs in
the LIVE agent process - it must NEVER raise; every tick failure is logged
and comes back on the next tick.

Note: PEP 563 postponed annotations (a ``__future__`` annotations import) are
FORBIDDEN here - the framework loader (helpers.modules.import_module) does
not register this module in sys.modules, so postponed annotations crash
``@dataclass`` (incident 2026-10-03, commit 622a0fa _roman_transport). Native
Python 3.12 annotation syntax is used throughout.
"""

import json
import math
import os
import re
import time
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from helpers import extension
from helpers.parallel_tools import (
    PARALLEL_JOBS_KEY,
    TERMINAL_STATES,
    ParallelJob,
)
from helpers.print_style import PrintStyle

# D19-A errata (in-vivo review 2026-10-11): wake on EVERY terminal state -
# an idle parent (after a wait:false dispatch) would never collect even a
# success result until a human writes.
WAKE_STATES = set(TERMINAL_STATES)
WAKE_MARKER_ATTR = "wake_reported"
MARKER_ATTR = WAKE_MARKER_ATTR
# INV-Q1-1: fallback wake routing is forbidden. A wake whose parent context
# cannot be resolved is dropped permanently and stamped with this marker so a
# later tick cannot resend it to a wrong (fallback) context.
DROP_MARKER_ATTR = "wake_dropped"
# Issue #56: per-context persistence of consumed terminal incidents. The
# transient job attribute is unreliable (job objects are rehydrated from
# context data), so an already-woken incident is remembered by fingerprint
# ``{job_id: {"state": ..., "completed_at": ...}}`` in the context data.
CONSUMED_KEY = "_parallel_watchdog_consumed"
MAX_WAKES_PER_TICK = 8
MAX_ERROR_CHARS = 1000

STATE_LABELS = {
    "error": "finished with error",
    "timeout": "timed out (timeout)",
    "cancelled": "cancelled",
    "success": "finished successfully",
}

# --- wall-clock fuse (v0.4.0) -------------------------------------------
PLUGIN_NAME = "a0_parallel_watchdog"
DEFAULT_MAX_WALL_SECONDS: float = 3600.0
WORKFLOW_EXTENSION_GRACE_SECONDS: float = 300.0
WALL_TIMEOUT_MARKER_ATTR = "_watchdog_wall_timed_out"
WALL_TIMEOUT_ERROR_ATTR = "_watchdog_wall_timeout_error"
# Issue #56 + ws-07: the CancelledError handler rewrites
# ``job.completed_at``; the truthful fuse timestamp lives here.
WALL_TIMEOUT_COMPLETED_AT_ATTR = "_watchdog_wall_timeout_completed_at"
MAX_WORKFLOW_STATE_BYTES = 1024 * 1024

DEFAULT_PROJECTS_ROOT = "/a0/usr/projects"
WORKFLOW_STATE_GLOB = "*/.workflows/runs/*/state.json"
INACTIVE_WORKFLOW_STATES = {"CLOSED", "ABORTED"}
ACTIVE_JOB_STATUSES = {None, "running", "queued", "pending"}


def _log(message: str) -> None:
    """Log a watchdog warning without ever raising (live-loop contract)."""
    try:
        PrintStyle.warning(f"parallel-watchdog: {message}")
    except Exception:  # noqa: BLE001 - logging must never break a tick
        pass


@dataclass
class TickReport:
    """One tick outcome (oracle for tests; source for log lines)."""

    scanned_contexts: int = 0
    woken: int = 0
    already_reported: int = 0
    deferred: int = 0
    dropped: int = 0
    errors: int = 0
    timed_out: int = 0

    @property
    def checked(self) -> int:
        """Alias of ``scanned_contexts`` (report naming parity)."""
        return self.scanned_contexts

    @checked.setter
    def checked(self, value: int) -> None:
        self.scanned_contexts = value

    @property
    def skipped_reported(self) -> int:
        """Alias of ``already_reported`` (jobs skipped by a wake marker)."""
        return self.already_reported

    @skipped_reported.setter
    def skipped_reported(self, value: int) -> None:
        self.already_reported = value


def _default_contexts() -> list[Any]:
    """Default seam: all live contexts (lazy import, lightweight module)."""
    from agent import AgentContext

    return list(AgentContext.all())


def _default_context_get(context_id: str) -> Any:
    """Default seam: context lookup by id (parent or worker)."""
    from agent import AgentContext

    return AgentContext.get(context_id)


def _default_now() -> float:
    """Default clock seam (wall-clock seconds)."""
    return time.time()


def _default_config_get(context: Any) -> Mapping[str, Any] | None:
    """Default config seam: the plugin config for the given context.

    Returns the plugin configuration mapping (``default_config.yaml``
    underneath) or ``None`` when it cannot be resolved. Never raises.
    """
    try:
        from helpers import plugins

        agent = getattr(context, "agent0", None)
        result = plugins.get_plugin_config(PLUGIN_NAME, agent=agent)
        if isinstance(result, Mapping):
            return result
        return None
    except Exception:  # noqa: BLE001 - a broken config seam degrades to None
        return None


def resolve_max_wall_seconds(
    config: Mapping[str, Any] | None,
) -> float | None:
    """Resolve the wall-clock fuse limit from the plugin config.

    Contract:

    - missing config or a missing ``max_wall_seconds`` key -> the default
      ``DEFAULT_MAX_WALL_SECONDS`` (a fresh install is protected);
    - explicit ``None`` -> ``None`` (fuse disabled);
    - ``0`` or a negative value -> ``None`` (explicitly disabled);
    - ``bool`` values are rejected (``bool`` is an ``int`` subclass) and
      fall back to the default with a warning;
    - non-numeric, non-finite values fall back to the default with a
      warning, so a typo can never silently disable the fuse.
    """
    if config is None or "max_wall_seconds" not in config:
        return DEFAULT_MAX_WALL_SECONDS

    raw = config["max_wall_seconds"]
    if raw is None:
        return None
    if isinstance(raw, bool):
        _log(
            f"invalid max_wall_seconds {raw!r} (bool); "
            f"using {DEFAULT_MAX_WALL_SECONDS:g}s"
        )
        return DEFAULT_MAX_WALL_SECONDS
    try:
        value = float(raw)
    except (TypeError, ValueError):
        _log(
            f"invalid max_wall_seconds {raw!r}; "
            f"using {DEFAULT_MAX_WALL_SECONDS:g}s"
        )
        return DEFAULT_MAX_WALL_SECONDS
    if not math.isfinite(value):
        _log(
            f"non-finite max_wall_seconds {raw!r}; "
            f"using {DEFAULT_MAX_WALL_SECONDS:g}s"
        )
        return DEFAULT_MAX_WALL_SECONDS
    if value <= 0:
        return None
    return value


# --- idle-stream fuse (v0.5.0, Gitea #60 Pillar 3 & #58) -----------------
# A long reasoning/response stream does not update ``last_message`` per
# chunk (only ``hist_add_message`` does), so a stalled stream would look
# identical to a healthy one. The chunk heartbeat extensions stamp
# ``STREAM_HEARTBEAT_KEY`` on the worker context for every non-empty chunk;
# the fuse below kills a job only when NEITHER the heartbeat NOR a message
# NOR ``started_at`` is fresh, and never while a tool/PTY is running.
DEFAULT_IDLE_STREAM_SECONDS: float = 180.0
STREAM_HEARTBEAT_KEY = "_watchdog_last_stream_at"
IDLE_FUSE_MARKER_ATTR = "_watchdog_idle_fuse_fired"
IDLE_FUSE_ERROR_ATTR = "_watchdog_idle_fuse_error"
# Issue #56 + ws-07: symmetric guard for the idle fuse.
IDLE_FUSE_COMPLETED_AT_ATTR = "_watchdog_idle_fuse_completed_at"
CET_STATE_KEY = "_cet_state"


def resolve_idle_stream_timeout(
    config: Mapping[str, Any] | None,
) -> float | None:
    """Resolve the stalled-LLM idle limit from the plugin config.

    Mirrors :func:`resolve_max_wall_seconds`:

    - missing config or a missing ``idle_stream_timeout`` key -> the default
      ``DEFAULT_IDLE_STREAM_SECONDS`` (a fresh install is protected);
    - explicit ``None`` -> ``None`` (fuse disabled);
    - ``0`` or a negative value -> ``None`` (explicitly disabled);
    - ``bool`` values are rejected (``bool`` is an ``int`` subclass) and
      fall back to the default with a warning;
    - non-numeric, non-finite values fall back to the default with a
      warning, so a typo can never silently disable the fuse.
    """
    if config is None or "idle_stream_timeout" not in config:
        return DEFAULT_IDLE_STREAM_SECONDS

    raw = config["idle_stream_timeout"]
    if raw is None:
        return None
    if isinstance(raw, bool):
        _log(
            f"invalid idle_stream_timeout {raw!r} (bool); "
            f"using {DEFAULT_IDLE_STREAM_SECONDS:g}s"
        )
        return DEFAULT_IDLE_STREAM_SECONDS
    try:
        value = float(raw)
    except (TypeError, ValueError):
        _log(
            f"invalid idle_stream_timeout {raw!r}; "
            f"using {DEFAULT_IDLE_STREAM_SECONDS:g}s"
        )
        return DEFAULT_IDLE_STREAM_SECONDS
    if not math.isfinite(value):
        _log(
            f"non-finite idle_stream_timeout {raw!r}; "
            f"using {DEFAULT_IDLE_STREAM_SECONDS:g}s"
        )
        return DEFAULT_IDLE_STREAM_SECONDS
    if value <= 0:
        return None
    return value


def _clip_error(error: str) -> str:
    """Truncate an overly long error (TH-D-07/TH-S-01: flood, injection)."""
    if len(error) <= MAX_ERROR_CHARS:
        return error
    cut = len(error) - MAX_ERROR_CHARS
    return error[:MAX_ERROR_CHARS] + f" ...[truncated {cut} chars]"


# Issue #56 (second half): a dispatch can fail WITHOUT raising an unhandled
# exception into the job runner. ``_tool_access`` refusals, uninitialized tool
# resolutions, ``RepairableException`` and malformed-dispatch envelopes come
# back as ``job.result`` while ``job.state`` is still ``"success"`` - a blind
# ``state == "success"`` check then tells the parent to "collect" a result that
# is really an error. These patterns are anchored on the tool-dispatch wording
# (tool name in quotes) or on a leading fatal prefix, so a normal report that
# merely mentions the word "error" in prose never matches.
_SOFT_BLOCKED_TOOL_RE = re.compile(
    r"\bTool\s+[\x22\x27][^\x22\x27]*[\x22\x27]\s+is\s+blocked",
    re.IGNORECASE,
)
_SOFT_TOOL_NOT_FOUND_RE = re.compile(
    r"\bTool\s+[\x22\x27][^\x22\x27]*[\x22\x27]\s+not\s+found",
    re.IGNORECASE,
)
_SOFT_PHRASES = (
    "is blocked for agent profile",
    "blocked by _tool_access",
    "not found or could not be initialized",
)
_SOFT_PREFIXES = (
    "error:",
    "repairableexception:",
    "critical error:",
    "[system: error",
)
MAX_SOFT_SNIPPET_CHARS = 240


def _soft_dispatch_error(job: ParallelJob) -> str | None:
    """Return the soft-failure snippet of a ``success`` job, else ``None``.

    Only job ``result`` text is inspected - never ``job.error`` (a normal
    ``error``/``timeout``/``cancelled`` job is already reported as an error by
    ``build_wake_message``). The match is deliberately narrow (dispatch
    wording or a leading fatal prefix) so a legitimate long markdown QA or
    code report that mentions "error" in prose stays a success.
    """
    if str(job.state) != "success":
        return None
    result = getattr(job, "result", None)
    if not isinstance(result, str):
        return None
    text = result.strip()
    if not text:
        return None

    matched = bool(
        _SOFT_BLOCKED_TOOL_RE.search(text)
        or _SOFT_TOOL_NOT_FOUND_RE.search(text)
    )
    if not matched:
        lowered = text.casefold()
        matched = any(phrase in lowered for phrase in _SOFT_PHRASES)
    if not matched:
        matched = any(lowered.startswith(p) for p in _SOFT_PREFIXES)
    if not matched:
        return None

    snippet = " ".join(text.split())
    if len(snippet) > MAX_SOFT_SNIPPET_CHARS:
        snippet = snippet[:MAX_SOFT_SNIPPET_CHARS].rstrip() + "..."
    return snippet


def build_wake_message(job: ParallelJob) -> str:
    """Wake content per state (D19-A errata: success -> collect the result).

    ``error``/``timeout``/``cancelled``: job_id, error, resume instruction
    (``call_subordinate`` with the worker context, ``reset:false``).
    ``success``: collect instruction via ``parallel await/collect`` - WITHOUT
    any resume instruction (nothing is broken, the result sits uncollected).
    A ``success`` whose ``result`` is a soft dispatch failure (issue #56) is
    reported as an error instead of a success.
    """
    state = str(job.state)
    if state == "success":
        soft_error = _soft_dispatch_error(job)
        if soft_error is None:
            # content 1:1 from the D19-A errata (no tool_name - keep the message
            # short; the tool is visible in the job record anyway)
            return (
                f"[parallel-watchdog] Job {job.id} finished successfully. "
                "Collect the result via "
                f"parallel await/collect job_ids=[{job.id}] (report in result)."
            )
        worker = str(job.worker_context_id or "").strip()
        resume = (
            f" (resume context_id={worker} reset:false if applicable)"
            if worker
            else ""
        )
        return (
            f"[parallel-watchdog] Job {job.id} ({job.tool_name}) finished with "
            f"error (soft-fail in result): {soft_error}. Inspect result via "
            f"parallel await/collect job_ids=[{job.id}] and handle failure"
            f"{resume}."
        )
    label = STATE_LABELS.get(state, f"terminal state {state}")
    error = str(job.error or "").strip() or "no error details available"
    error = _clip_error(error)
    worker = str(job.worker_context_id or "").strip() or "<none>"
    lines = [
        f"[parallel-watchdog] Job {job.id} ({job.tool_name}) {label}: {error}.",
        "Resume via call_subordinate "
        f"context_id={worker} reset:false, after inspecting git log/find "
        "in the worker tree (if the worker context does not exist, do not resume).",
    ]
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# wall-clock fuse helpers (v0.4.0)
# ---------------------------------------------------------------------------


def _job_elapsed_seconds(job: Any, now: float) -> float | None:
    """Elapsed wall-clock seconds for a job, or ``None`` when unknown.

    A completed job or a stub without any timestamp returns ``None`` so the
    fuse never kills a job it cannot measure.
    """
    if getattr(job, "completed_at", None) is not None:
        return None
    start = getattr(job, "started_at", None)
    if start is None:
        start = getattr(job, "created_at", None)
    if start is None or isinstance(start, bool):
        return None
    try:
        return max(0.0, now - float(start))
    except (TypeError, ValueError):
        return None


def _lookup_workflow_wall_limit(
    job_id: str, projects_root: Path | None = None
) -> float | None:
    """Best wall limit extension granted by an active workflow run.

    Scans ``<projects root>/*/.workflows/runs/*/state.json`` for the given
    job and returns ``wall_limit_seconds + grace`` for the largest active
    entry, or ``None`` when no active run extends the job. Called only when
    a job has ALREADY reached the base limit, so healthy ticks do no
    filesystem I/O. Never raises; every unreadable/garbage state file is
    skipped.
    """
    try:
        raw_root = projects_root or os.environ.get("WF_PROJECTS_ROOT")
        root = Path(raw_root) if raw_root else Path(DEFAULT_PROJECTS_ROOT)
        if not root.is_dir():
            return None

        best: float | None = None
        for state_file in root.glob(WORKFLOW_STATE_GLOB):
            try:
                if state_file.stat().st_size > MAX_WORKFLOW_STATE_BYTES:
                    continue
                data = json.loads(state_file.read_text(encoding="utf-8"))
            except Exception:  # noqa: BLE001 - skip unreadable run state
                continue
            if not isinstance(data, Mapping):
                continue
            if data.get("state") in INACTIVE_WORKFLOW_STATES:
                continue
            jobs = data.get("jobs")
            if not isinstance(jobs, Mapping):
                continue
            entry = jobs.get(job_id)
            if not isinstance(entry, Mapping):
                continue
            if entry.get("finished_at") is not None:
                continue
            if entry.get("status") not in ACTIVE_JOB_STATUSES:
                continue
            wf_limit = entry.get("wall_limit_seconds")
            if wf_limit is None or isinstance(wf_limit, bool):
                continue
            try:
                value = float(wf_limit)
            except (TypeError, ValueError):
                continue
            if not math.isfinite(value) or value <= 0:
                continue
            candidate = value + WORKFLOW_EXTENSION_GRACE_SECONDS
            if best is None or candidate > best:
                best = candidate
        return best
    except Exception:  # noqa: BLE001 - the fuse must never raise
        return None


def _resolve_limits_for_context(
    config_get: Callable[[Any], Mapping[str, Any] | None] | None,
    context: Any,
) -> tuple[float | None, float | None]:
    """Resolve ``(wall_limit, idle_limit)`` with ONE config read per context.

    Both fuses share the plugin configuration, so reading it once per context
    per tick keeps the config seam call count stable (one read per scanned
    context) and guarantees both limits come from the same snapshot.

    Failure policy differs by fuse on purpose: a broken seam keeps the
    protective wall default (fail-closed) while the idle fuse degrades to
    disabled (fail-open), because an unreliable probe must never terminate a
    job that may be running a healthy long command.
    """
    if config_get is None:
        return DEFAULT_MAX_WALL_SECONDS, DEFAULT_IDLE_STREAM_SECONDS
    try:
        config = config_get(context)
    except Exception as exc:  # noqa: BLE001 - broken seam = safe default
        _log(f"config lookup failed; using the default wall limit ({exc})")
        return DEFAULT_MAX_WALL_SECONDS, None
    try:
        wall_limit = resolve_max_wall_seconds(config)
    except Exception as exc:  # noqa: BLE001 - broken config = safe default
        _log(f"config resolution failed; using the default wall limit ({exc})")
        wall_limit = DEFAULT_MAX_WALL_SECONDS
    try:
        idle_limit = resolve_idle_stream_timeout(config)
    except Exception as exc:  # noqa: BLE001 - broken config = idle disabled
        _log(f"idle config resolution failed; idle fuse disabled ({exc})")
        idle_limit = None
    return wall_limit, idle_limit


def _resolve_limit_for_context(
    config_get: Callable[[Any], Mapping[str, Any] | None] | None,
    context: Any,
) -> float | None:
    """Resolve the wall-clock fuse limit for one context."""
    return _resolve_limits_for_context(config_get, context)[0]


def _effective_wall_limit(
    job: Any,
    elapsed: float,
    base_limit: float,
    workflow_wall_limit_fn: Callable[[str], float | None] | None,
) -> float:
    """Effective limit for a job (base limit or a workflow extension)."""
    if elapsed < base_limit or workflow_wall_limit_fn is None:
        return base_limit
    job_id = str(getattr(job, "id", "") or "")
    try:
        ext_limit = workflow_wall_limit_fn(job_id)
    except Exception as exc:  # noqa: BLE001 - seam failure = base limit
        _log(f"workflow wall limit lookup failed for {job_id}: {exc}")
        return base_limit
    if ext_limit is None or isinstance(ext_limit, bool):
        return base_limit
    try:
        ext_value = float(ext_limit)
    except (TypeError, ValueError):
        return base_limit
    if not math.isfinite(ext_value) or ext_value <= 0:
        return base_limit
    return max(base_limit, ext_value)


def _kill_worker_process(job: Any, context_get: Callable[[str], Any]) -> None:
    """Terminate the worker agent process (never reset the child context)."""
    worker_id = getattr(job, "worker_context_id", None)
    if not isinstance(worker_id, str) or not worker_id.strip():
        return
    try:
        worker_ctx = context_get(worker_id.strip())
    except Exception as exc:  # noqa: BLE001 - kill is best-effort
        _log(f"worker lookup failed for {getattr(job, 'id', '?')}: {exc}")
        return
    if worker_ctx is None:
        return
    kill_process = getattr(worker_ctx, "kill_process", None)
    if not callable(kill_process):
        return
    try:
        kill_process()
    except Exception as exc:  # noqa: BLE001 - kill is best-effort
        _log(f"worker kill_process failed for {getattr(job, 'id', '?')}: {exc}")


def _kill_deferred_task(job: Any) -> None:
    """Kill the job's deferred task when it is still alive (best-effort)."""
    deferred = getattr(job, "deferred_task", None)
    if deferred is None:
        return
    is_alive = getattr(deferred, "is_alive", None)
    if callable(is_alive):
        try:
            alive = bool(is_alive())
        except Exception:  # noqa: BLE001 - unknown liveness = treat as alive
            alive = True
    else:
        alive = True
    kill = getattr(deferred, "kill", None)
    if not alive or not callable(kill):
        return
    try:
        kill()
    except Exception as exc:  # noqa: BLE001 - kill is best-effort
        _log(f"deferred kill failed for {getattr(job, 'id', '?')}: {exc}")


def _restore_wall_timeout_state(job: Any) -> None:
    """Restore the timeout state overwritten by a ``CancelledError`` handler.

    Killing ``deferred_task`` makes the background coroutine write
    ``state = "cancelled"`` / ``error = "Parallel job was cancelled."`` after
    the fuse already stamped the job. Restoring here keeps the truthful
    terminal state and the wall-timeout message for the wake path.
    """
    job.state = "timeout"
    saved_error = getattr(job, WALL_TIMEOUT_ERROR_ATTR, None)
    if saved_error:
        job.error = saved_error
    saved_completed_at = getattr(job, WALL_TIMEOUT_COMPLETED_AT_ATTR, None)
    if saved_completed_at is not None:
        job.completed_at = saved_completed_at


def _restore_idle_timeout_state(job: Any) -> None:
    """Restore the idle-timeout state overwritten by a ``CancelledError``.

    Same failure mode as the wall fuse: killing ``deferred_task`` lets the
    background coroutine write ``state = "cancelled"`` after the fuse already
    stamped the truthful ``timeout`` state and the idle-fuse message.
    """
    job.state = "timeout"
    saved_error = getattr(job, IDLE_FUSE_ERROR_ATTR, None)
    if saved_error:
        job.error = saved_error
    saved_completed_at = getattr(job, IDLE_FUSE_COMPLETED_AT_ATTR, None)
    if saved_completed_at is not None:
        job.completed_at = saved_completed_at


def _apply_wall_fuse(
    job: Any,
    now: float | None,
    base_limit: float | None,
    workflow_wall_limit_fn: Callable[[str], float | None] | None,
    context_get: Callable[[str], Any],
) -> tuple[bool, float | None]:
    """Terminate a job past its effective wall limit.

    Returns ``(killed, elapsed)``; ``elapsed`` is filled for logging even
    when the job was left untouched. A ``None`` clock means the clock seam
    is broken for this tick: the fuse is skipped entirely and no job is
    ever terminated on an unknown amount of elapsed time.
    """
    if now is None:
        return False, None
    if base_limit is None:
        return False, None
    if job.state in WAKE_STATES:
        return False, None
    if getattr(job, WALL_TIMEOUT_MARKER_ATTR, False):
        return False, None
    elapsed = _job_elapsed_seconds(job, now)
    if elapsed is None or elapsed < base_limit:
        return False, elapsed

    effective_limit = _effective_wall_limit(
        job, elapsed, base_limit, workflow_wall_limit_fn
    )
    if elapsed < effective_limit:
        return False, elapsed

    error_msg = (
        "Parallel job exceeded max_wall_seconds "
        f"({effective_limit:g}s; elapsed={elapsed:.1f}s)."
    )
    _kill_worker_process(job, context_get)
    _kill_deferred_task(job)

    setattr(job, WALL_TIMEOUT_MARKER_ATTR, True)
    setattr(job, WALL_TIMEOUT_ERROR_ATTR, error_msg)
    setattr(job, WALL_TIMEOUT_COMPLETED_AT_ATTR, now)
    job.state = "timeout"
    job.error = error_msg
    if (
        getattr(job, "started_at", None) is None
        and getattr(job, "created_at", None) is not None
    ):
        job.started_at = job.created_at
    job.completed_at = now

    log_item = getattr(job, "log_item", None)
    if log_item is not None:
        update = getattr(log_item, "update", None)
        if callable(update):
            tool_name = getattr(job, "tool_name", "job")
            try:
                update(temp=False, heading=f"Parallel {tool_name} [timeout]")
            except Exception as exc:  # noqa: BLE001 - UI log is best-effort
                _log(f"log update failed for {getattr(job, 'id', '?')}: {exc}")

    _log(f"job {getattr(job, 'id', '?')} {error_msg}")
    return True, elapsed


# ---------------------------------------------------------------------------
# idle-stream fuse helpers (v0.5.0)
# ---------------------------------------------------------------------------


def _resolve_idle_limit_for_context(
    config_get: Callable[[Any], Mapping[str, Any] | None] | None,
    context: Any,
) -> float | None:
    """Resolve the idle-stream limit for one context.

    Thin wrapper over :func:`_resolve_limits_for_context` so a caller that
    only needs the idle limit still performs exactly ONE config read. Unlike
    the wall fuse there is no protective fallback: a broken config seam
    resolves to ``None`` (fuse disabled for this tick) so an unreliable
    configuration can never terminate a job.
    """
    return _resolve_limits_for_context(config_get, context)[1]


def _context_data_get(context: Any, key: str) -> Any:
    """Read ``key`` from a context, tolerating fakes without ``get_data``."""
    getter = getattr(context, "get_data", None)
    if callable(getter):
        try:
            return getter(key)
        except Exception:  # noqa: BLE001 - unreadable data = absent
            return None
    data = getattr(context, "data", None)
    if isinstance(data, Mapping):
        return data.get(key)
    return None


def _shell_is_running(shell: Any) -> bool:
    """True when a ``ShellWrap``-shaped entry reports an active PTY."""
    running = getattr(shell, "running", None)
    if callable(running):  # pragma: no cover - defensive shape
        try:
            return bool(running())
        except Exception:  # noqa: BLE001 - unknown state = not running
            return False
    return bool(running)


def _agent_has_active_pty(agent: Any) -> bool:
    """True when any ``_cet_state`` shell of the agent is still running."""
    getter = getattr(agent, "get_data", None)
    if not callable(getter):
        return False
    try:
        state = getter(CET_STATE_KEY)
    except Exception:  # noqa: BLE001 - unreadable state = no signal
        return False
    shells = getattr(state, "shells", None)
    if not isinstance(shells, Mapping):
        return False
    return any(_shell_is_running(shell) for shell in shells.values())


def _is_child_actively_executing_tool(worker_ctx: Any) -> bool:
    """INV-WD-1: true while the worker runs a tool or an active PTY shell.

    A long ``pytest``/build runs *inside* ``tool_execute``: while it runs,
    ``loop_data.current_tool`` is set and a ``_cet_state`` shell is marked
    ``running``. Both signals must block the idle fuse - a false kill of a
    healthy long-running command is the worst possible failure mode.
    """
    if worker_ctx is None:
        return False
    for attribute in ("streaming_agent", "agent0"):
        try:
            agent = getattr(worker_ctx, attribute, None)
        except Exception:  # noqa: BLE001 - broken probe = no signal
            agent = None
        if agent is None:
            continue
        loop_data = getattr(agent, "loop_data", None)
        if getattr(loop_data, "current_tool", None) is not None:
            return True
        if _agent_has_active_pty(agent):
            return True
    return False


def _coerce_timestamp(value: Any) -> float | None:
    """Coerce a datetime/float timestamp to ``float`` seconds, else ``None``."""
    if value is None or isinstance(value, bool):
        return None
    to_timestamp = getattr(value, "timestamp", None)
    if callable(to_timestamp):
        try:
            result = float(to_timestamp())
        except Exception:  # noqa: BLE001 - unusable datetime
            return None
        return result if math.isfinite(result) else None
    try:
        result = float(value)
    except (TypeError, ValueError):
        return None
    return result if math.isfinite(result) else None


def _has_activity_probe(worker_ctx: Any) -> bool:
    """INV-WD-3: true only when the worker exposes a child-activity source.

    The idle fuse measures *child* activity (chunk heartbeat, history
    message). A context that exposes neither a data store nor a
    ``last_message`` cannot be probed at all - killing it would just be the
    wall fuse under another name, so such a job is left alone.
    """
    if worker_ctx is None:
        return False
    if callable(getattr(worker_ctx, "get_data", None)):
        return True
    if isinstance(getattr(worker_ctx, "data", None), Mapping):
        return True
    return getattr(worker_ctx, "last_message", None) is not None


def _last_child_activity_ts(job: Any, worker_ctx: Any) -> float:
    """Latest activity timestamp: heartbeat, last message and job start.

    Missing or unusable values are ignored; the job ``started_at`` (then
    ``created_at``) is always a floor so a fresh job is never instantly
    considered idle.
    """
    candidates: list[float] = []
    for raw in (
        getattr(job, "started_at", None),
        getattr(job, "created_at", None),
    ):
        value = _coerce_timestamp(raw)
        if value is not None:
            candidates.append(value)
    if worker_ctx is not None:
        value = _coerce_timestamp(_context_data_get(worker_ctx, STREAM_HEARTBEAT_KEY))
        if value is not None:
            candidates.append(value)
        value = _coerce_timestamp(getattr(worker_ctx, "last_message", None))
        if value is not None:
            candidates.append(value)
    return max(candidates) if candidates else 0.0


def _apply_idle_stream_timeout(
    job: Any,
    *,
    now: float | None,
    idle_limit: float | None,
    context_get: Callable[[str], Any],
) -> bool:
    """Terminate a job whose worker stopped producing any activity.

    Returns ``True`` when the job was terminated in this call. Never kills
    when (INV-WD-1..4):

    - the limit is disabled/broken (``None``);
    - the clock seam is broken (``now is None``);
    - the job is not ``running`` or was already stamped;
    - the worker context cannot be resolved (cannot probe = do not kill);
    - the worker is actively executing a tool or a PTY shell;
    - the last activity is within the limit.
    """
    if now is None or idle_limit is None:
        return False
    if str(getattr(job, "state", "")) != "running":
        return False
    if getattr(job, IDLE_FUSE_MARKER_ATTR, False):
        return False

    worker_ctx = None
    worker_id = getattr(job, "worker_context_id", None)
    if isinstance(worker_id, str) and worker_id.strip():
        try:
            worker_ctx = context_get(worker_id.strip())
        except Exception as exc:  # noqa: BLE001 - unprobeable = do not kill
            _log(
                f"idle worker lookup failed for {getattr(job, 'id', '?')}: {exc}"
            )
            return False
    if worker_ctx is None:
        return False
    if not _has_activity_probe(worker_ctx):
        return False

    if _is_child_actively_executing_tool(worker_ctx):
        return False

    last_activity = _last_child_activity_ts(job, worker_ctx)
    idle_for = now - last_activity
    if idle_for <= idle_limit:
        return False

    error_msg = (
        "Watchdog idle-stream timeout: no LLM stream chunks or tool activity "
        f"for {idle_for:.1f}s > {idle_limit:.1f}s "
        f"(resume context {worker_id} with reset=false)"
    )
    _kill_worker_process(job, context_get)
    _kill_deferred_task(job)

    setattr(job, IDLE_FUSE_MARKER_ATTR, True)
    setattr(job, IDLE_FUSE_ERROR_ATTR, error_msg)
    setattr(job, IDLE_FUSE_COMPLETED_AT_ATTR, now)
    job.state = "timeout"
    job.error = error_msg
    if (
        getattr(job, "started_at", None) is None
        and getattr(job, "created_at", None) is not None
    ):
        job.started_at = job.created_at
    job.completed_at = now

    log_item = getattr(job, "log_item", None)
    if log_item is not None:
        update = getattr(log_item, "update", None)
        if callable(update):
            tool_name = getattr(job, "tool_name", "job")
            try:
                update(temp=False, heading=f"Parallel {tool_name} [timeout]")
            except Exception as exc:  # noqa: BLE001 - UI log is best-effort
                _log(
                    f"idle log update failed for {getattr(job, 'id', '?')}: {exc}"
                )

    _log(f"job {getattr(job, 'id', '?')} {error_msg}")
    return True


# ---------------------------------------------------------------------------
# wake helpers
# ---------------------------------------------------------------------------


def _context_busy(target: Any) -> bool:
    """INV-Q1-2: conservative busy check for a parent context.

    A busy context is mid-turn: delivering a wake now would interleave with
    the live loop, so the wake is deferred to a later idle tick instead of
    being stamped as reported. Any probe that raises is treated as busy
    (fail-closed) so a broken probe can never lose the wake.
    Plain stubs without ``is_running``/``task`` are considered idle.
    """
    is_running = getattr(target, "is_running", None)
    if callable(is_running):
        try:
            if is_running():
                return True
        except Exception:  # noqa: BLE001 - fail-closed: probe error = busy
            return True

    task = getattr(target, "task", None)
    is_alive = getattr(task, "is_alive", None)
    if callable(is_alive):
        try:
            if is_alive():
                return True
        except Exception:  # noqa: BLE001 - fail-closed: probe error = busy
            return True

    return False


def _wake(context: Any, job: ParallelJob) -> None:
    """Send the wake message to the context (UserMessage like the API)."""
    from agent import UserMessage

    context.communicate(UserMessage(message=build_wake_message(job)))


def _fingerprint(job: ParallelJob) -> dict[str, Any]:
    """Incident fingerprint: state plus the completion timestamp.

    ``completed_at`` distinguishes two distinct terminal incidents of the same
    ``job_id`` (a job object cannot, but rehydration may rebuild one).
    """
    completed_at = getattr(job, "completed_at", None)
    if isinstance(completed_at, bool) or not isinstance(completed_at, (int, float)):
        completed_at = None
    elif not math.isfinite(float(completed_at)):
        completed_at = None
    return {"state": job.state, "completed_at": completed_at}


def _load_consumed(context: Any) -> dict[str, Any]:
    """Read the persisted consumed-fingerprint map (never raises).

    Garbage (non-dict data, non-dict entries) is dropped instead of trusted.
    """
    try:
        raw = context.get_data(CONSUMED_KEY)
    except Exception:  # noqa: BLE001 - a broken read must not break a tick
        return {}
    if not isinstance(raw, dict):
        return {}
    store: dict[str, Any] = {}
    for job_id, entry in raw.items():
        if isinstance(job_id, str) and isinstance(entry, dict):
            store[job_id] = entry
    return store


def _is_consumed(store: Mapping[str, Any], job: ParallelJob) -> bool:
    """True when this exact terminal incident was already woken."""
    entry = store.get(job.id)
    return isinstance(entry, dict) and entry == _fingerprint(job)


def _save_consumed(context: Any, store: Mapping[str, Any]) -> None:
    """Persist the consumed map (best-effort; the live loop must survive)."""
    try:
        context.set_data(CONSUMED_KEY, dict(store))
    except Exception as exc:  # noqa: BLE001 - persistence is best-effort
        _log(f"consumed-fingerprint store update failed: {exc}")


async def tick(
    contexts: Iterable[Any] | None = None,
    context_get: Callable[[str], Any] | None = None,
    *,
    config_get: Callable[[Any], Mapping[str, Any] | None] | None = None,
    now_fn: Callable[[], float] | None = None,
    workflow_wall_limit_fn: Callable[[str], float | None] | None = None,
) -> TickReport:
    """One watchdog tick (seams injectable for tests).

    Flow per context: ``context.data['_parallel_jobs']`` (missing/empty/
    non-dict = quietly skip) -> per job: restore a state overwritten by a
    ``CancelledError`` handler -> wall-clock fuse for non-terminal jobs
    (``max_wall_seconds``, extended by an active workflow run) -> a job in a
    terminal state (``WAKE_STATES``) without the marker ->
    (INV-Q1-1, fail-closed) resolve the parent through ``context_get``; an
    invalid/missing/unresolvable parent drops the wake with
    ``DROP_MARKER_ATTR`` instead of falling back to the scanned (own)
    context -> (INV-Q1-2) a busy parent defers the wake to a later tick ->
    ``communicate`` on the parent. The marker is set only after a successful
    deliver; the ``MAX_WAKES_PER_TICK`` budget guards against wake storms
    (TH-C-04) - the rest goes to the next tick.
    """
    if contexts is None:
        contexts = _default_contexts()
    if context_get is None:
        context_get = _default_context_get
    if config_get is None:
        config_get = _default_config_get
    if now_fn is None:
        now_fn = _default_now
    if workflow_wall_limit_fn is None:
        workflow_wall_limit_fn = _lookup_workflow_wall_limit

    # A broken clock seam must never terminate jobs: raise, bool and
    # non-finite values set ``now = None`` and disable the fuse for this
    # tick only, while terminal wakes keep working in the same tick.
    now: float | None
    try:
        candidate = now_fn()
        if isinstance(candidate, bool):
            _log(f"invalid clock value {candidate!r} (bool); wall fuse skipped")
            now = None
        else:
            value = float(candidate)
            if not math.isfinite(value):
                _log(f"non-finite clock value {candidate!r}; wall fuse skipped")
                now = None
            else:
                now = value
    except Exception as exc:  # noqa: BLE001 - broken clock = skip the fuse
        _log(f"clock seam failed; wall fuse skipped ({exc})")
        now = None

    report = TickReport()
    budget = MAX_WAKES_PER_TICK

    for context in contexts:
        report.scanned_contexts += 1
        try:
            jobs = context.get_data(PARALLEL_JOBS_KEY)
        except Exception:
            continue
        if not isinstance(jobs, dict):
            continue

        # Issue #56: fingerprints persist across job-object rehydration. Prune
        # entries whose job vanished from this registry so the store stays
        # bounded (AC-2); a registry that shrank loses only gone job ids.
        consumed = _load_consumed(context)
        live_ids = {
            entry.id for entry in jobs.values() if isinstance(entry, ParallelJob)
        }
        consumed = {
            job_id: entry for job_id, entry in consumed.items() if job_id in live_ids
        }

        base_limit, idle_limit = _resolve_limits_for_context(config_get, context)

        for job in list(jobs.values()):
            if not isinstance(job, ParallelJob):
                continue

            # The background coroutine may overwrite our terminal state after
            # the kill (CancelledError); restore the truthful state first.
            if getattr(job, WALL_TIMEOUT_MARKER_ATTR, False):
                _restore_wall_timeout_state(job)
            elif getattr(job, IDLE_FUSE_MARKER_ATTR, False):
                _restore_idle_timeout_state(job)
            else:
                killed, _elapsed = _apply_wall_fuse(
                    job,
                    now,
                    base_limit,
                    workflow_wall_limit_fn,
                    context_get,
                )
                if killed:
                    report.timed_out += 1
                # v0.5.0: stalled-LLM detector. Runs AFTER the wall fuse (a
                # job past the hard limit is already terminal) and BEFORE the
                # terminal-state check so the wake fires in the same tick.
                elif _apply_idle_stream_timeout(
                    job,
                    now=now,
                    idle_limit=idle_limit,
                    context_get=context_get,
                ):
                    report.timed_out += 1

            if job.state not in WAKE_STATES:
                continue
            if getattr(job, WAKE_MARKER_ATTR, False) or getattr(
                job, DROP_MARKER_ATTR, False
            ):
                report.already_reported += 1
                continue
            # Issue #56: a rehydrated job object lost its transient marker, so
            # the persisted fingerprint is the only reliable idempotency guard.
            if _is_consumed(consumed, job):
                report.already_reported += 1
                continue

            # INV-Q1-1 (fail-closed): never route a wake to a fallback
            # context. An unresolvable parent means the wake is dropped.
            parent_id = getattr(job, "parent_context_id", None)
            if not isinstance(parent_id, str) or not parent_id.strip():
                setattr(job, DROP_MARKER_ATTR, True)
                report.dropped += 1
                PrintStyle.warning(
                    f"parallel-watchdog: dropping wake for {job.id}: "
                    f"invalid parent_context_id ({parent_id!r})"
                )
                continue
            parent_id = parent_id.strip()

            try:
                target = context_get(parent_id)
            except Exception as exc:  # noqa: BLE001 - drop, never fall back
                setattr(job, DROP_MARKER_ATTR, True)
                report.dropped += 1
                PrintStyle.warning(
                    f"parallel-watchdog: dropping wake for {job.id}: "
                    f"parent lookup failed ({exc})"
                )
                continue
            if target is None:
                setattr(job, DROP_MARKER_ATTR, True)
                report.dropped += 1
                PrintStyle.warning(
                    f"parallel-watchdog: dropping wake for {job.id}: "
                    f"parent context {parent_id!r} not found"
                )
                continue

            # INV-Q1-2: a busy parent defers the wake without consuming the
            # per-tick budget and without stamping any marker, so the wake
            # is retried cleanly on the next idle tick.
            if _context_busy(target):
                report.deferred += 1
                continue

            if budget <= 0:
                report.deferred += 1
                continue

            try:
                _wake(target, job)
            except Exception as exc:
                report.errors += 1
                PrintStyle.error(
                    f"parallel-watchdog: wake failed for {job.id}: {exc}"
                )
                continue

            setattr(job, MARKER_ATTR, True)
            consumed[job.id] = _fingerprint(job)
            _save_consumed(context, consumed)
            report.woken += 1
            budget -= 1

        # Persist the pruned map even on a wake-free tick so removed job ids
        # do not linger in the context data (AC-2).
        _save_consumed(context, consumed)

    return report


class Extension(extension.Extension):
    """job_loop entry point (never raises - live-loop contract)."""

    async def execute(self, **kwargs: Any) -> None:
        """One watchdog tick; every failure is logged, never raised."""
        del kwargs  # job_loop passes no arguments
        try:
            report = await tick()
            if report.woken or report.errors or report.timed_out:
                PrintStyle.debug(
                    f"parallel-watchdog: woken={report.woken} "
                    f"timed_out={report.timed_out} "
                    f"already={report.already_reported} "
                    f"deferred={report.deferred} errors={report.errors}"
                )
        except Exception as exc:  # noqa: BLE001 - the live loop must survive
            PrintStyle.error(f"parallel-watchdog tick error: {exc}")
