"""Contract tests for the plugin-owned watchdog prompt (v0.3.1).

The plugin must own its async-dispatch guidance in its own prompt file:
no override of the core parallel tool prompt may exist.

The last tests cover the production seams of the wall-clock fuse: the
default config seam must actually read the plugin configuration, and a
broken clock seam must never terminate a job.
"""
import importlib.util
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest
import yaml

from helpers.parallel_tools import PARALLEL_JOBS_KEY, ParallelJob

ROOT = Path(__file__).resolve().parent.parent
PROMPTS = ROOT / "prompts"
WATCHDOG = PROMPTS / "agent.system.watchdog.md"
OVERRIDE = PROMPTS / "agent.system.tool.parallel.md"

_WATCHDOG_PATH = ROOT / "extensions" / "python" / "job_loop" / "watchdog.py"
_SPEC = importlib.util.spec_from_file_location(
    "parallel_watchdog_prompt_ext", _WATCHDOG_PATH
)
assert _SPEC is not None and _SPEC.loader is not None
MODULE: Any = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(MODULE)


def test_watchdog_prompt_contains_async_dispatch_rules() -> None:
    content = WATCHDOG.read_text(encoding="utf-8")
    assert "wait: false" in content
    assert "call_subordinate" in content


def test_core_parallel_override_file_does_not_exist() -> None:
    assert not OVERRIDE.exists()


def test_watchdog_prompt_uses_current_plugin_name() -> None:
    content = WATCHDOG.read_text(encoding="utf-8")
    assert "`_parallel_watchdog`" not in content
    assert "a0_parallel_watchdog" in content


def test_watchdog_prompt_contains_long_running_commands_section() -> None:
    content = WATCHDOG.read_text(encoding="utf-8")
    assert "### Long-running terminal commands" in content
    section = content.split("### Long-running terminal commands", 1)[1]
    assert "wait: false" in section or "wait=false" in section
    assert "code_execution_tool" in section
    assert "[POLL-RESULT]" in section
    assert "heartbeat" in section


def test_plugin_yaml_version_bumped() -> None:
    meta = yaml.safe_load((ROOT / "plugin.yaml").read_text(encoding="utf-8"))
    assert meta["version"] == "0.5.0"

# ---------------------------------------------------------------------------
# production seams of the wall-clock fuse (v0.4.1 regression tests)
# ---------------------------------------------------------------------------


@dataclass
class _StubContext:
    """Fake AgentContext: job registry plus recorded communicate calls."""

    id: str
    data: dict[str, Any] = field(default_factory=dict)
    communicate_calls: list[Any] = field(default_factory=list)

    def get_data(self, key: str, recursive: bool = True) -> Any:
        return self.data.get(key, None)

    def set_data(self, key: str, value: Any, recursive: bool = True) -> None:
        self.data[key] = value

    def communicate(self, msg: Any, broadcast_level: int = 1) -> None:
        self.communicate_calls.append(msg)


@dataclass
class _WorkerStub:
    """Stub worker context: records ``kill_process`` calls only."""

    kill_calls: int = 0

    def kill_process(self) -> None:
        self.kill_calls += 1


def _wall_job(
    job_id: str,
    *,
    state: str = "running",
    started_at: float = 100.0,
    error: str | None = None,
    worker_context_id: str | None = "workerseam",
    parent_context_id: str = "parentseam",
) -> ParallelJob:
    """Deterministic job with explicit timestamps (in-memory only)."""
    return ParallelJob(
        id=job_id,
        parent_context_id=parent_context_id,
        index=0,
        tool_name="call_subordinate",
        tool_args={"message": "seam test"},
        kind="subordinate",
        state=state,
        created_at=started_at - 10.0,
        started_at=started_at,
        error=error,
        worker_context_id=worker_context_id,
    )


def _no_workflow_extension(job_id: str) -> float | None:
    """Hermetic workflow seam: no run extends any job."""
    return None


async def test_tc_pw_22_default_config_seam_reads_plugin_config(monkeypatch):
    """TC-PW-22: the production tick path (``config_get=None``) must resolve
    the plugin configuration through ``helpers.plugins.get_plugin_config``.

    Case A: ``max_wall_seconds: 0`` disables the fuse -> a job running for
    5000 s survives. Case B: ``max_wall_seconds: 120`` -> a job running for
    200 s is killed and stamped with the wall-timeout message. Both cases
    call ``tick`` WITHOUT ``config_get``, i.e. exactly like
    ``Extension.execute`` does in the live process.
    """
    from helpers import plugins

    calls: list[tuple[str, Any]] = []
    config: dict[str, Any] = {"max_wall_seconds": 0}

    def fake_get_plugin_config(name: str, agent: Any = None) -> dict[str, Any]:
        calls.append((name, agent))
        return dict(config)

    monkeypatch.setattr(plugins, "get_plugin_config", fake_get_plugin_config)

    # Case A: fuse disabled by the plugin config -> job survives.
    survivor = _wall_job("job-disabled", started_at=5000.0)
    parent_a = _StubContext(id="parentseam")
    parent_a.data[PARALLEL_JOBS_KEY] = {"j1": survivor}
    worker = _WorkerStub()

    report_a = await MODULE.tick(
        contexts=[parent_a],
        context_get={"workerseam": worker}.get,
        now_fn=lambda: 10000.0,
        workflow_wall_limit_fn=_no_workflow_extension,
    )

    assert survivor.state == "running"
    assert survivor.completed_at is None
    assert worker.kill_calls == 0
    assert report_a.timed_out == 0
    assert calls and calls[0][0] == MODULE.PLUGIN_NAME

    # Case B: 120 s limit -> a job at 200 s elapsed is killed.
    calls.clear()
    config["max_wall_seconds"] = 120
    victim = _wall_job("job-limited", started_at=9800.0)
    parent_b = _StubContext(id="parentseam")
    parent_b.data[PARALLEL_JOBS_KEY] = {"j2": victim}
    worker_b = _WorkerStub()

    report_b = await MODULE.tick(
        contexts=[parent_b],
        context_get={"workerseam": worker_b}.get,
        now_fn=lambda: 10000.0,
        workflow_wall_limit_fn=_no_workflow_extension,
    )

    assert victim.state == "timeout"
    assert "(120s; elapsed=200.0s)" in str(victim.error)
    assert worker_b.kill_calls == 1
    assert report_b.timed_out == 1
    assert len(calls) == 1


@pytest.mark.parametrize(
    "broken_clock",
    [
        pytest.param(lambda: (_ for _ in ()).throw(RuntimeError("clock boom")), id="raises"),
        pytest.param(lambda: float("inf"), id="inf"),
        pytest.param(lambda: float("nan"), id="nan"),
        pytest.param(lambda: True, id="bool"),
    ],
)
async def test_tc_pw_23_broken_clock_never_kills_jobs(broken_clock):
    """TC-PW-23: a broken clock seam (raising, inf, nan, bool) must never
    terminate a job, while terminal wakes in the same tick keep working."""
    parent = _StubContext(id="parentseam")
    live = _wall_job("job-live", started_at=100.0)
    dead = _wall_job("job-dead", state="error", error="boom", started_at=100.0)
    parent.data[PARALLEL_JOBS_KEY] = {"live": live, "dead": dead}
    worker = _WorkerStub()

    report = await MODULE.tick(
        contexts=[parent],
        context_get={"parentseam": parent, "workerseam": worker}.get,
        config_get=lambda _ctx: {"max_wall_seconds": 1},
        now_fn=broken_clock,
        workflow_wall_limit_fn=_no_workflow_extension,
    )

    assert live.state == "running"
    assert live.completed_at is None
    assert worker.kill_calls == 0
    assert report.timed_out == 0
    assert report.woken == 1
    assert len(parent.communicate_calls) == 1


# ---------------------------------------------------------------------------
# idle-stream fuse (v0.5.0, Gitea #60 Pillar 3 & #58)
# ---------------------------------------------------------------------------


@dataclass
class _LoopDataStub:
    """Minimal ``LoopData`` stub: only ``current_tool`` is probed."""

    current_tool: Any = None


@dataclass
class _AgentStub:
    """Stub ``Agent``: agent-scoped data store plus ``loop_data``."""

    context: Any = None
    loop_data: Any = None
    data: dict[str, Any] = field(default_factory=dict)

    def get_data(self, key: str, recursive: bool = True) -> Any:
        return self.data.get(key)

    def set_data(self, key: str, value: Any) -> None:
        self.data[key] = value


@dataclass
class _WorkerContextStub:
    """Stub worker context: kill counter, data store, live agent probes."""

    id: str = "workerseam"
    data: dict[str, Any] = field(default_factory=dict)
    kill_calls: int = 0
    streaming_agent: Any = None
    agent0: Any = None
    last_message: Any = None

    def get_data(self, key: str, recursive: bool = True) -> Any:
        return self.data.get(key)

    def set_data(self, key: str, value: Any) -> None:
        self.data[key] = value

    def kill_process(self) -> None:
        self.kill_calls += 1


def _load_extension(rel_path: str, name: str) -> Any:
    """Load a plugin extension module the way the framework loader does."""
    spec = importlib.util.spec_from_file_location(name, ROOT / rel_path)
    assert spec is not None and spec.loader is not None
    module: Any = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _idle_config(**overrides: Any):
    """Config seam: wall fuse off, idle fuse explicit (hermetic per test)."""
    config: dict[str, Any] = {"max_wall_seconds": 0, "idle_stream_timeout": 180.0}
    config.update(overrides)

    def config_get(_context: Any) -> dict[str, Any]:
        return dict(config)

    return config_get


def test_tc_wd_idle_01_default_config_declares_idle_timeout() -> None:
    """AC-1: ``default_config.yaml`` ships the 180 s idle default."""
    raw = yaml.safe_load((ROOT / "default_config.yaml").read_text(encoding="utf-8"))
    assert raw["idle_stream_timeout"] == 180.0
    assert raw["max_wall_seconds"] == 3600
    assert MODULE.DEFAULT_IDLE_STREAM_SECONDS == 180.0
    assert MODULE.STREAM_HEARTBEAT_KEY == "_watchdog_last_stream_at"
    assert MODULE.IDLE_FUSE_MARKER_ATTR == "_watchdog_idle_fuse_fired"


@pytest.mark.parametrize(
    ("config", "expected"),
    [
        pytest.param(None, 180.0, id="none-config"),
        pytest.param({}, 180.0, id="missing-key"),
        pytest.param({"idle_stream_timeout": None}, None, id="explicit-none"),
        pytest.param({"idle_stream_timeout": 0}, None, id="zero-disables"),
        pytest.param({"idle_stream_timeout": -5}, None, id="negative-disables"),
        pytest.param({"idle_stream_timeout": 120}, 120.0, id="int-value"),
        pytest.param({"idle_stream_timeout": 90.5}, 90.5, id="float-value"),
        pytest.param({"idle_stream_timeout": "90"}, 90.0, id="numeric-string"),
        pytest.param({"idle_stream_timeout": "abc"}, 180.0, id="garbage"),
        pytest.param({"idle_stream_timeout": True}, 180.0, id="bool"),
        pytest.param({"idle_stream_timeout": float("inf")}, 180.0, id="inf"),
        pytest.param({"idle_stream_timeout": float("nan")}, 180.0, id="nan"),
    ],
)
def test_tc_wd_idle_02_resolve_idle_stream_timeout(config, expected) -> None:
    """AC-1: the resolver mirrors ``resolve_max_wall_seconds``."""
    assert MODULE.resolve_idle_stream_timeout(config) == expected


def test_tc_wd_idle_02b_idle_limit_resolver_reads_config_once() -> None:
    """AC-1: ``_resolve_idle_limit_for_context`` mirrors the wall resolver.

    One config read per call, ``None`` when the fuse is disabled and ``None``
    (fail-open) when the config seam itself is broken - an unreliable probe
    must never terminate a job.
    """
    reads: list[Any] = []

    def cfg(context: Any) -> dict[str, Any]:
        reads.append(context)
        return {"idle_stream_timeout": 90}

    sentinel = object()
    assert MODULE._resolve_idle_limit_for_context(cfg, sentinel) == 90.0
    assert reads == [sentinel]

    reads.clear()
    assert (
        MODULE._resolve_idle_limit_for_context(
            lambda _ctx: {"max_wall_seconds": 10, "idle_stream_timeout": None}, sentinel
        )
        is None
    )

    def broken(_context: Any) -> dict[str, Any]:
        raise RuntimeError("config boom")

    assert MODULE._resolve_idle_limit_for_context(broken, sentinel) is None
    assert MODULE._resolve_idle_limit_for_context(None, sentinel) == 180.0


def _idle_job(job_id: str = "idle-job", *, started_at: float = 100.0) -> ParallelJob:
    """Running job whose wall fuse is effectively off (idle fuse is tested)."""
    return _wall_job(job_id, started_at=started_at)


def _idle_worker(**kwargs: Any) -> _WorkerContextStub:
    """Worker context stub with a live agent (fresh LoopData, empty data)."""
    agent = _AgentStub(loop_data=_LoopDataStub())
    worker = _WorkerContextStub(agent0=agent, **kwargs)
    agent.context = worker
    return worker


async def test_tc_wd_idle_03_stalled_job_is_killed_and_wakes_parent() -> None:
    """AC-3: a stalled job past ``idle_stream_timeout`` becomes ``timeout``.

    No stream heartbeat, no live tool, no PTY shell, wall fuse disabled:
    the idle fuse must terminate the worker, stamp a descriptive error and
    wake the parent exactly once with the ``reset:false`` resume hint.
    """
    job = _idle_job()
    parent = _StubContext(id="parentseam")
    parent.data[PARALLEL_JOBS_KEY] = {"idle": job}
    worker = _idle_worker()

    report = await MODULE.tick(
        contexts=[parent],
        context_get={"parentseam": parent, "workerseam": worker}.get,
        config_get=_idle_config(),
        now_fn=lambda: 1000.0,
        workflow_wall_limit_fn=_no_workflow_extension,
    )

    assert job.state == "timeout"
    assert job.completed_at == 1000.0
    assert "Watchdog idle-stream timeout" in str(job.error)
    assert "reset=false" in str(job.error)
    assert "900.0s" in str(job.error)
    assert "180.0s" in str(job.error)
    assert getattr(job, MODULE.IDLE_FUSE_MARKER_ATTR) is True
    assert worker.kill_calls == 1
    assert report.timed_out == 1
    assert report.woken == 1
    assert len(parent.communicate_calls) == 1
    wake_text = str(getattr(parent.communicate_calls[0], "message", ""))
    assert "reset:false" in wake_text
    assert "context_id=workerseam" in wake_text


@pytest.mark.parametrize(
    "stream_age",
    [pytest.param(0.0, id="just-now"), pytest.param(179.0, id="within-limit")],
)
async def test_tc_wd_idle_04_fresh_stream_heartbeat_protects_job(stream_age) -> None:
    """INV-WD-2: a fresh chunk heartbeat keeps a long stream alive."""
    job = _idle_job()
    parent = _StubContext(id="parentseam")
    parent.data[PARALLEL_JOBS_KEY] = {"idle": job}
    worker = _idle_worker()
    worker.data[MODULE.STREAM_HEARTBEAT_KEY] = 1000.0 - stream_age

    report = await MODULE.tick(
        contexts=[parent],
        context_get={"parentseam": parent, "workerseam": worker}.get,
        config_get=_idle_config(),
        now_fn=lambda: 1000.0,
        workflow_wall_limit_fn=_no_workflow_extension,
    )

    assert job.state == "running"
    assert job.completed_at is None
    assert worker.kill_calls == 0
    assert report.timed_out == 0
    assert report.woken == 0


async def test_tc_wd_idle_05_active_tool_never_killed() -> None:
    """INV-WD-1: ``loop_data.current_tool`` blocks the idle fuse (pytest run)."""
    job = _idle_job()
    parent = _StubContext(id="parentseam")
    parent.data[PARALLEL_JOBS_KEY] = {"idle": job}
    worker = _idle_worker()
    assert worker.agent0 is not None
    worker.agent0.loop_data.current_tool = object()

    report = await MODULE.tick(
        contexts=[parent],
        context_get={"parentseam": parent, "workerseam": worker}.get,
        config_get=_idle_config(),
        now_fn=lambda: 10000.0,
        workflow_wall_limit_fn=_no_workflow_extension,
    )

    assert job.state == "running"
    assert worker.kill_calls == 0
    assert report.timed_out == 0


@dataclass
class _ShellStub:
    """Stub ``ShellWrap``: only the ``running`` flag is probed."""

    running: bool = True


@dataclass
class _CetStateStub:
    """Stub ``code_execution_tool.State`` with one PTY shell."""

    shells: dict[int, Any] = field(default_factory=dict)


async def test_tc_wd_idle_06_active_pty_never_killed() -> None:
    """INV-WD-1: a running ``_cet_state`` shell blocks the idle fuse."""
    job = _idle_job()
    parent = _StubContext(id="parentseam")
    parent.data[PARALLEL_JOBS_KEY] = {"idle": job}
    worker = _idle_worker()
    assert worker.agent0 is not None
    worker.agent0.set_data("_cet_state", _CetStateStub(shells={0: _ShellStub(True)}))

    report = await MODULE.tick(
        contexts=[parent],
        context_get={"parentseam": parent, "workerseam": worker}.get,
        config_get=_idle_config(),
        now_fn=lambda: 10000.0,
        workflow_wall_limit_fn=_no_workflow_extension,
    )

    assert job.state == "running"
    assert worker.kill_calls == 0
    assert report.timed_out == 0


async def test_tc_wd_idle_07_idle_shell_does_not_protect_job() -> None:
    """A finished PTY shell (``running=False``) is not an active-tool signal."""
    job = _idle_job()
    parent = _StubContext(id="parentseam")
    parent.data[PARALLEL_JOBS_KEY] = {"idle": job}
    worker = _idle_worker()
    assert worker.agent0 is not None
    worker.agent0.set_data("_cet_state", _CetStateStub(shells={0: _ShellStub(False)}))

    report = await MODULE.tick(
        contexts=[parent],
        context_get={"parentseam": parent, "workerseam": worker}.get,
        config_get=_idle_config(),
        now_fn=lambda: 10000.0,
        workflow_wall_limit_fn=_no_workflow_extension,
    )

    assert job.state == "timeout"
    assert worker.kill_calls == 1
    assert report.timed_out == 1


@dataclass
class _HeartbeatContextStub:
    """Context stub for the chunk heartbeat hooks (stamp recorder)."""

    stamps: list[tuple[str, Any]] = field(default_factory=list)
    fail: bool = False

    def set_data(self, key: str, value: Any) -> None:
        if self.fail:
            raise RuntimeError("context boom")
        self.stamps.append((key, value))

    def get_data(self, key: str, recursive: bool = True) -> Any:
        for stamped_key, stamped_value in reversed(self.stamps):
            if stamped_key == key:
                return stamped_value
        return None


@dataclass
class _HeartbeatAgentStub:
    """Agent stub exposing only what the heartbeat hooks touch."""

    context: Any = None


_HEARTBEAT_HOOKS: tuple[tuple[str, str], ...] = (
    (
        "extensions/python/reasoning_stream_chunk/_10_watchdog_heartbeat.py",
        "reasoning_stream_chunk",
    ),
    (
        "extensions/python/response_stream_chunk/_10_watchdog_heartbeat.py",
        "response_stream_chunk",
    ),
)


async def _run_heartbeat(rel_path, name, stream_data, *, context=None, agent=None):
    """Execute one heartbeat hook exactly like ``call_extensions_async``."""
    module = _load_extension(rel_path, f"watchdog_heartbeat_{name}")
    hook = module.Extension(agent=agent)
    await hook.execute(stream_data=stream_data)


async def test_tc_wd_idle_08_heartbeat_stamps_non_empty_chunk():
    """AC-2: a non-empty chunk stamps ``_watchdog_last_stream_at`` (fresh)."""
    for rel_path, name in _HEARTBEAT_HOOKS:
        context = _HeartbeatContextStub()
        agent = _HeartbeatAgentStub(context=context)
        before = time.time()
        await _run_heartbeat(
            rel_path, name, {"chunk": "hello", "full": "hello"}, agent=agent
        )
        after = time.time()
        assert len(context.stamps) == 1
        key, value = context.stamps[0]
        assert key == MODULE.STREAM_HEARTBEAT_KEY == "_watchdog_last_stream_at"
        assert isinstance(value, float)
        assert before <= value <= after


async def test_tc_wd_idle_09_heartbeat_ignores_empty_chunk():
    """AC-2: an empty/missing chunk must not refresh the heartbeat."""
    for rel_path, name in _HEARTBEAT_HOOKS:
        for stream_data in ({"chunk": "", "full": "text"}, {}, None):
            context = _HeartbeatContextStub()
            agent = _HeartbeatAgentStub(context=context)
            await _run_heartbeat(rel_path, name, stream_data, agent=agent)
            assert context.stamps == []


async def test_tc_wd_idle_10_heartbeat_never_raises():
    """HARD CONTRACT: a broken context/agent must never break the stream."""
    for rel_path, name in _HEARTBEAT_HOOKS:
        # No agent at all (the ``Extension.agent`` contract allows None).
        await _run_heartbeat(rel_path, name, {"chunk": "x", "full": "x"}, agent=None)
        # A context whose set_data raises must be swallowed by the hook.
        broken = _HeartbeatContextStub(fail=True)
        await _run_heartbeat(
            rel_path,
            name,
            {"chunk": "x", "full": "x"},
            agent=_HeartbeatAgentStub(context=broken),
        )
        assert broken.stamps == []

# ---------------------------------------------------------------------------
# ws-07: ``completed_at`` must survive the CancelledError race (idle fuse)
#
# Mirrors the wall-fuse regression: the idle fuse stamps ``completed_at = T1``,
# the wake path persists ``{state, completed_at: T1}``, and the CancelledError
# handler of ``_run_parallel_job`` rewrites both state/error AND
# ``completed_at = T2``. Without restoring ``T1`` the rehydrated fingerprint
# never matches the consumed one and the parent is woken twice (#56).
# ---------------------------------------------------------------------------


@dataclass
class _BusyContextStub(_StubContext):
    """Parent stub with an explicit ``is_running`` busy probe (INV-Q1-2)."""

    running: bool = False

    def is_running(self) -> bool:
        return self.running


def _idle_rehydrate(job: ParallelJob) -> ParallelJob:
    """Rebuild an idle-fuse job like a context-data reload would.

    Transient ``_watchdog_*`` / ``wake_reported`` attributes vanish; only the
    durable ``state``, ``error`` and ``completed_at`` survive.
    """
    clone = _wall_job(
        job.id,
        state=job.state,
        started_at=100.0,
        error=job.error,
        worker_context_id=job.worker_context_id,
        parent_context_id=job.parent_context_id,
    )
    clone.completed_at = job.completed_at
    assert getattr(clone, "wake_reported", False) is False
    assert getattr(clone, MODULE.IDLE_FUSE_MARKER_ATTR, False) is False
    return clone


async def test_tc_wd_idle_13_busy_parent_restores_idle_timeout_completed_at() -> None:
    """TC-WD-IDLE-13a (ws-07, busy parent): the idle fuse stamps
    ``completed_at = T1``; the CancelledError handler overwrites state, error
    AND ``completed_at = T2``; the deferred tick restores ``T1``, wakes once
    and persists ``T1`` in the consumed store."""
    job = _idle_job("idle-ws07-busy")
    parent = _BusyContextStub(id="parentseam", running=True)
    parent.data[PARALLEL_JOBS_KEY] = {"idle": job}
    worker = _idle_worker()
    get = {"parentseam": parent, "workerseam": worker}.get

    report1 = await MODULE.tick(
        contexts=[parent],
        context_get=get,
        config_get=_idle_config(),
        now_fn=lambda: 1000.0,
        workflow_wall_limit_fn=_no_workflow_extension,
    )

    assert report1.timed_out == 1
    assert report1.deferred == 1
    assert report1.woken == 0
    assert job.state == "timeout"
    assert job.completed_at == 1000.0

    # CancelledError handler inside the background coroutine overwrites it.
    job.state = "cancelled"
    job.error = "Parallel job was cancelled."
    job.completed_at = 1100.0

    parent.running = False
    report2 = await MODULE.tick(
        contexts=[parent],
        context_get=get,
        config_get=_idle_config(),
        now_fn=lambda: 1010.0,
        workflow_wall_limit_fn=_no_workflow_extension,
    )

    assert job.state == "timeout"
    assert "Watchdog idle-stream timeout" in str(job.error)
    assert job.completed_at == 1000.0
    assert report2.woken == 1
    assert len(parent.communicate_calls) == 1
    stored = parent.data[MODULE.CONSUMED_KEY][job.id]
    assert stored == {"state": "timeout", "completed_at": 1000.0}
    assert getattr(job, "_watchdog_idle_fuse_completed_at") == 1000.0
    assert MODULE.IDLE_FUSE_COMPLETED_AT_ATTR == "_watchdog_idle_fuse_completed_at"


async def test_tc_wd_idle_14_rehydrated_idle_timeout_is_not_rewoken() -> None:
    """TC-WD-IDLE-13b (ws-07, idle parent + rehydration): the wake fires in
    tick 1 with ``T1``; the race overwrites ``completed_at = T2``; tick 2
    restores ``T1``; a rehydrated job without transient markers produces no
    duplicate wake in tick 3."""
    job = _idle_job("idle-ws07-idle")
    parent = _StubContext(id="parentseam")
    parent.data[PARALLEL_JOBS_KEY] = {"idle": job}
    worker = _idle_worker()
    get = {"parentseam": parent, "workerseam": worker}.get

    report1 = await MODULE.tick(
        contexts=[parent],
        context_get=get,
        config_get=_idle_config(),
        now_fn=lambda: 1000.0,
        workflow_wall_limit_fn=_no_workflow_extension,
    )

    assert report1.woken == 1
    assert len(parent.communicate_calls) == 1
    assert parent.data[MODULE.CONSUMED_KEY][job.id]["completed_at"] == 1000.0

    # The CancelledError handler overwrites state/error/completed_at = T2.
    job.state = "cancelled"
    job.error = "Parallel job was cancelled."
    job.completed_at = 1100.0

    report2 = await MODULE.tick(
        contexts=[parent],
        context_get=get,
        config_get=_idle_config(),
        now_fn=lambda: 1010.0,
        workflow_wall_limit_fn=_no_workflow_extension,
    )

    assert job.state == "timeout"
    assert job.completed_at == 1000.0
    assert report2.woken == 0
    assert report2.already_reported == 1
    assert len(parent.communicate_calls) == 1

    # Context-data reload: brand-new object, no transient markers at all.
    rebuilt = _idle_rehydrate(job)
    assert rebuilt.completed_at == 1000.0
    parent.data[PARALLEL_JOBS_KEY] = {"idle": rebuilt}

    report3 = await MODULE.tick(
        contexts=[parent],
        context_get=get,
        config_get=_idle_config(),
        now_fn=lambda: 1010.0,
        workflow_wall_limit_fn=_no_workflow_extension,
    )

    assert report3.woken == 0
    assert report3.already_reported == 1
    assert len(parent.communicate_calls) == 1
