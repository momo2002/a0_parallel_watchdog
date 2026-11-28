"""Contract tests for the plugin-owned watchdog prompt (v0.3.1).

The plugin must own its async-dispatch guidance in its own prompt file:
no override of the core parallel tool prompt may exist.

The last tests cover the production seams of the wall-clock fuse: the
default config seam must actually read the plugin configuration, and a
broken clock seam must never terminate a job.
"""
import importlib.util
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
    assert meta["version"] == "0.4.1"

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
