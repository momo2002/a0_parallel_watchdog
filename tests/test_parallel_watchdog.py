"""Unit tests for _parallel_watchdog (D19-A).

Oracle straight from brief D19-A plus the in-vivo review errata
(2026-10-11):
- the tick scans ``context.data['_parallel_jobs']`` of every context;
- a job in a terminal state without the ``wake_reported`` flag gets
  ``communicate`` exactly once:
  - ``error``/``timeout``/``cancelled``: job_id, error text, resume
    instruction ``call_subordinate context_id=... reset:false`` after
    inspecting ``git log``/``find`` in the worker tree;
  - ``success`` (errata): collect instruction ``parallel await/collect
    job_ids=[<id>]`` (report in result), WITHOUT any resume instruction;
- the ``wake_reported`` marker means one wake per incident (idempotency);
- missing ``_parallel_jobs`` / empty dict / garbage data = quiet noop;
- no exceptions when the parent context does not exist and NO fallback
  routing: the wake is dropped fail-closed (INV-Q1-1, ``wake_dropped``);
- a busy parent (``is_running()``/``task.is_alive()``) defers the wake to a
  later idle tick without consuming the per-tick wake budget (INV-Q1-2);
- ``Extension.execute`` never raises (live job_loop contract).

Determinism: in-memory stubs, no network, no sleep, and no touching of
the ``AgentContext._contexts`` registry (TH-D-08). The ``watchdog``
module is loaded via importlib from file — exactly the way
``helpers.modules.import_module`` does it in the live process (no
sys.modules registration, no collision with the PyPI ``watchdog``).
"""

import ast
import importlib.util
import inspect
import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from agent import UserMessage
from helpers.extension import Extension as A0Extension
from helpers.parallel_tools import PARALLEL_JOBS_KEY, JobState, ParallelJob

_REPO_ROOT = Path(__file__).resolve().parents[1]
_WATCHDOG_PATH = _REPO_ROOT / "extensions" / "python" / "job_loop" / "watchdog.py"

# UI view/script suffixes forbidden inside a plugin ``webui`` directory.
# A locally generated ``webui/thumbnail.jpg`` (Plugin Hub) is an image, not
# a view, so it is tolerated; any real UI file must fail the gate.
UI_FILE_SUFFIXES = {".html", ".js", ".mjs", ".css"}

_SPEC = importlib.util.spec_from_file_location(
    "parallel_watchdog_ext", _WATCHDOG_PATH
)
assert _SPEC is not None and _SPEC.loader is not None
WATCHDOG: Any = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(WATCHDOG)


@dataclass
class StubContext:
    """Fake AgentContext: data plus recorded communicate calls."""

    id: str
    data: dict[str, Any] = field(default_factory=dict)
    communicate_calls: list[Any] = field(default_factory=list)
    communicate_errors: list[Exception] = field(default_factory=list)

    def get_data(self, key: str, recursive: bool = True) -> Any:
        return self.data.get(key, None)

    def set_data(self, key: str, value: Any, recursive: bool = True) -> None:
        self.data[key] = value

    def communicate(self, msg: Any, broadcast_level: int = 1) -> None:
        if self.communicate_errors:
            raise self.communicate_errors.pop(0)
        self.communicate_calls.append(msg)
        return None


def make_job(
    job_id: str = "callsubordin-abcd0001",
    state: JobState = "error",
    error: str | None = "RuntimeError: simulated API failure",
    worker_context_id: str | None = "workerctx1",
    parent_context_id: str = "parent1",
) -> ParallelJob:
    """Deterministic ParallelJob (synthetic data, TH-D-08)."""
    return ParallelJob(
        id=job_id,
        parent_context_id=parent_context_id,
        index=0,
        tool_name="call_subordinate",
        tool_args={"message": "test"},
        kind="subordinate",
        state=state,
        error=error,
        worker_context_id=worker_context_id,
    )


def context_with(
    jobs: dict[str, Any] | None, context_id: str = "parent1"
) -> StubContext:
    ctx = StubContext(id=context_id)
    if jobs is not None:
        ctx.data[PARALLEL_JOBS_KEY] = jobs
    return ctx


def registry_of(*contexts: StubContext) -> dict[str, StubContext]:
    return {ctx.id: ctx for ctx in contexts}


async def test_tc_d19a_01_error_job_wakes_parent_once_with_resume_instructions():
    """TC-01: error job without marker -> one communicate, brief content."""
    job = make_job()
    parent = context_with({"j1": job})

    report = await WATCHDOG.tick(
        contexts=[parent], context_get=registry_of(parent).get
    )

    assert len(parent.communicate_calls) == 1
    msg = parent.communicate_calls[0]
    assert isinstance(msg, UserMessage)
    text = msg.message
    assert job.id in text
    assert "finished with error" in text
    assert "RuntimeError: simulated API failure" in text
    assert "call_subordinate" in text
    assert "context_id=workerctx1" in text
    assert "reset:false" in text
    assert "git log" in text
    assert "find" in text
    assert getattr(job, "wake_reported", False) is True
    assert report.woken == 1
    assert report.already_reported == 0
    assert report.errors == 0


async def test_tc_d19a_02_marker_prevents_second_wake():
    """TC-02: idempotency — exactly one wake per incident."""
    job = make_job()
    parent = context_with({"j1": job})
    get = registry_of(parent).get

    await WATCHDOG.tick(contexts=[parent], context_get=get)
    report2 = await WATCHDOG.tick(contexts=[parent], context_get=get)

    assert len(parent.communicate_calls) == 1
    assert report2.woken == 0
    assert report2.already_reported == 1
    assert report2.errors == 0


async def test_tc_d19a_03_missing_parallel_jobs_key_is_noop():
    """TC-03: missing _parallel_jobs key = noop, zero communicate calls."""
    parent = StubContext(id="parent1")  # no data at all

    report = await WATCHDOG.tick(
        contexts=[parent], context_get=registry_of(parent).get
    )

    assert parent.communicate_calls == []
    assert report.scanned_contexts == 1
    assert report.woken == 0


async def test_tc_d19a_04_empty_jobs_dict_is_noop():
    """TC-04: empty jobs dict = noop."""
    parent = context_with({})

    report = await WATCHDOG.tick(
        contexts=[parent], context_get=registry_of(parent).get
    )

    assert parent.communicate_calls == []
    assert report.woken == 0
    assert report.errors == 0


async def test_tc_d19a_05_non_dict_jobs_value_is_noop():
    """TC-05: garbage value under _parallel_jobs = noop, no exception."""
    parent = context_with("garbage-not-a-dict")  # type: ignore[arg-type]

    report = await WATCHDOG.tick(
        contexts=[parent], context_get=registry_of(parent).get
    )

    assert parent.communicate_calls == []
    assert report.woken == 0
    assert report.errors == 0


async def test_tc_d19a_06_timeout_state_wakes_parent():
    """TC-06: the timeout state wakes as well (hidden from [EXTRAS])."""
    job = make_job(state="timeout", error="await timeout", parent_context_id="p1")
    parent = context_with({"j1": job}, context_id="p1")

    report = await WATCHDOG.tick(
        contexts=[parent], context_get=registry_of(parent).get
    )

    assert len(parent.communicate_calls) == 1
    text = parent.communicate_calls[0].message
    assert "timeout" in text
    assert job.id in text
    assert report.woken == 1


async def test_tc_d19a_07_cancelled_state_wakes_parent():
    """TC-07: the cancelled state wakes as well (hidden from [EXTRAS])."""
    job = make_job(state="cancelled", error="killed", parent_context_id="p1")
    parent = context_with({"j1": job}, context_id="p1")

    report = await WATCHDOG.tick(
        contexts=[parent], context_get=registry_of(parent).get
    )

    assert len(parent.communicate_calls) == 1
    text = parent.communicate_calls[0].message
    assert "cancelled" in text
    assert report.woken == 1


async def test_tc_d19a_08_pending_running_do_not_wake():
    """TC-08 (errata): pending/running do not wake — job still running."""
    jobs = {
        "pend": make_job(job_id="job-pend", state="pending", error=None),
        "run": make_job(job_id="job-run", state="running", error=None),
    }
    parent = context_with(jobs)

    report = await WATCHDOG.tick(
        contexts=[parent], context_get=registry_of(parent).get
    )

    assert parent.communicate_calls == []
    assert report.woken == 0
    assert report.already_reported == 0


async def test_tc_d19a_09_missing_parent_context_drops_wake_fail_closed():
    """TC-09 (INV-Q1-1): missing parent context -> the wake is DROPPED, never
    routed to the scanned (own) context; the drop is stamped and sticky."""
    job = make_job(parent_context_id="ghost")
    parent = context_with({"j1": job})  # the registry lives in parent1

    def get(context_id: str) -> Any:
        """Parent lookup always misses (fail-closed path)."""
        return None

    report = await WATCHDOG.tick(contexts=[parent], context_get=get)

    assert len(parent.communicate_calls) == 0
    assert report.woken == 0
    assert report.dropped == 1
    assert report.errors == 0
    assert getattr(job, "wake_reported", False) is False
    assert getattr(job, "wake_dropped", False) is True

    # A second tick must skip the dropped job without ever waking.
    report2 = await WATCHDOG.tick(contexts=[parent], context_get=get)
    assert len(parent.communicate_calls) == 0
    assert report2.woken == 0
    assert report2.dropped == 0
    assert report2.already_reported == 1


async def test_tc_d19a_10_failed_communicate_retried_next_tick():
    """TC-10: communicate raises -> tick does not raise, no marker,
    retried next tick (marker only after a successful deliver)."""
    job = make_job()
    parent = context_with({"j1": job})
    get = registry_of(parent).get

    parent.communicate_errors.append(RuntimeError("communicate boom"))
    report1 = await WATCHDOG.tick(contexts=[parent], context_get=get)

    assert report1.errors == 1
    assert report1.woken == 0
    assert getattr(job, "wake_reported", False) is False

    report2 = await WATCHDOG.tick(contexts=[parent], context_get=get)

    assert report2.errors == 0
    assert report2.woken == 1
    assert len(parent.communicate_calls) == 1
    assert getattr(job, "wake_reported", False) is True


async def test_tc_d19a_11_multiple_contexts_all_woken():
    """TC-11: every context with a failed job gets its own wake."""
    job_a = make_job(job_id="job-a", parent_context_id="ctx-a")
    job_b = make_job(job_id="job-b", parent_context_id="ctx-b")
    parent_a = context_with({"a": job_a}, context_id="ctx-a")
    parent_b = context_with({"b": job_b}, context_id="ctx-b")

    report = await WATCHDOG.tick(
        contexts=[parent_a, parent_b],
        context_get=registry_of(parent_a, parent_b).get,
    )

    assert len(parent_a.communicate_calls) == 1
    assert len(parent_b.communicate_calls) == 1
    assert report.woken == 2


async def test_tc_d19a_12_wake_cap_defers_rest_to_next_tick():
    """TC-12: per-tick wake cap (TH-C-04) — the rest next tick."""
    jobs = {
        f"job-{i:02d}": make_job(job_id=f"job-{i:02d}") for i in range(10)
    }
    parent = context_with(jobs)
    get = registry_of(parent).get

    report1 = await WATCHDOG.tick(contexts=[parent], context_get=get)
    assert report1.woken == 8
    assert report1.deferred == 2
    assert len(parent.communicate_calls) == 8

    report2 = await WATCHDOG.tick(contexts=[parent], context_get=get)
    assert report2.woken == 2
    assert report2.deferred == 0
    assert len(parent.communicate_calls) == 10
    assert report2.already_reported == 8


async def test_tc_d19a_13_garbage_registry_entries_skipped():
    """TC-13: garbage registry entries are skipped without exception."""
    job = make_job()
    parent = context_with({"bad1": "garbage", "bad2": 123, "j1": job})

    report = await WATCHDOG.tick(
        contexts=[parent], context_get=registry_of(parent).get
    )

    assert report.errors == 0
    assert report.woken == 1
    assert len(parent.communicate_calls) == 1


async def test_tc_d19a_14_long_error_is_truncated():
    """TC-14: a long error is truncated (TH-D-07/TH-S-01, flood)."""
    job = make_job(error="X" * 5000)
    parent = context_with({"j1": job})

    await WATCHDOG.tick(contexts=[parent], context_get=registry_of(parent).get)

    text = parent.communicate_calls[0].message
    assert len(text) < 2500
    assert "X" * 100 in text
    assert "truncated" in text


async def test_tc_d19a_15_missing_error_gets_fallback_text():
    """TC-15: missing error details -> fallback text, no exception."""
    job = make_job(error=None)
    parent = context_with({"j1": job})

    await WATCHDOG.tick(contexts=[parent], context_get=registry_of(parent).get)

    text = parent.communicate_calls[0].message
    assert "no error details" in text
    assert job.id in text


async def test_tc_d19a_16_extension_class_contract():
    """TC-16: Extension subclasses helpers.extension.Extension and
    execute is a coroutine (brief D19-A requirement)."""
    assert issubclass(WATCHDOG.Extension, A0Extension)
    assert inspect.iscoroutinefunction(WATCHDOG.Extension.execute)


async def test_tc_d19a_17_execute_delegates_and_never_raises(monkeypatch):
    """TC-17: execute calls tick and swallows its exceptions (job_loop
    contract)."""
    calls: list[dict[str, Any]] = []

    async def fake_tick(**kwargs: Any) -> Any:
        calls.append(kwargs)
        return None

    monkeypatch.setattr(WATCHDOG, "tick", fake_tick)
    ext = WATCHDOG.Extension(agent=None)
    await ext.execute()
    assert calls == [{}]

    async def boom(**kwargs: Any) -> Any:
        raise RuntimeError("tick boom")

    monkeypatch.setattr(WATCHDOG, "tick", boom)
    await ext.execute()  # must not raise — the live loop has to survive


async def test_tc_d19a_18_missing_worker_context_fallback_in_message():
    """TC-18: missing worker_context_id -> explicit fallback in the
    resume instruction."""
    job = make_job(worker_context_id=None)
    parent = context_with({"j1": job})

    await WATCHDOG.tick(contexts=[parent], context_get=registry_of(parent).get)

    text = parent.communicate_calls[0].message
    assert "context_id=<none>" in text
    assert "reset:false" in text
    assert "call_subordinate" in text


async def test_tc_d19a_19_default_seams_noop_on_empty_registry():
    """TC-19: default seams (AgentContext.all/get) — empty registry =
    quiet noop (the test process has no live A0 contexts)."""
    report = await WATCHDOG.tick()

    assert report.woken == 0
    assert report.errors == 0


async def test_tc_d19a_20_success_job_wakes_parent_with_collect_instructions():
    """TC-20 (D19-A errata): success wakes with the collect instruction,
    WITHOUT any resume instruction; idempotency as for other states."""
    job = make_job(job_id="job-ok", state="success", error=None)
    parent = context_with({"ok": job})
    get = registry_of(parent).get

    report = await WATCHDOG.tick(contexts=[parent], context_get=get)

    assert len(parent.communicate_calls) == 1
    text = parent.communicate_calls[0].message
    assert "finished successfully" in text
    assert "Collect the result" in text
    assert "parallel await/collect" in text
    assert f"job_ids=[{job.id}]" in text
    assert "report in result" in text
    # NO resume instruction — the result is to be collected, not fixed
    assert "call_subordinate" not in text
    assert "reset:false" not in text
    assert "git log" not in text
    assert getattr(job, "wake_reported", False) is True
    assert report.woken == 1

    report2 = await WATCHDOG.tick(contexts=[parent], context_get=get)
    assert len(parent.communicate_calls) == 1
    assert report2.woken == 0
    assert report2.already_reported == 1


# ----------------------------------------------------------------------------
# Issue #56: persistent consumed fingerprints per context (dedup + prune)
# ----------------------------------------------------------------------------


def _rehydrate(job: ParallelJob) -> ParallelJob:
    """Rebuild a job object like a context-data reload would.

    The rebuilt instance is equivalent except that every transient attribute
    (``wake_reported``/``wake_dropped``) is gone - exactly the situation that
    produced the #56 wake loop.
    """
    clone = make_job(
        job_id=job.id,
        state=job.state,
        error=job.error,
        worker_context_id=job.worker_context_id,
        parent_context_id=job.parent_context_id,
    )
    clone.completed_at = job.completed_at
    return clone


async def test_tc_pw_22_consumed_fingerprint_persisted_after_first_wake():
    """TC-PW-22 (#56 AC-1): the first wake stores the incident fingerprint
    in ``context.data[CONSUMED_KEY]``."""
    job = make_job(job_id="job-56-a", state="success", error=None)
    job.completed_at = 1700.0
    parent = context_with({"j1": job})
    get = registry_of(parent).get

    report = await WATCHDOG.tick(contexts=[parent], context_get=get)

    assert report.woken == 1
    assert len(parent.communicate_calls) == 1
    consumed = parent.data[WATCHDOG.CONSUMED_KEY]
    assert consumed == {"job-56-a": {"state": "success", "completed_at": 1700.0}}


async def test_tc_pw_23_rehydrated_job_is_not_rewoken():
    """TC-PW-23 (#56 AC-1, the regression): a job object rehydrated without
    the transient marker must NOT be woken again - the persisted fingerprint
    suppresses the repeat wake."""
    job = make_job(job_id="job-56-b", state="error")
    job.completed_at = 1701.0
    parent = context_with({"j1": job})
    get = registry_of(parent).get

    report1 = await WATCHDOG.tick(contexts=[parent], context_get=get)
    assert report1.woken == 1
    assert len(parent.communicate_calls) == 1

    # Simulate a context-data reload: same registry, brand-new job object.
    rebuilt = _rehydrate(job)
    assert getattr(rebuilt, "wake_reported", False) is False
    parent.data[PARALLEL_JOBS_KEY] = {"j1": rebuilt}

    report2 = await WATCHDOG.tick(contexts=[parent], context_get=get)
    assert report2.woken == 0
    assert report2.already_reported == 1
    assert len(parent.communicate_calls) == 1

    # A third sweep stays quiet as well (no wake loop).
    rebuilt_again = _rehydrate(rebuilt)
    parent.data[PARALLEL_JOBS_KEY] = {"j1": rebuilt_again}
    report3 = await WATCHDOG.tick(contexts=[parent], context_get=get)
    assert report3.woken == 0
    assert len(parent.communicate_calls) == 1


async def test_tc_pw_24_new_terminal_incident_rewakes():
    """TC-PW-24 (#56): the fingerprint is state + ``completed_at``, so a
    genuinely new terminal incident of the same ``job_id`` wakes again."""
    job = make_job(job_id="job-56-c", state="error")
    job.completed_at = 1702.0
    parent = context_with({"j1": job})
    get = registry_of(parent).get

    report1 = await WATCHDOG.tick(contexts=[parent], context_get=get)
    assert report1.woken == 1

    newer = _rehydrate(job)
    newer.completed_at = 1703.0
    parent.data[PARALLEL_JOBS_KEY] = {"j1": newer}

    report2 = await WATCHDOG.tick(contexts=[parent], context_get=get)
    assert report2.woken == 1
    assert len(parent.communicate_calls) == 2


async def test_tc_pw_25_consumed_entries_pruned_when_job_disappears():
    """TC-PW-25 (#56 AC-2): fingerprints of jobs that vanished from the job
    registry are pruned from the context data."""
    job_a = make_job(job_id="job-56-d", state="success", error=None)
    job_a.completed_at = 1704.0
    job_b = make_job(job_id="job-56-e", state="error")
    job_b.completed_at = 1705.0
    parent = context_with({"a": job_a, "b": job_b})
    get = registry_of(parent).get

    report1 = await WATCHDOG.tick(contexts=[parent], context_get=get)
    assert report1.woken == 2
    assert set(parent.data[WATCHDOG.CONSUMED_KEY]) == {"job-56-d", "job-56-e"}

    # job-56-d disappears from the registry (collected/cleared by the parent).
    parent.data[PARALLEL_JOBS_KEY] = {"b": _rehydrate(job_b)}

    report2 = await WATCHDOG.tick(contexts=[parent], context_get=get)
    assert report2.woken == 0
    assert set(parent.data[WATCHDOG.CONSUMED_KEY]) == {"job-56-e"}


async def test_tc_pw_26_empty_registry_clears_consumed_store():
    """TC-PW-26 (#56 AC-2): an emptied job registry prunes every stale entry
    and does not resurrect a wake."""
    job = make_job(job_id="job-56-f", state="timeout")
    job.completed_at = 1706.0
    parent = context_with({"j1": job})
    get = registry_of(parent).get

    assert (await WATCHDOG.tick(contexts=[parent], context_get=get)).woken == 1

    parent.data[PARALLEL_JOBS_KEY] = {}
    report = await WATCHDOG.tick(contexts=[parent], context_get=get)

    assert report.woken == 0
    assert report.errors == 0
    assert parent.data[WATCHDOG.CONSUMED_KEY] == {}
    assert len(parent.communicate_calls) == 1


async def test_tc_pw_27_garbage_consumed_store_is_tolerated():
    """TC-PW-27 (#56): a corrupt consumed store degrades to "nothing
    consumed" (no exception, the wake still happens) and is rewritten clean."""
    job = make_job(job_id="job-56-g", state="error")
    job.completed_at = 1707.0
    parent = context_with({"j1": job})
    parent.data[WATCHDOG.CONSUMED_KEY] = {"junk": "not-a-dict", 5: {"x": 1}}
    get = registry_of(parent).get

    report = await WATCHDOG.tick(contexts=[parent], context_get=get)

    assert report.woken == 1
    assert report.errors == 0
    assert parent.data[WATCHDOG.CONSUMED_KEY] == {
        "job-56-g": {"state": "error", "completed_at": 1707.0}
    }


async def test_tc_pw_28_broken_consumed_store_cannot_break_the_tick():
    """TC-PW-28 (#56): failing ``get_data``/``set_data`` on the consumed key
    never raises out of the tick (live job_loop contract)."""

    class BrokenStoreContext(StubContext):
        """Stub whose consumed-key data access always fails."""

        def get_data(self, key: str, recursive: bool = True) -> Any:
            if key == WATCHDOG.CONSUMED_KEY:
                raise RuntimeError("get boom")
            return super().get_data(key, recursive)

        def set_data(
            self, key: str, value: Any, recursive: bool = True
        ) -> None:
            if key == WATCHDOG.CONSUMED_KEY:
                raise RuntimeError("set boom")
            return super().set_data(key, value, recursive)

    job = make_job(job_id="job-56-h", state="error")
    ctx = BrokenStoreContext(id="parent1")
    ctx.data[PARALLEL_JOBS_KEY] = {"j1": job}

    report = await WATCHDOG.tick(
        contexts=[ctx], context_get=registry_of(ctx).get
    )

    assert report.woken == 1
    assert report.errors == 0
    assert len(ctx.communicate_calls) == 1

# ----------------------------------------------------------------------------
# system_prompt extension (_10_watchdog_prompt) — watchdog-first async dispatch
# ----------------------------------------------------------------------------

_PROMPT_PATH = (
    _REPO_ROOT / "extensions" / "python" / "system_prompt" / "_10_watchdog_prompt.py"
)

_PROMPT_SPEC = importlib.util.spec_from_file_location(
    "parallel_watchdog_prompt_ext", _PROMPT_PATH
)
assert _PROMPT_SPEC is not None and _PROMPT_SPEC.loader is not None
WATCHDOG_PROMPT: Any = importlib.util.module_from_spec(_PROMPT_SPEC)
_PROMPT_SPEC.loader.exec_module(WATCHDOG_PROMPT)


@dataclass
class StubAgent:
    """Fake Agent: configurable read_prompt, recorded no other state."""

    read_prompt_error: Exception | None = None
    read_prompt_result: str | None = None
    read_prompt_calls: list[str] = field(default_factory=list)

    def read_prompt(self, file: str, **kwargs: Any) -> str:
        self.read_prompt_calls.append(file)
        if self.read_prompt_error:
            raise self.read_prompt_error
        if self.read_prompt_result is not None:
            return self.read_prompt_result
        raise FileNotFoundError(f"no stub prompt for {file}")


async def test_tc_pw_01_extension_class_and_guard_contract():
    """TC-PW-01: Extension subclasses helpers.extension.Extension, execute
    is a coroutine, and a missing agent is a quiet no-op."""
    assert issubclass(WATCHDOG_PROMPT.Extension, A0Extension)
    assert inspect.iscoroutinefunction(WATCHDOG_PROMPT.Extension.execute)

    ext = WATCHDOG_PROMPT.Extension(agent=None)
    system_prompt: list[str] = []
    await ext.execute(system_prompt=system_prompt)
    assert system_prompt == []


async def test_tc_pw_02_appends_nonempty_section_with_read_prompt():
    """TC-PW-02: with a live agent the extension loads
    agent.system.watchdog.md via agent.read_prompt and appends a non-empty
    section to system_prompt."""
    agent = StubAgent(
        read_prompt_result="# Watchdog-first async dispatch\n\nStay idle after dispatch.\n"
    )
    ext = WATCHDOG_PROMPT.Extension(agent=agent)  # type: ignore[arg-type]
    system_prompt: list[str] = []

    await ext.execute(system_prompt=system_prompt)

    assert agent.read_prompt_calls == ["agent.system.watchdog.md"]
    assert len(system_prompt) == 1
    assert system_prompt[0].strip() != ""


async def test_tc_pw_03_section_contains_key_phrases():
    """TC-PW-03: the deployed prompt file contains the key rules: terminal
    state, collect results, no manual polling, no tree deletion after crash."""
    agent = StubAgent(
        read_prompt_result=(
            _REPO_ROOT / "prompts" / "agent.system.watchdog.md"
        ).read_text(encoding="utf-8")
    )
    ext = WATCHDOG_PROMPT.Extension(agent=agent)  # type: ignore[arg-type]
    system_prompt: list[str] = []

    await ext.execute(system_prompt=system_prompt)

    text = system_prompt[0]
    assert "terminal state" in text
    assert "collect" in text
    assert "poll" in text
    assert "git log" in text or "find" in text


async def test_tc_pw_04_read_prompt_failure_falls_back_and_never_raises():
    """TC-PW-04: a read_prompt failure never raises — the inline fallback
    constant is appended instead (hooks MUST NEVER raise)."""
    agent = StubAgent(read_prompt_error=RuntimeError("prompt fs boom"))
    ext = WATCHDOG_PROMPT.Extension(agent=agent)  # type: ignore[arg-type]
    system_prompt: list[str] = []

    await ext.execute(system_prompt=system_prompt)  # must not raise

    assert len(system_prompt) == 1
    assert system_prompt[0].strip() != ""
    assert "terminal state" in system_prompt[0]


# ----------------------------------------------------------------------------
# prompt content — preferred subordinate path via `parallel` (v0.2.1)
# ----------------------------------------------------------------------------

_PROMPT_FILE = _REPO_ROOT / "prompts" / "agent.system.watchdog.md"
_PLUGIN_FILE = _REPO_ROOT / "plugin.yaml"


def _prompt_text() -> str:
    """Deployed prompt file as shipped to every agent."""
    return _PROMPT_FILE.read_text(encoding="utf-8")


def test_tc_pw_05_prompt_prefers_parallel_for_subordinate_threads():
    """TC-PW-05: the deployed prompt file spells out the preferred path —
    dispatch and continue subordinate threads through `parallel` so the
    watchdog can watch them (`reset: true` first, `context_id` with
    `reset: false` to continue the same child thread)."""
    text = _prompt_text()

    assert "### Continue subordinate threads with `parallel`" in text
    assert "preferred" in text
    assert "call_subordinate" in text
    assert "context_id" in text
    assert "reset: true" in text
    assert "reset: false" in text
    assert "job.worker_context_id" in text


def test_tc_pw_06_new_section_stays_ascii_and_self_contained():
    """TC-PW-06: the appended sections carry no internal references
    (cluster/pod names, D-numbers, private hosts).

    Scope note: the pre-existing watchdog-first section is frozen 1:1 by
    TC-PW-07 and may keep its original typography, so ASCII and hygiene
    checks apply to the appended sections only. The v0.3.2 long-running
    commands section is approved verbatim by Mark (2026-11-06) and keeps
    its UTF-8 typography, so the ASCII check covers only the sections
    appended before it."""
    text = _prompt_text()
    marker = "### Continue subordinate threads with `parallel`"
    assert marker in text
    appended = text[text.index(marker) :]
    lowered = appended.lower()

    ascii_scope = appended
    long_running_marker = "### Long-running terminal commands"
    if long_running_marker in appended:
        ascii_scope = appended.split(long_running_marker, 1)[0]
    assert ascii_scope.isascii()
    for forbidden in ("gitea", "pod,", "d19-", "errata"):
        assert forbidden not in lowered


def test_tc_pw_07_watchdog_first_section_preserved_verbatim():
    """TC-PW-07: the existing watchdog-first async dispatch section stays
    1:1 — the new section is appended, the old rules are not rewritten."""
    text = _prompt_text()

    assert "# Watchdog-first async dispatch (parallel jobs)" in text
    assert "busy-wait for results" in text
    assert "wake notice" in text
    assert "Never delete a subordinate's working tree" in text
    assert text.index("# Watchdog-first async dispatch") < text.index(
        "### Continue subordinate threads with `parallel`"
    )


def test_tc_pw_08_plugin_yaml_version_is_0_5_0():
    """TC-PW-08: plugin.yaml advertises the release 0.5.0 (#56 soft-fail)."""
    manifest = _PLUGIN_FILE.read_text(encoding="utf-8")

    assert "version: 0.5.0" in manifest
    assert "version: 0.4.3" not in manifest
    assert "version: 0.4.2" not in manifest
    assert "version: 0.4.1" not in manifest
    assert "version: 0.4.0" not in manifest
    assert "version: 0.3.3" not in manifest
    assert "version: 0.3.2" not in manifest
    assert "version: 0.2.0" not in manifest


# ----------------------------------------------------------------------------
# INV-Q1: fail-closed parent resolution + busy-parent deferral (v0.3.3)
# ----------------------------------------------------------------------------


@dataclass
class BusyContext(StubContext):
    """Stub context with an explicit busy probe (``is_running``)."""

    running: bool = False
    is_running_error: Exception | None = None
    is_running_calls: int = 0

    def is_running(self) -> bool:
        self.is_running_calls += 1
        if self.is_running_error is not None:
            raise self.is_running_error
        return self.running


@dataclass
class StubTask:
    """Minimal task stub exposing ``is_alive``."""

    alive: bool = True

    def is_alive(self) -> bool:
        return self.alive


@dataclass
class TaskContext(StubContext):
    """Stub context whose busy-ness comes from ``task.is_alive``."""

    task: StubTask | None = None


async def test_tc_pw_09_empty_or_none_parent_context_id_drops_wake():
    """TC-PW-09 (INV-Q1-1): empty/None parent id -> drop, never fallback."""
    for parent_ref in (None, "", "   "):
        job = make_job(job_id=f"job-{parent_ref!r}", parent_context_id=parent_ref)
        parent = context_with({"j1": job}, context_id="ctx_scan_other")

        report = await WATCHDOG.tick(
            contexts=[parent], context_get=registry_of(parent).get
        )

        assert parent.communicate_calls == []
        assert report.woken == 0
        assert report.dropped == 1
        assert report.errors == 0
        assert getattr(job, "wake_dropped", False) is True


async def test_tc_pw_10_context_get_raises_drops_wake():
    """TC-PW-10 (INV-Q1-1): a raising lookup drops the wake, no exception."""
    job = make_job(parent_context_id="ctx_parent_a")
    parent = context_with({"j1": job}, context_id="ctx_scan_other")

    def boom_get(context_id: str) -> Any:
        raise RuntimeError("registry boom")

    report = await WATCHDOG.tick(contexts=[parent], context_get=boom_get)

    assert parent.communicate_calls == []
    assert report.woken == 0
    assert report.dropped == 1
    assert report.errors == 0
    assert getattr(job, "wake_dropped", False) is True


async def test_tc_pw_11_busy_parent_is_running_defers_then_delivers():
    """TC-PW-11 (INV-Q1-2): busy via ``is_running()`` defers without markers
    or budget consumption, and delivers on the next idle tick."""
    job = make_job(parent_context_id="ctx_busy_1")
    parent = BusyContext(id="ctx_busy_1", running=True)
    parent.data[PARALLEL_JOBS_KEY] = {"j1": job}
    get = registry_of(parent).get

    report1 = await WATCHDOG.tick(contexts=[parent], context_get=get)

    assert parent.communicate_calls == []
    assert report1.woken == 0
    assert report1.deferred == 1
    assert report1.dropped == 0
    assert getattr(job, "wake_reported", False) is False
    assert getattr(job, "wake_dropped", False) is False

    parent.running = False
    report2 = await WATCHDOG.tick(contexts=[parent], context_get=get)

    assert len(parent.communicate_calls) == 1
    assert report2.woken == 1
    assert report2.deferred == 0
    assert getattr(job, "wake_reported", False) is True


async def test_tc_pw_12_busy_parent_via_task_is_alive_defers_wake():
    """TC-PW-12 (INV-Q1-2): ``task.is_alive()`` True also defers the wake."""
    job = make_job(parent_context_id="ctx_busy_1")
    parent = TaskContext(id="ctx_busy_1", task=StubTask(alive=True))
    parent.data[PARALLEL_JOBS_KEY] = {"j1": job}
    get = registry_of(parent).get

    report = await WATCHDOG.tick(contexts=[parent], context_get=get)

    assert parent.communicate_calls == []
    assert report.deferred == 1
    assert report.woken == 0
    assert getattr(job, "wake_reported", False) is False

    parent.task = StubTask(alive=False)
    report2 = await WATCHDOG.tick(contexts=[parent], context_get=get)

    assert len(parent.communicate_calls) == 1
    assert report2.woken == 1


async def test_tc_pw_13_busy_probe_exception_is_fail_closed_defer():
    """TC-PW-13 (INV-Q1-2): a raising ``is_running()`` counts as busy, so the
    wake is deferred and never lost."""
    job = make_job(parent_context_id="ctx_busy_1")
    parent = BusyContext(
        id="ctx_busy_1", is_running_error=RuntimeError("probe boom")
    )
    parent.data[PARALLEL_JOBS_KEY] = {"j1": job}
    get = registry_of(parent).get

    report = await WATCHDOG.tick(contexts=[parent], context_get=get)

    assert parent.communicate_calls == []
    assert report.deferred == 1
    assert report.dropped == 0
    assert report.woken == 0
    assert getattr(job, "wake_reported", False) is False
    assert getattr(job, "wake_dropped", False) is False

    parent.is_running_error = None
    parent.running = False
    report2 = await WATCHDOG.tick(contexts=[parent], context_get=get)
    assert len(parent.communicate_calls) == 1
    assert report2.woken == 1


async def test_tc_pw_14_deferred_jobs_do_not_starve_ready_sibling():
    """TC-PW-14 (INV-Q1-2): deferred wakes do NOT consume the per-tick budget,
    so a ready sibling is still delivered in the same tick."""
    busy_jobs = {
        f"busy-{i:02d}": make_job(
            job_id=f"busy-{i:02d}", parent_context_id="ctx_busy_1"
        )
        for i in range(WATCHDOG.MAX_WAKES_PER_TICK + 2)
    }
    busy = BusyContext(id="ctx_busy_1", running=True)
    busy.data[PARALLEL_JOBS_KEY] = busy_jobs

    ready_job = make_job(job_id="job-ready", parent_context_id="ctx_parent_a")
    ready = StubContext(id="ctx_parent_a")
    ready.data[PARALLEL_JOBS_KEY] = {"j1": ready_job}

    report = await WATCHDOG.tick(
        contexts=[busy, ready],
        context_get={busy.id: busy, ready.id: ready}.get,
    )

    assert report.woken == 1
    assert len(ready.communicate_calls) == 1
    assert busy.communicate_calls == []
    assert report.deferred == WATCHDOG.MAX_WAKES_PER_TICK + 2


# ----------------------------------------------------------------------------
# max_wall_seconds hard fuse (v0.4.0)
# ----------------------------------------------------------------------------


@dataclass
class WorkerStub:
    """Stub worker context: records ``kill_process`` and ``reset`` calls.

    ``reset`` must never be called by the fuse (child forensics must
    survive a wall-timeout).
    """

    kill_calls: int = 0
    reset_calls: int = 0
    kill_error: Exception | None = None

    def kill_process(self) -> None:
        self.kill_calls += 1
        if self.kill_error is not None:
            raise self.kill_error

    def reset(self) -> None:
        self.reset_calls += 1


@dataclass
class DeferredStub:
    """Stub DeferredTask: ``is_alive`` probe plus recorded ``kill`` calls."""

    alive: bool = True
    kill_calls: int = 0
    kill_error: Exception | None = None

    def is_alive(self) -> bool:
        return self.alive

    def kill(self) -> None:
        self.kill_calls += 1
        if self.kill_error is not None:
            raise self.kill_error


@dataclass
class LogItemStub:
    """Stub LogItem: records every ``update`` call."""

    updates: list[dict[str, Any]] = field(default_factory=list)

    def update(self, **kwargs: Any) -> None:
        self.updates.append(dict(kwargs))


def make_wall_job(
    job_id: str = "job-wall-1",
    *,
    state: JobState = "running",
    started_at: float | None = 100.0,
    created_at: float = 50.0,
    completed_at: float | None = None,
    worker_context_id: str | None = "workerctx-wall",
    parent_context_id: str = "parent1",
    deferred_task: Any = None,
    log_item: Any = None,
) -> ParallelJob:
    """Deterministic non-terminal job with explicit wall-clock timestamps."""
    return ParallelJob(
        id=job_id,
        parent_context_id=parent_context_id,
        index=0,
        tool_name="call_subordinate",
        tool_args={"message": "wall test"},
        kind="subordinate",
        state=state,
        created_at=created_at,
        started_at=started_at,
        completed_at=completed_at,
        error=None,
        worker_context_id=worker_context_id,
        deferred_task=deferred_task,
        log_item=log_item,
    )


def no_config(_context: Any) -> dict[str, Any] | None:
    """Hermetic config seam: no plugin config -> default fuse limit."""
    return None


async def test_tc_pw_15_running_job_over_wall_limit_is_killed_and_wakes():
    """TC-PW-15: a running job past the default 3600 s fuse is transitioned
    to ``timeout``, both the worker process and the deferred task are
    killed, ``reset`` is NEVER called, and the parent is woken in the same
    tick with a wall-timeout message."""
    worker = WorkerStub()
    deferred = DeferredStub(alive=True)
    log_item = LogItemStub()
    job = make_wall_job(deferred_task=deferred, log_item=log_item)
    parent = context_with({"j1": job})
    lookup = {
        "parent1": parent,
        "workerctx-wall": worker,
    }.get

    report = await WATCHDOG.tick(
        contexts=[parent],
        context_get=lookup,
        config_get=no_config,
        now_fn=lambda: 3800.0,
        workflow_wall_limit_fn=lambda job_id: None,
    )

    assert deferred.kill_calls == 1
    assert worker.kill_calls == 1
    assert job.state == "timeout"
    assert job.completed_at == 3800.0
    assert "exceeded max_wall_seconds" in str(job.error)
    assert report.timed_out == 1
    assert report.woken == 1
    assert len(parent.communicate_calls) == 1
    text = parent.communicate_calls[0].message
    assert "timed out" in text
    assert "exceeded max_wall_seconds" in text
    assert "context_id=workerctx-wall" in text
    assert log_item.updates == [
        {"temp": False, "heading": "Parallel call_subordinate [timeout]"}
    ]
    assert worker.reset_calls == 0


async def test_tc_pw_16_running_job_below_wall_limit_is_untouched():
    """TC-PW-16: a running job below the fuse (3599 s of the default
    3600 s) is left alone: no kill, no state change, no wake."""
    worker = WorkerStub()
    deferred = DeferredStub(alive=True)
    job = make_wall_job(deferred_task=deferred)
    parent = context_with({"j1": job})
    lookup = {"parent1": parent, "workerctx-wall": worker}.get

    report = await WATCHDOG.tick(
        contexts=[parent],
        context_get=lookup,
        config_get=no_config,
        now_fn=lambda: 3699.0,
        workflow_wall_limit_fn=lambda job_id: None,
    )

    assert job.state == "running"
    assert job.completed_at is None
    assert job.error is None
    assert deferred.kill_calls == 0
    assert worker.kill_calls == 0
    assert worker.reset_calls == 0
    assert parent.communicate_calls == []
    assert report.timed_out == 0
    assert report.woken == 0
    assert getattr(job, "wake_reported", False) is False


async def test_tc_pw_17_disabled_and_invalid_config_values():
    """TC-PW-17: ``0`` / negative / ``None`` disable the fuse completely (a
    job at 99999 s is never killed); invalid values (``True``, ``"bad"``,
    NaN, inf) fall back to ``DEFAULT_MAX_WALL_SECONDS`` so a typo cannot
    silently disable the fuse."""
    for disabled in (0, -10, None):
        deferred = DeferredStub(alive=True)
        job = make_wall_job(job_id=f"job-disabled-{disabled!r}", deferred_task=deferred)
        parent = context_with({"j1": job})

        report = await WATCHDOG.tick(
            contexts=[parent],
            context_get=registry_of(parent).get,
            config_get=lambda _ctx, value=disabled: {"max_wall_seconds": value},
            now_fn=lambda: 99999.0,
            workflow_wall_limit_fn=lambda job_id: None,
        )

        assert job.state == "running"
        assert deferred.kill_calls == 0
        assert job.completed_at is None
        assert report.timed_out == 0
        assert report.woken == 0

    for invalid in (True, "bad", float("nan"), float("inf")):
        deferred = DeferredStub(alive=True)
        job = make_wall_job(job_id=f"job-invalid-{invalid!r}", deferred_task=deferred)
        parent = context_with({"j1": job})

        report = await WATCHDOG.tick(
            contexts=[parent],
            context_get=registry_of(parent).get,
            config_get=lambda _ctx, value=invalid: {"max_wall_seconds": value},
            now_fn=lambda: 3800.0,
            workflow_wall_limit_fn=lambda job_id: None,
        )

        assert job.state == "timeout"
        assert deferred.kill_calls == 1
        assert report.timed_out == 1


def test_tc_pw_17b_resolve_max_wall_seconds_contract():
    """TC-PW-17b: the resolver honours the documented value semantics
    (missing key -> default, ``None`` -> disabled, non-finite/bool/garbage
    -> default, non-positive -> disabled)."""
    assert WATCHDOG.DEFAULT_MAX_WALL_SECONDS == 3600.0
    assert WATCHDOG.resolve_max_wall_seconds(None) == 3600.0
    assert WATCHDOG.resolve_max_wall_seconds({}) == 3600.0
    assert WATCHDOG.resolve_max_wall_seconds({"max_wall_seconds": None}) is None
    assert WATCHDOG.resolve_max_wall_seconds({"max_wall_seconds": 0}) is None
    assert WATCHDOG.resolve_max_wall_seconds({"max_wall_seconds": -10}) is None
    assert WATCHDOG.resolve_max_wall_seconds({"max_wall_seconds": True}) == 3600.0
    assert WATCHDOG.resolve_max_wall_seconds({"max_wall_seconds": "bad"}) == 3600.0
    assert WATCHDOG.resolve_max_wall_seconds({"max_wall_seconds": "7200"}) == 7200.0
    assert WATCHDOG.resolve_max_wall_seconds({"max_wall_seconds": 1800.5}) == 1800.5


async def test_tc_pw_18_cancelled_error_race_restores_timeout_state():
    """TC-PW-18: killing ``deferred_task`` makes the background coroutine
    overwrite ``job.state = "cancelled"``. With a busy parent the timeout
    wake is deferred; the next idle tick restores the timeout state and
    delivers the wall-timeout wake exactly once."""
    job = make_wall_job(deferred_task=DeferredStub(alive=True))
    parent = BusyContext(id="parent1", running=True)
    parent.data[PARALLEL_JOBS_KEY] = {"j1": job}
    get = registry_of(parent).get

    report1 = await WATCHDOG.tick(
        contexts=[parent],
        context_get=get,
        config_get=no_config,
        now_fn=lambda: 3800.0,
        workflow_wall_limit_fn=lambda job_id: None,
    )

    assert report1.timed_out == 1
    assert report1.deferred == 1
    assert report1.woken == 0
    assert parent.communicate_calls == []
    assert job.state == "timeout"

    # background coroutine catches CancelledError and overwrites the state
    job.state = "cancelled"
    job.error = "Parallel job was cancelled."

    parent.running = False
    report2 = await WATCHDOG.tick(
        contexts=[parent],
        context_get=get,
        config_get=no_config,
        now_fn=lambda: 3860.0,
        workflow_wall_limit_fn=lambda job_id: None,
    )

    assert job.state == "timeout"
    assert "exceeded max_wall_seconds" in str(job.error)
    assert report2.timed_out == 0
    assert report2.woken == 1
    assert len(parent.communicate_calls) == 1
    text = parent.communicate_calls[0].message
    assert "timed out" in text
    assert "exceeded max_wall_seconds" in text


def _write_workflow_state(
    projects_root: Path,
    run_name: str,
    state: str,
    job_id: str,
    wall_limit_seconds: float | None,
    finished_at: float | None = None,
) -> None:
    """Write one synthetic workflow run state.json under a projects root."""
    run_dir = projects_root / "proj1" / ".workflows" / "runs" / run_name
    run_dir.mkdir(parents=True, exist_ok=True)
    entry: dict[str, Any] = {
        "status": "running",
        "finished_at": finished_at,
    }
    if wall_limit_seconds is not None:
        entry["wall_limit_seconds"] = wall_limit_seconds
    payload = {"state": state, "jobs": {job_id: entry}}
    (run_dir / "state.json").write_text(json.dumps(payload), encoding="utf-8")


async def test_tc_pw_19_workflow_wall_limit_override(tmp_path, monkeypatch):
    """TC-PW-19: an active workflow run with ``wall_limit_seconds`` extends
    the fuse by ``WORKFLOW_EXTENSION_GRACE_SECONDS`` (5400 + 300); a
    CLOSED/ABORTED run or an already finished job entry does not extend."""
    monkeypatch.setenv("WF_PROJECTS_ROOT", str(tmp_path))

    job_id = "job-wf-1"
    _write_workflow_state(tmp_path, "run-active", "RUNNING", job_id, 5400)

    # 4200 s: past the 3600 s base but inside 5400 + 300 -> extended, no kill.
    deferred = DeferredStub(alive=True)
    job = make_wall_job(job_id=job_id, started_at=0.0, deferred_task=deferred)
    parent = context_with({"j1": job})
    lookup = {"parent1": parent}.get

    report = await WATCHDOG.tick(
        contexts=[parent],
        context_get=lookup,
        config_get=no_config,
        now_fn=lambda: 4200.0,
    )

    assert job.state == "running"
    assert deferred.kill_calls == 0
    assert report.timed_out == 0
    assert report.woken == 0

    # 5700 s elapsed: exactly at 5400 + 300 -> the fuse fires.
    report2 = await WATCHDOG.tick(
        contexts=[parent],
        context_get=lookup,
        config_get=no_config,
        now_fn=lambda: 5700.0,
    )

    assert job.state == "timeout"
    assert deferred.kill_calls == 1
    assert report2.timed_out == 1
    assert report2.woken == 1

    # A CLOSED run does not extend the limit.
    _write_workflow_state(tmp_path, "run-active", "CLOSED", job_id, 5400)
    closed_job = make_wall_job(
        job_id=job_id, started_at=0.0, deferred_task=DeferredStub()
    )
    closed_parent = context_with({"j1": closed_job})
    report3 = await WATCHDOG.tick(
        contexts=[closed_parent],
        context_get={"parent1": closed_parent}.get,
        config_get=no_config,
        now_fn=lambda: 4200.0,
    )
    assert closed_job.state == "timeout"
    assert report3.timed_out == 1

    # An ABORTED run does not extend the limit either.
    _write_workflow_state(tmp_path, "run-active", "ABORTED", job_id, 5400)
    aborted_job = make_wall_job(
        job_id=job_id, started_at=0.0, deferred_task=DeferredStub()
    )
    aborted_parent = context_with({"j1": aborted_job})
    report4 = await WATCHDOG.tick(
        contexts=[aborted_parent],
        context_get={"parent1": aborted_parent}.get,
        config_get=no_config,
        now_fn=lambda: 4200.0,
    )
    assert aborted_job.state == "timeout"
    assert report4.timed_out == 1

    # A finished job entry inside an active run does not extend the limit.
    _write_workflow_state(
        tmp_path, "run-active", "RUNNING", job_id, 5400, finished_at=4100.0
    )
    finished_job = make_wall_job(
        job_id=job_id, started_at=0.0, deferred_task=DeferredStub()
    )
    finished_parent = context_with({"j1": finished_job})
    report5 = await WATCHDOG.tick(
        contexts=[finished_parent],
        context_get={"parent1": finished_parent}.get,
        config_get=no_config,
        now_fn=lambda: 4200.0,
    )
    assert finished_job.state == "timeout"
    assert report5.timed_out == 1


def test_tc_pw_19b_lookup_workflow_wall_limit_helper(tmp_path):
    """TC-PW-19b: the helper returns the max extension across active runs
    and degrades to ``None`` for a missing projects root."""
    job_id = "job-wf-helper"
    _write_workflow_state(tmp_path, "run-a", "RUNNING", job_id, 5400)
    _write_workflow_state(tmp_path, "run-b", "RUNNING", job_id, 7200)
    _write_workflow_state(tmp_path, "run-c", "RUNNING", "other-job", 99999)

    best = WATCHDOG._lookup_workflow_wall_limit(job_id, projects_root=tmp_path)
    assert best == 7200 + WATCHDOG.WORKFLOW_EXTENSION_GRACE_SECONDS

    missing = WATCHDOG._lookup_workflow_wall_limit(
        job_id, projects_root=tmp_path / "does-not-exist"
    )
    assert missing is None


async def test_tc_pw_20_failing_kill_and_config_never_raise():
    """TC-PW-20: a raising ``config_get``, ``kill_process`` or
    ``deferred_task.kill`` never escapes ``tick()``; the job still reaches
    ``timeout`` and the parent is still woken."""

    def boom_config(_context: Any) -> Any:
        raise RuntimeError("config boom")

    worker = WorkerStub(kill_error=RuntimeError("kill_process boom"))
    deferred = DeferredStub(alive=True, kill_error=RuntimeError("kill boom"))
    job = make_wall_job(deferred_task=deferred)
    parent = context_with({"j1": job})
    lookup = {"parent1": parent, "workerctx-wall": worker}.get

    report = await WATCHDOG.tick(
        contexts=[parent],
        context_get=lookup,
        config_get=boom_config,
        now_fn=lambda: 3800.0,
        workflow_wall_limit_fn=lambda job_id: None,
    )

    assert worker.kill_calls == 1
    assert deferred.kill_calls == 1
    assert job.state == "timeout"
    assert report.timed_out == 1
    assert report.woken == 1
    assert len(parent.communicate_calls) == 1


async def test_tc_pw_20b_failing_workflow_lookup_never_raise():
    """TC-PW-20b: a raising workflow limit seam degrades to the base limit
    instead of propagating out of ``tick()``."""

    def boom_limit(_job_id: str) -> float | None:
        raise RuntimeError("workflow boom")

    deferred = DeferredStub(alive=True)
    job = make_wall_job(deferred_task=deferred)
    parent = context_with({"j1": job})

    report = await WATCHDOG.tick(
        contexts=[parent],
        context_get=registry_of(parent).get,
        config_get=no_config,
        now_fn=lambda: 3800.0,
        workflow_wall_limit_fn=boom_limit,
    )

    assert job.state == "timeout"
    assert deferred.kill_calls == 1
    assert report.timed_out == 1



def _webui_ui_offenders(root: Path) -> list[str]:
    """UI view/script files inside a plugin ``webui`` directory.

    The plugin must not ship views (``*.html``) or scripts and styles
    (``*.js``, ``*.mjs``, ``*.css``). Images are tolerated because Plugin
    Hub writes a local untracked ``webui/thumbnail.jpg`` into an installed
    plugin directory, which must not break the test run there.
    """
    webui_dir = root / "webui"
    if not webui_dir.exists():
        return []
    return sorted(
        str(path.relative_to(root))
        for path in webui_dir.rglob("*")
        if path.is_file() and path.suffix.lower() in UI_FILE_SUFFIXES
    )


def test_tc_pw_21b_webui_guard_allows_local_thumbnail_only(tmp_path: Path):
    """TC-PW-21b: guard intent - a locally generated ``webui/thumbnail.jpg``
    stays allowed, while a real view or script file fails the gate."""
    webui = tmp_path / "webui"
    webui.mkdir()
    (webui / "thumbnail.jpg").write_bytes(b"\xff\xd8\xff")
    (webui / "icon.png").write_bytes(b"\x89PNG")
    assert _webui_ui_offenders(tmp_path) == []

    for name in ("config.html", "main.html", "app.js", "view.mjs", "style.css"):
        (webui / name).write_text("x", encoding="utf-8")
        offenders = _webui_ui_offenders(tmp_path)
        assert offenders == [f"webui/{name}"], (name, offenders)
        (webui / name).unlink()

    assert _webui_ui_offenders(tmp_path / "missing") == []


def test_tc_pw_21_static_guards_for_extension_loading_and_config():
    """TC-PW-21: no module under ``extensions/`` uses PEP 563 postponed
    annotations (import statements are checked via AST — a prose mention in
    a docstring is fine), ``default_config.yaml`` ships the 3600 s default,
    and the plugin ships no UI view or script files under ``webui``
    (a locally generated ``webui/thumbnail.jpg`` is tolerated)."""
    extensions_dir = _REPO_ROOT / "extensions"
    offenders: list[str] = []
    for path in extensions_dir.rglob("*.py"):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module == "__future__":
                names = {alias.name for alias in node.names}
                if "annotations" in names:
                    offenders.append(str(path.relative_to(_REPO_ROOT)))
    assert offenders == []

    default_config = (_REPO_ROOT / "default_config.yaml").read_text(
        encoding="utf-8"
    )
    assert "max_wall_seconds: 3600" in default_config

    ui_offenders = _webui_ui_offenders(_REPO_ROOT)
    assert ui_offenders == [], (
        f"plugin must not ship UI view/script files: {ui_offenders}"
    )


# ----------------------------------------------------------------------------
# Issue #56 (second half): soft dispatch failures in a "success" job
# ----------------------------------------------------------------------------


def _job_with_result(
    result: str | None,
    *,
    job_id: str = "job-soft",
    tool_name: str = "call_subordinate",
    worker_context_id: str | None = "workerctx1",
) -> ParallelJob:
    """A job that finished as ``success`` but whose ``result`` is a soft
    dispatch failure (blocked tool / uninitialized tool / error envelope)."""
    job = make_job(
        job_id=job_id,
        state="success",
        error=None,
        worker_context_id=worker_context_id,
    )
    job.tool_name = tool_name
    job.result = result
    return job


def test_tc_d19a_22_soft_blocked_tool_in_success_job_reports_as_error():
    """TC-22 (#56): a ``_tool_access`` blocked tool returns its message as
    ``job.result`` while ``job.state == "success"`` - the wake MUST report an
    error (never "finished successfully")."""
    job = _job_with_result(
        'Tool "call_subordinate" is blocked for agent profile "qa-verifier".'
    )

    text = WATCHDOG.build_wake_message(job)

    assert "finished with error" in text
    assert "finished successfully" not in text
    assert job.id in text
    assert "parallel await/collect" in text
    assert f"job_ids=[{job.id}]" in text
    # worker hint is kept so the parent can resume the child context
    assert "context_id=workerctx1" in text
    assert "reset:false" in text



async def test_tc_d19a_22b_soft_blocked_tool_wakes_via_tick_as_error():
    """TC-22b (#56): the real tick path emits the same error wake for a
    soft-failed ``success`` job (and stays idempotent)."""
    job = _job_with_result(
        'Tool "call_subordinate" is blocked for agent profile "qa-verifier".'
    )
    parent = context_with({"soft": job})
    get = registry_of(parent).get

    report = await WATCHDOG.tick(contexts=[parent], context_get=get)

    assert len(parent.communicate_calls) == 1
    tick_text = parent.communicate_calls[0].message
    assert "finished with error" in tick_text
    assert "finished successfully" not in tick_text
    assert job.id in tick_text
    assert report.woken == 1

    report2 = await WATCHDOG.tick(contexts=[parent], context_get=get)
    assert len(parent.communicate_calls) == 1
    assert report2.woken == 0


def test_tc_d19a_23_tool_not_found_and_error_prefix_report_as_error():
    """TC-23 (#56): tool resolution failures and framework soft-error
    envelopes in a success job also report as errors."""
    cases = [
        "Tool 'foo' not found or could not be initialized.",
        "Error: broken dispatch",
        "RepairableException: malformed tool call",
        "Critical error: dispatch aborted",
        "[SYSTEM: Error] tool dispatch failed",
    ]
    for result in cases:
        job = _job_with_result(result)
        text = WATCHDOG.build_wake_message(job)
        assert "finished with error" in text, result
        assert "finished successfully" not in text, result


def test_tc_d19a_24_normal_markdown_report_mentioning_errors_stays_success():
    """TC-24 (#56): a normal multi-line report that merely mentions the word
    "error" in prose MUST still be reported as success (zero false positives)."""
    job = _job_with_result(
        "## QA Report\n0 errors found. Error handling verified."
    )

    text = WATCHDOG.build_wake_message(job)

    assert "finished successfully" in text
    assert "finished with error" not in text
    assert "Collect the result" in text

# ----------------------------------------------------------------------------
# ws-07: ``completed_at`` must survive the CancelledError race (wall fuse)
#
# Real E2E race: the fuse stamps ``completed_at = T1`` and the wake path
# persists the fingerprint ``{state, completed_at: T1}``. Killing the deferred
# task lets the background coroutine write ``state="cancelled"`` AND
# ``completed_at = T2``. The restore path must bring back the truthful ``T1``
# as well, otherwise the rehydrated fingerprint (``T2``) never matches the
# consumed one (``T1``) and the parent gets a duplicate wake (#56).
# ----------------------------------------------------------------------------


def _rehydrate_wall_job(job: ParallelJob) -> ParallelJob:
    """Rebuild a wall-fuse job the way a context-data reload would.

    Transient attributes (``wake_reported`` and every ``_watchdog_*`` marker)
    are dropped; only the durable fields (``state``, ``error``,
    ``completed_at``) survive the reload.
    """
    clone = make_wall_job(
        job_id=job.id,
        state=job.state,
        worker_context_id=job.worker_context_id,
        parent_context_id=job.parent_context_id,
    )
    clone.error = job.error
    clone.completed_at = job.completed_at
    assert getattr(clone, "wake_reported", False) is False
    return clone


async def test_tc_pw_38_busy_parent_restores_wall_timeout_completed_at():
    """TC-PW-38 (ws-07, busy parent): the wall fuse stamps ``completed_at``
    = ``T1``; the ``CancelledError`` handler overwrites state, error AND
    ``completed_at`` = ``T2``; the deferred tick restores ``T1``, wakes once
    and persists ``T1`` in the consumed store."""
    deferred = DeferredStub(alive=True)
    job = make_wall_job(job_id="job-ws07-wall-busy", deferred_task=deferred)
    parent = BusyContext(id="parent1", running=True)
    parent.data[PARALLEL_JOBS_KEY] = {"j1": job}
    get = registry_of(parent).get

    report1 = await WATCHDOG.tick(
        contexts=[parent],
        context_get=get,
        config_get=no_config,
        now_fn=lambda: 3800.0,
        workflow_wall_limit_fn=lambda job_id: None,
    )

    assert report1.timed_out == 1
    assert report1.deferred == 1
    assert report1.woken == 0
    assert job.completed_at == 3800.0
    assert deferred.kill_calls == 1

    # CancelledError handler inside ``_run_parallel_job`` overwrites the job.
    job.state = "cancelled"
    job.error = "Parallel job was cancelled."
    job.completed_at = 3900.0

    parent.running = False
    report2 = await WATCHDOG.tick(
        contexts=[parent],
        context_get=get,
        config_get=no_config,
        now_fn=lambda: 3860.0,
        workflow_wall_limit_fn=lambda job_id: None,
    )

    assert job.state == "timeout"
    assert "exceeded max_wall_seconds" in str(job.error)
    assert job.completed_at == 3800.0
    assert report2.woken == 1
    assert len(parent.communicate_calls) == 1
    stored = parent.data[WATCHDOG.CONSUMED_KEY][job.id]
    assert stored == {"state": "timeout", "completed_at": 3800.0}

    # The fuse persists the truthful timestamp under a dedicated attribute.
    assert getattr(job, "_watchdog_wall_timeout_completed_at") == 3800.0
    assert WATCHDOG.WALL_TIMEOUT_COMPLETED_AT_ATTR == (
        "_watchdog_wall_timeout_completed_at"
    )


async def test_tc_pw_39_rehydrated_wall_timeout_is_not_rewoken():
    """TC-PW-39 (ws-07, idle parent + rehydration): the wake fires in tick 1
    with ``T1``; the race overwrites ``completed_at`` = ``T2``; tick 2
    restores ``T1``; a rehydrated job without transient markers produces no
    duplicate wake in tick 3."""
    job = make_wall_job(job_id="job-ws07-wall-idle", deferred_task=DeferredStub())
    parent = context_with({"j1": job})
    get = registry_of(parent).get

    report1 = await WATCHDOG.tick(
        contexts=[parent],
        context_get=get,
        config_get=no_config,
        now_fn=lambda: 3800.0,
        workflow_wall_limit_fn=lambda job_id: None,
    )

    assert report1.woken == 1
    assert len(parent.communicate_calls) == 1
    assert parent.data[WATCHDOG.CONSUMED_KEY][job.id]["completed_at"] == 3800.0

    # CancelledError handler overwrites state/error/completed_at = T2.
    job.state = "cancelled"
    job.error = "Parallel job was cancelled."
    job.completed_at = 3900.0

    report2 = await WATCHDOG.tick(
        contexts=[parent],
        context_get=get,
        config_get=no_config,
        now_fn=lambda: 3860.0,
        workflow_wall_limit_fn=lambda job_id: None,
    )

    assert job.completed_at == 3800.0
    assert report2.woken == 0
    assert report2.already_reported == 1
    assert len(parent.communicate_calls) == 1

    # Context-data reload: brand-new object, no transient markers at all.
    rebuilt = _rehydrate_wall_job(job)
    assert rebuilt.completed_at == 3800.0
    parent.data[PARALLEL_JOBS_KEY] = {"j1": rebuilt}

    report3 = await WATCHDOG.tick(
        contexts=[parent],
        context_get=get,
        config_get=no_config,
        now_fn=lambda: 3860.0,
        workflow_wall_limit_fn=lambda job_id: None,
    )

    assert report3.woken == 0
    assert report3.already_reported == 1
    assert len(parent.communicate_calls) == 1
