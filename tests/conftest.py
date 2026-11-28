"""Bootstrap for _parallel_watchdog tests (D19-A, _roman_transport pattern).

The A0 framework root goes on ``sys.path`` before pytest imports the test
modules — the tests import framework classes (ParallelJob, UserMessage,
Extension) exactly the way the live agent process does.

Determinism: no network, no sleep; the watchdog.py module is loaded via
importlib the same way the framework loader does it (no sys.modules
registration) — see tests/test_parallel_watchdog.py. The
``AgentContext._contexts`` registry stays untouched (TH-D-08).

Dual-venv async support: the suite runs under both ``/opt/venv`` and
``/opt/venv-a0``. Only one of them ships ``pytest-asyncio``; the fallback
hook below executes coroutine tests through ``asyncio.run`` when (and only
when) the asyncio plugin is not loaded, so both interpreters run every async
test without skips or warnings.
"""

import asyncio
import inspect
import sys

import pytest

_A0_ROOT = "/a0"

if _A0_ROOT not in sys.path:
    sys.path.insert(0, _A0_ROOT)


def pytest_addoption(parser: pytest.Parser) -> None:
    """Register ``asyncio_mode`` when pytest-asyncio is not installed.

    ``pytest.ini`` sets ``asyncio_mode = auto``. Without pytest-asyncio that
    key is unknown and pytest warns; registering it here keeps the run clean
    while leaving the pytest-asyncio-owned registration untouched.
    """
    try:
        parser.addini(
            "asyncio_mode",
            "pytest-asyncio compatibility shim (auto/off)",
            default="auto",
        )
    except ValueError:
        # pytest-asyncio already registered its own option.
        pass


def pytest_configure(config: pytest.Config) -> None:
    """Register the ``asyncio`` marker even without pytest-asyncio."""
    config.addinivalue_line(
        "markers",
        "asyncio: run the test coroutine in a private event loop",
    )


@pytest.hookimpl(tryfirst=True)
def pytest_pyfunc_call(pyfuncitem: pytest.Function):
    """Run a coroutine test only when pytest-asyncio is NOT active.

    Dropping the pytest-asyncio plugin from this environment means its own
    hook is absent, so the fallback is the single owner of coroutine tests.
    """
    if pyfuncitem.config.pluginmanager.hasplugin("asyncio"):
        return None
    test_obj = pyfuncitem.obj
    if not inspect.iscoroutinefunction(test_obj):
        return None

    funcargs = pyfuncitem.funcargs
    argnames = pyfuncitem._fixtureinfo.argnames
    kwargs = {name: funcargs[name] for name in argnames}
    asyncio.run(test_obj(**kwargs))
    return True
