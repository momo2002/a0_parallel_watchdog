"""Contract tests for the plugin-owned watchdog prompt (v0.3.1).

The plugin must own its async-dispatch guidance in its own prompt file:
no override of the core parallel tool prompt may exist.
"""
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent
PROMPTS = ROOT / "prompts"
WATCHDOG = PROMPTS / "agent.system.watchdog.md"
OVERRIDE = PROMPTS / "agent.system.tool.parallel.md"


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
    assert meta["version"] == "0.3.2"
