"""Tests for the core parallel tool prompt override shipped by this plugin.

The A0 v2.15 tool prompt collector dedupes tool prompts by basename and
prioritizes ``plugins/*/prompts`` over core ``prompts/``. This plugin therefore
ships ``prompts/agent.system.tool.parallel.md`` which fully replaces the core
parallel tool prompt (no ``{{include original}}``).
"""

from pathlib import Path

import yaml

PLUGIN_ROOT = Path(__file__).resolve().parent.parent
OVERRIDE_PATH = PLUGIN_ROOT / "prompts" / "agent.system.tool.parallel.md"


def test_override_file_exists():
    """The plugin delivers the parallel tool prompt override file."""
    assert OVERRIDE_PATH.is_file(), f"missing override prompt: {OVERRIDE_PATH}"
    content = OVERRIDE_PATH.read_text(encoding="utf-8")
    assert content.strip(), "override prompt must not be empty"
    assert content.startswith("### parallel"), "override prompt must start with the parallel header"


def test_override_enforces_async_first_for_call_subordinate():
    """The override contains the binary call_subordinate -> wait: false rule."""
    content = OVERRIDE_PATH.read_text(encoding="utf-8")
    assert "call_subordinate" in content
    assert "wait: false" in content
    # The async-first rule, verbatim from the watchdog-first dispatch decision.
    assert "call_subordinate" in content and "wait: false" in content
    assert "always pass `wait: false`" in content.lower() or "ALWAYS pass `wait: false`" in content


def test_override_has_no_stale_wait_true_only_framing():
    """The override must not contain the stale framing 'wait: false only when *'.

    The old conditional framing (decide wait by estimated duration / batch
    composition) was superseded by the binary rule: any batch containing
    ``call_subordinate`` is dispatched asynchronously as a whole.
    """
    content = OVERRIDE_PATH.read_text(encoding="utf-8")
    assert "wait: false only when" not in content.lower()
    # The old framing must be explicitly rejected by the new rule instead.
    assert "Do NOT decide by estimated duration" in content


def test_override_is_full_replacement_not_include():
    """Full replacement decided by Marek: no {{include original}} passthrough."""
    content = OVERRIDE_PATH.read_text(encoding="utf-8")
    assert "{{include original}}" not in content
    assert "{{ include original }}" not in content


def test_plugin_version_bumped():
    """plugin.yaml declares the override feature version 0.3.0."""
    meta = yaml.safe_load((PLUGIN_ROOT / "plugin.yaml").read_text(encoding="utf-8"))
    assert meta["version"] == "0.3.0"
    assert "parallel tool prompt" in meta["description"].lower() or "override" in meta["description"].lower()
