"""[v0.5.0] Response-stream heartbeat for the idle-stream fuse.

Framework seam: ``stream_callback`` in ``agent.monologue`` calls
``call_extensions_async("response_stream_chunk", self, loop_data=...,
stream_data={"chunk", "full"})`` for every response chunk.

This hook stamps ``_watchdog_last_stream_at`` on the worker context whenever
a non-empty chunk arrives, so ``_apply_idle_stream_timeout`` in
``extensions/python/job_loop/watchdog.py`` can distinguish a healthy long
response from a truly stalled stream (R-WD-1) without any change to
``/a0/agent.py``.

HARD CONTRACT: the hook runs on the LIVE agent stream path - it must NEVER
raise. Every failure is swallowed (a missing stamp only degrades the idle
fuse to the ``last_message``/``started_at`` estimate, it never breaks the
stream).
"""

import time

from helpers.extension import Extension

# Shared contract with ``extensions/python/job_loop/watchdog.py``
# (STREAM_HEARTBEAT_KEY); duplicated literally so this hook never imports
# the watchdog module (and its tick machinery) into the stream path.
STREAM_HEARTBEAT_KEY = "_watchdog_last_stream_at"


class Extension(Extension):
    """Record a fresh response-chunk heartbeat on the agent context."""

    async def execute(self, **kwargs) -> None:
        """Stamp the heartbeat when ``stream_data`` carries a non-empty chunk."""
        try:
            agent = self.agent
            if agent is None:
                return
            stream_data = kwargs.get("stream_data")
            if not isinstance(stream_data, dict):
                return
            if not stream_data.get("chunk"):
                return
            context = getattr(agent, "context", None)
            if context is None:
                return
            context.set_data(STREAM_HEARTBEAT_KEY, time.time())
        except Exception:
            # Never raise on the live stream path.
            pass
