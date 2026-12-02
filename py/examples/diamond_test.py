"""Standard RESR test scenario: right-click a diamond block -> latency message + 1 emerald.

    pip install -e .            # from the py/ directory
    python examples/diamond_test.py
"""

import os

from resr import Server

lobby = Server(
    os.environ.get("RESR_SERVER_ID", "lobby"),
    os.environ.get("RESR_REDIS_URI", "redis://127.0.0.1:6379"),
)


@lobby.on_interact(block="DIAMOND_BLOCK", action="RIGHT_CLICK_BLOCK")
def handle_diamond(e):
    e.player.msg(f"<aqua>[Python]</aqua> 클릭 감지! 지연: <yellow>{e.latency}ms")
    e.player.give("EMERALD", 1)


lobby.join()  # keep the main thread alive (or run your own while True / Flask loop)
