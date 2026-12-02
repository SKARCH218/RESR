"""Standard RESR test scenario: right-click a diamond block -> latency message + 1 emerald.

    pip install -e .            # from the py/ directory
    python examples/diamond_test.py

Environment: RESR_SERVER_ID (default "lobby"), RESR_REDIS_URI (default redis://127.0.0.1:6379)
"""

import asyncio
import logging
import os

from resr_script import ResrApp

app = ResrApp(
    server_id=os.environ.get("RESR_SERVER_ID", "lobby"),
    redis_uri=os.environ.get("RESR_REDIS_URI", "redis://127.0.0.1:6379"),
)


@app.on_interact(block="DIAMOND_BLOCK", action="RIGHT_CLICK_BLOCK")
async def handle_diamond(event):
    latency_ms = event.latency_ms()  # now (epoch ms) - event.ts
    await event.player.send_message(
        f"<aqua>[Python]</aqua> 클릭 감지! 왕복 전 지연: <yellow>{latency_ms:.2f}ms"
    )
    await event.player.give_item("EMERALD", 1)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    try:
        asyncio.run(app.run())
    except KeyboardInterrupt:
        pass
