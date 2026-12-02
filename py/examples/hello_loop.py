"""Broadcasts "helloworld" to the whole server once per second, with a plain while loop.

    pip install -e .            # from the py/ directory
    python examples/hello_loop.py
"""

import os
import time

from resr import Server

lobby = Server(
    os.environ.get("RESR_SERVER_ID", "lobby"),
    os.environ.get("RESR_REDIS_URI", "redis://127.0.0.1:6379"),
)

while True:
    lobby.broadcast("<green>helloworld</green>")
    print("Sent: helloworld")
    time.sleep(1)
