"""Reference implementation of the RESR Wire Protocol v1 (see PLAN.md, section 3).

Redis layout for a server id ``<sid>``:

* ``resr:rules:<sid>``       Set of subscription rules (plain UTF-8 strings)
* ``resr:rules:sync:<sid>``  Pub/Sub, ``"RELOAD"`` tells the plugin to re-read the Set
* ``resr:events:<sid>``      Pub/Sub, plugin -> SDK, MessagePack
* ``resr:actions:<sid>``     Pub/Sub, SDK -> plugin, MessagePack
"""

from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable

import msgpack
import redis.asyncio as aioredis

log = logging.getLogger("resr_script")

Handler = Callable[["Event"], Awaitable[None]]

# Which ``data`` fields a rule's filter segments are compared against, per event type.
_FILTER_FIELDS: dict[str, tuple[str, ...]] = {
    "interact": ("block", "action"),
    "block_break": ("block",),
}


class Player:
    """The player an event is about; its methods publish actions back to the server."""

    __slots__ = ("uuid", "name", "_app")

    def __init__(self, app: "ResrApp", uuid: str, name: str) -> None:
        self.uuid = uuid
        self.name = name
        self._app = app

    def __repr__(self) -> str:
        return f"Player(name={self.name!r}, uuid={self.uuid!r})"

    async def send_message(self, message: str) -> None:
        """Send a chat message (MiniMessage format)."""
        await self._app.send_action("SEND_MESSAGE", self.uuid, {"message": message})

    async def send_actionbar(self, message: str) -> None:
        """Show an action bar message (MiniMessage format)."""
        await self._app.send_action("SEND_ACTIONBAR", self.uuid, {"message": message})

    async def send_title(
        self,
        title: str,
        subtitle: str = "",
        fade_in: int = 10,
        stay: int = 70,
        fade_out: int = 20,
    ) -> None:
        """Show a title; timings are in ticks."""
        await self._app.send_action(
            "SEND_TITLE",
            self.uuid,
            {
                "title": title,
                "subtitle": subtitle,
                "fade_in": fade_in,
                "stay": stay,
                "fade_out": fade_out,
            },
        )

    async def give_item(self, material: str, amount: int = 1) -> None:
        """Give ``amount`` of a Bukkit ``Material`` (e.g. ``"EMERALD"``)."""
        await self._app.send_action("GIVE_ITEM", self.uuid, {"material": material, "amount": amount})

    async def run_command(self, command: str, executor: str = "PLAYER") -> None:
        """Run a command as this player (``"PLAYER"``) or as the console (``"CONSOLE"``)."""
        await self._app.send_action("RUN_COMMAND", self.uuid, {"command": command, "executor": executor})


@dataclass(slots=True)
class Event:
    event: str
    server: str
    ts: int
    player: Player
    data: dict[str, Any] = field(default_factory=dict)

    def latency_ms(self) -> float:
        """Milliseconds between the plugin stamping the event and now (clock-skew sensitive)."""
        return time.time() * 1000.0 - self.ts


@dataclass(slots=True)
class _Registration:
    event: str
    filters: tuple[str, ...]
    handler: Handler

    @property
    def rule(self) -> str:
        return ":".join((self.event, *self.filters))

    def matches(self, event: Event) -> bool:
        fields = _FILTER_FIELDS.get(event.event, ())
        for i, expected in enumerate(self.filters):
            if expected == "*":
                continue
            if i >= len(fields) or str(event.data.get(fields[i])) != expected:
                return False
        return True


class ResrApp:
    def __init__(
        self,
        server_id: str = "lobby",
        redis_uri: str = "redis://127.0.0.1:6379",
        max_concurrency: int = 100,
    ) -> None:
        self.server_id = server_id
        self.redis_uri = redis_uri
        self.rules_key = f"resr:rules:{server_id}"
        self.rules_sync_channel = f"resr:rules:sync:{server_id}"
        self.events_channel = f"resr:events:{server_id}"
        self.actions_channel = f"resr:actions:{server_id}"

        self._max_concurrency = max_concurrency
        self._registrations: dict[str, list[_Registration]] = {}
        self._redis: aioredis.Redis | None = None
        self._tasks: set[asyncio.Task[None]] = set()

    # ------------------------------------------------------------------ registration

    def on(self, event: str, *filters: str) -> Callable[[Handler], Handler]:
        """Register a handler for ``<event>:<filter_1>:<filter_2>`` (``*`` is a wildcard)."""

        def decorator(handler: Handler) -> Handler:
            if not asyncio.iscoroutinefunction(handler):
                raise TypeError(f"handler {handler!r} must be an 'async def' function")
            self._registrations.setdefault(event, []).append(_Registration(event, tuple(filters), handler))
            return handler

        return decorator

    def on_interact(self, block: str = "*", action: str = "*") -> Callable[[Handler], Handler]:
        return self.on("interact", block, action)

    def on_block_break(self, block: str = "*") -> Callable[[Handler], Handler]:
        return self.on("block_break", block)

    def on_chat(self) -> Callable[[Handler], Handler]:
        return self.on("chat", "*")

    def on_join(self) -> Callable[[Handler], Handler]:
        return self.on("join", "*")

    def on_quit(self) -> Callable[[Handler], Handler]:
        return self.on("quit", "*")

    @property
    def rules(self) -> list[str]:
        return sorted({reg.rule for regs in self._registrations.values() for reg in regs})

    # ------------------------------------------------------------------ actions

    async def send_action(self, action: str, uuid: str | None, payload: dict[str, Any]) -> None:
        """Publish a raw action payload (Wire Protocol v1, section 3.3)."""
        if self._redis is None:
            raise RuntimeError("ResrApp is not running; call 'await app.run()' first")
        body: dict[str, Any] = {"action": action, "payload": payload}
        if uuid is not None:
            body["uuid"] = uuid
        await self._redis.publish(self.actions_channel, msgpack.packb(body, use_bin_type=True))

    async def run_console_command(self, command: str) -> None:
        """Run a command as the server console."""
        await self.send_action("RUN_COMMAND", None, {"command": command, "executor": "CONSOLE"})

    # ------------------------------------------------------------------ run loop

    async def run(self) -> None:
        """Register rules, then receive and dispatch events until cancelled."""
        self._redis = aioredis.from_url(self.redis_uri)
        pubsub = self._redis.pubsub()
        semaphore = asyncio.Semaphore(self._max_concurrency)
        try:
            # Subscribe first so no event published right after the RELOAD is missed.
            await pubsub.subscribe(self.events_channel)

            rules = self.rules
            if rules:
                await self._redis.sadd(self.rules_key, *rules)
            await self._redis.publish(self.rules_sync_channel, "RELOAD")
            log.info("registered %d rule(s) on %s: %s", len(rules), self.rules_key, rules)

            async for message in pubsub.listen():
                if message["type"] != "message":
                    continue
                event = self._decode(message["data"])
                if event is None:
                    continue
                for reg in self._registrations.get(event.event, ()):
                    if reg.matches(event):
                        # Never await handlers here: a slow one must not stall the receive loop.
                        task = asyncio.create_task(self._invoke(semaphore, reg.handler, event))
                        self._tasks.add(task)
                        task.add_done_callback(self._tasks.discard)
        finally:
            for task in self._tasks:
                task.cancel()
            await asyncio.gather(*self._tasks, return_exceptions=True)
            await pubsub.aclose()
            await self._redis.aclose()
            self._redis = None

    def _decode(self, raw: bytes) -> Event | None:
        try:
            body = msgpack.unpackb(raw, raw=False)
            player = body["player"]
            return Event(
                event=body["event"],
                server=body.get("server", self.server_id),
                ts=int(body["ts"]),
                player=Player(self, player["uuid"], player["name"]),
                data=body.get("data") or {},
            )
        except Exception:
            log.warning("dropped malformed event payload (%d bytes)", len(raw), exc_info=True)
            return None

    @staticmethod
    async def _invoke(semaphore: asyncio.Semaphore, handler: Handler, event: Event) -> None:
        async with semaphore:
            try:
                await handler(event)
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("handler %s failed for '%s' event", getattr(handler, "__name__", handler), event.event)
