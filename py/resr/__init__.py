"""RESR-Script-py: plain-Python SDK for the RESR (Redis Event Send & Receive) Paper bridge.

No ``async``/``await`` needed. ``Server("lobby")`` starts a background daemon thread that
owns an asyncio loop and the Redis connections; your main thread stays free for
``while True``, ``time.sleep()``, ``input()``, Flask, ... Handlers are ordinary ``def``
functions executed on a thread pool, so blocking inside one never stalls event reception.
Actions (``broadcast``, ``player.msg``, ...) return immediately: they are handed to the
background thread's publish queue and sent in call order.

The recommended way to scale is one ``.py`` file per feature, each run as its own process
against the same server id; their rules merge in Redis automatically.

    from resr import Server

    lobby = Server("lobby")

    @lobby.on_interact(block="DIAMOND_BLOCK", action="RIGHT_CLICK_BLOCK")
    def handle(e):
        e.player.msg(f"clicked! {e.latency}ms")

    lobby.join()

Wire Protocol v1 (see PLAN.md, section 3):

* ``resr:rules:<sid>``       Set of subscription rules (plain UTF-8 strings)
* ``resr:rules:sync:<sid>``  Pub/Sub, ``"RELOAD"`` tells the plugin to re-read the Set
* ``resr:events:<sid>``      Pub/Sub, plugin -> SDK, MessagePack
* ``resr:actions:<sid>``     Pub/Sub, SDK -> plugin, MessagePack
"""

from __future__ import annotations

import asyncio
import atexit
import inspect
import logging
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable

import msgpack
import redis.asyncio as aioredis

__all__ = ["Server", "Player", "Event"]
__version__ = "0.3.0"

log = logging.getLogger("resr")

Handler = Callable[["Event"], Any]

# Which ``data`` fields a rule's filter segments are compared against, per event type.
_FILTER_FIELDS: dict[str, tuple[str, ...]] = {
    "interact": ("block", "action"),
    "block_break": ("block",),
}

_RECONNECT_DELAY = 1.0


class Player:
    """The player an event is about; its methods send actions back to the server."""

    __slots__ = ("uuid", "name", "_server")

    def __init__(self, server: "Server", uuid: str, name: str) -> None:
        self.uuid = uuid
        self.name = name
        self._server = server

    def __repr__(self) -> str:
        return f"Player(name={self.name!r}, uuid={self.uuid!r})"

    def msg(self, message: str) -> None:
        """Send a chat message (MiniMessage format)."""
        self._server.send_action("SEND_MESSAGE", self.uuid, {"message": message})

    def actionbar(self, message: str) -> None:
        """Show an action bar message (MiniMessage format)."""
        self._server.send_action("SEND_ACTIONBAR", self.uuid, {"message": message})

    def title(self, title: str, subtitle: str = "", fade_in: int = 10, stay: int = 70, fade_out: int = 20) -> None:
        """Show a title; timings are in ticks."""
        self._server.send_action(
            "SEND_TITLE",
            self.uuid,
            {"title": title, "subtitle": subtitle, "fade_in": fade_in, "stay": stay, "fade_out": fade_out},
        )

    def give(self, material: str, amount: int = 1) -> None:
        """Give ``amount`` of a Bukkit ``Material`` (e.g. ``"EMERALD"``)."""
        self._server.send_action("GIVE_ITEM", self.uuid, {"material": material, "amount": amount})

    def run(self, command: str, executor: str = "PLAYER") -> None:
        """Run a command as this player (``"PLAYER"``) or as the console (``"CONSOLE"``)."""
        self._server.send_action("RUN_COMMAND", self.uuid, {"command": command, "executor": executor})


class Event:
    """A decoded event. ``data`` fields are also readable as attributes (``e.block``)."""

    __slots__ = ("event", "server", "ts", "player", "data", "_received_ms")

    def __init__(self, event: str, server: str, ts: int, player: Player, data: dict[str, Any]) -> None:
        self.event = event
        self.server = server
        self.ts = ts
        self.player = player
        self.data = data
        self._received_ms = time.time() * 1000.0

    def __getattr__(self, name: str) -> Any:
        try:
            return self.data[name]
        except KeyError:
            raise AttributeError(f"'{self.event}' event has no field {name!r}") from None

    def __repr__(self) -> str:
        return f"Event({self.event!r}, player={self.player.name!r}, data={self.data!r})"

    @property
    def latency(self) -> float:
        """Milliseconds from the plugin stamping the event to this SDK receiving it.

        ``ts`` has 1 ms resolution and the value includes any clock skew between hosts.
        """
        return round(self._received_ms - self.ts, 2)


class _Registration:
    __slots__ = ("event", "filters", "handler")

    def __init__(self, event: str, filters: tuple[str, ...], handler: Handler) -> None:
        self.event = event
        self.filters = filters
        self.handler = handler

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


class Server:
    """Connection to one RESR-enabled Paper server.

    Creating it connects immediately (raising if Redis is unreachable) and keeps running in
    a daemon thread until the process exits or :meth:`close` is called.
    """

    def __init__(
        self,
        server_id: str = "lobby",
        redis_uri: str = "redis://127.0.0.1:6379",
        *,
        max_workers: int = 100,
        connect_timeout: float = 5.0,
    ) -> None:
        self.server_id = server_id
        self.redis_uri = redis_uri
        self._rules_key = f"resr:rules:{server_id}"
        self._rules_sync_channel = f"resr:rules:sync:{server_id}"
        self._events_channel = f"resr:events:{server_id}"
        self._actions_channel = f"resr:actions:{server_id}"

        self._registrations: dict[str, list[_Registration]] = {}
        self._lock = threading.Lock()
        self._executor = ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix="resr-handler")
        self._loop = asyncio.new_event_loop()
        self._redis: aioredis.Redis | None = None
        self._main_task: asyncio.Task[None] | None = None
        self._outbox: asyncio.Queue[tuple[str, bytes]] = asyncio.Queue()
        self._pending = 0  # actions queued but not yet published
        self._idle = threading.Condition()
        self._ready = threading.Event()
        self._closed = threading.Event()
        self._startup_error: BaseException | None = None

        self._thread = threading.Thread(target=self._thread_main, name=f"resr-{server_id}", daemon=True)
        self._thread.start()
        if not self._ready.wait(connect_timeout + 1.0):
            self.close()
            raise TimeoutError(f"timed out connecting to Redis at {redis_uri}")
        if self._startup_error is not None:
            self.close()
            raise ConnectionError(f"could not connect to Redis at {redis_uri}: {self._startup_error}")
        # Actions are fire-and-forget, so give queued ones a moment to leave at interpreter exit.
        atexit.register(self.flush, 2.0)

    # ------------------------------------------------------------------ registration

    def on(self, event: str, *filters: str) -> Callable[[Handler], Handler]:
        """Register a handler for ``<event>:<filter_1>:<filter_2>`` (``*`` is a wildcard).

        Handlers are plain functions and may block. Can be used at any time, also after
        events started flowing.
        """

        def decorator(handler: Handler) -> Handler:
            reg = _Registration(event, tuple(filters), handler)
            with self._lock:
                self._registrations.setdefault(event, []).append(reg)
            self._call(self._register_rules([reg.rule]))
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
        with self._lock:
            return sorted({reg.rule for regs in self._registrations.values() for reg in regs})

    # ------------------------------------------------------------------ actions

    def broadcast(self, message: str) -> None:
        """Send a chat message (MiniMessage format) to everyone on the server."""
        self.send_action("BROADCAST_MESSAGE", "*", {"message": message})

    def command(self, command: str) -> None:
        """Run a command as the server console."""
        self.send_action("RUN_COMMAND", None, {"command": command, "executor": "CONSOLE"})

    def send_action(self, action: str, uuid: str | None, payload: dict[str, Any]) -> None:
        """Queue a raw action payload (Wire Protocol v1, section 3.3) and return immediately.

        Actions are published by the background thread in the order they were queued.
        """
        if self._closed.is_set():
            raise RuntimeError("Server is closed")
        body: dict[str, Any] = {"action": action, "payload": payload}
        if uuid is not None:
            body["uuid"] = uuid
        item = (self._actions_channel, msgpack.packb(body, use_bin_type=True))
        with self._idle:
            self._pending += 1
        try:
            self._loop.call_soon_threadsafe(self._outbox.put_nowait, item)
        except RuntimeError:  # loop already closed
            self._done_one()
            raise RuntimeError("Server is closed") from None

    def flush(self, timeout: float | None = None) -> bool:
        """Wait until every queued action was published. Returns False on timeout."""
        if threading.current_thread() is self._thread:
            return self._pending == 0
        with self._idle:
            return self._idle.wait_for(lambda: self._pending == 0 or self._closed.is_set(), timeout)

    # ------------------------------------------------------------------ lifecycle

    def join(self) -> None:
        """Block the calling thread until :meth:`close` is called (Ctrl+C returns quietly)."""
        try:
            while not self._closed.wait(0.5):
                pass
        except KeyboardInterrupt:
            self.close()

    wait = join

    def close(self) -> None:
        """Publish what is still queued, then stop the background thread."""
        if self._closed.is_set():
            return
        self.flush(2.0)
        self._closed.set()
        with self._idle:
            self._idle.notify_all()
        if self._thread.is_alive():
            self._loop.call_soon_threadsafe(lambda: self._main_task and self._main_task.cancel())
            if threading.current_thread() is not self._thread:
                self._thread.join(timeout=3.0)
        self._executor.shutdown(wait=False, cancel_futures=True)

    def __enter__(self) -> "Server":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    # ------------------------------------------------------------------ internals

    def _call(self, coro: Any) -> None:
        """Run ``coro`` on the background loop and wait for it (used for rule registration)."""
        if self._closed.is_set():
            coro.close()
            raise RuntimeError("Server is closed")
        if threading.current_thread() is self._thread:  # called from an async handler
            self._loop.create_task(coro)
            return
        asyncio.run_coroutine_threadsafe(coro, self._loop).result(timeout=10.0)

    def _done_one(self) -> None:
        with self._idle:
            self._pending -= 1
            if self._pending == 0:
                self._idle.notify_all()

    async def _publisher(self) -> None:
        """Single consumer of the outbox: keeps actions in call order."""
        assert self._redis is not None
        while True:
            channel, body = await self._outbox.get()
            try:
                await self._redis.publish(channel, body)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - actions are not retried
                log.warning("dropped an action, Redis publish failed: %s", exc)
            finally:
                self._done_one()

    async def _register_rules(self, rules: list[str]) -> None:
        assert self._redis is not None
        if rules:
            await self._redis.sadd(self._rules_key, *rules)
        await self._redis.publish(self._rules_sync_channel, "RELOAD")

    def _thread_main(self) -> None:
        asyncio.set_event_loop(self._loop)
        self._main_task = self._loop.create_task(self._main())
        try:
            self._loop.run_until_complete(self._main_task)
        except asyncio.CancelledError:
            pass
        except BaseException as exc:  # noqa: BLE001 - surfaced to the constructor
            self._startup_error = exc
        finally:
            self._ready.set()
            self._closed.set()
            with self._idle:
                self._idle.notify_all()
            self._loop.close()

    async def _main(self) -> None:
        self._redis = aioredis.from_url(self.redis_uri)
        try:
            await self._redis.ping()  # fail fast: the constructor reports this error
            publisher = self._loop.create_task(self._publisher())
            first = True
            while True:
                pubsub = self._redis.pubsub()
                try:
                    # Subscribe first so no event published right after the RELOAD is missed.
                    await pubsub.subscribe(self._events_channel)
                    await self._register_rules(self.rules)
                    if first:
                        first = False
                        self._ready.set()
                    else:
                        log.info("reconnected to %s", self.redis_uri)
                    async for message in pubsub.listen():
                        if message["type"] == "message":
                            self._dispatch(message["data"])
                except (aioredis.ConnectionError, aioredis.TimeoutError, OSError) as exc:
                    if first:
                        raise
                    log.warning("Redis connection lost (%s); retrying in %.0fs", exc, _RECONNECT_DELAY)
                    await asyncio.sleep(_RECONNECT_DELAY)
                finally:
                    try:
                        await pubsub.aclose()
                    except Exception:  # noqa: BLE001 - already disconnected
                        pass
        finally:
            if "publisher" in locals():
                publisher.cancel()
            await self._redis.aclose()

    def _dispatch(self, raw: bytes) -> None:
        try:
            body = msgpack.unpackb(raw, raw=False)
            player = body["player"]
            event = Event(
                event=body["event"],
                server=body.get("server", self.server_id),
                ts=int(body["ts"]),
                player=Player(self, player["uuid"], player["name"]),
                data=body.get("data") or {},
            )
        except Exception:  # noqa: BLE001
            log.warning("dropped malformed event payload (%d bytes)", len(raw), exc_info=True)
            return
        with self._lock:
            regs = [reg for reg in self._registrations.get(event.event, ()) if reg.matches(event)]
        for reg in regs:
            # Never run handlers on the loop thread: a slow one must not stall reception.
            if inspect.iscoroutinefunction(reg.handler):
                self._loop.create_task(self._run_async(reg.handler, event))
            else:
                self._loop.run_in_executor(self._executor, self._run_sync, reg.handler, event)

    @staticmethod
    def _run_sync(handler: Handler, event: Event) -> None:
        try:
            handler(event)
        except Exception:  # noqa: BLE001
            log.exception("handler %s failed for '%s' event", getattr(handler, "__name__", handler), event.event)

    @staticmethod
    async def _run_async(handler: Handler, event: Event) -> None:
        try:
            await handler(event)
        except Exception:  # noqa: BLE001
            log.exception("handler %s failed for '%s' event", getattr(handler, "__name__", handler), event.event)
