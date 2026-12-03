"""Shared fixtures: a real Redis plus a tiny fake plugin that plays the Paper side."""

from __future__ import annotations

import os
import time
import uuid

import msgpack
import pytest
import redis

import resr

REDIS_URI = os.environ.get("RESR_REDIS_URI", "redis://127.0.0.1:6379")


@pytest.fixture(scope="session")
def redis_uri() -> str:
    try:
        redis.Redis.from_url(REDIS_URI, socket_connect_timeout=1).ping()
    except redis.RedisError:
        pytest.skip(f"no Redis at {REDIS_URI}")
    return REDIS_URI


class FakePlugin:
    """Publishes events and records every action an SDK sends back."""

    def __init__(self, uri: str, sid: str) -> None:
        self.sid = sid
        self.r = redis.Redis.from_url(uri)
        self.pubsub = self.r.pubsub(ignore_subscribe_messages=True)
        self.pubsub.subscribe(f"resr:actions:{sid}", f"resr:rules:sync:{sid}")
        self.actions: list[dict] = []
        self.reloads = 0

    def rules(self) -> set[str]:
        return {m.decode() for m in self.r.smembers(f"resr:rules:{self.sid}")}

    def event(self, name: str, data: dict | None = None, *, player: str | None = None, ts: int | None = None) -> str:
        player_uuid = player or str(uuid.uuid4())
        body = {
            "event": name,
            "server": self.sid,
            "ts": ts if ts is not None else int(time.time() * 1000),
            "player": {"uuid": player_uuid, "name": "Tester"},
            "data": data or {},
        }
        self.r.publish(f"resr:events:{self.sid}", msgpack.packb(body, use_bin_type=True))
        return player_uuid

    def pump(self, timeout: float = 1.0, *, expect: int | None = None) -> list[dict]:
        """Collect actions until ``expect`` arrived or nothing came for ``timeout`` seconds."""
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if expect is not None and len(self.actions) >= expect:
                break
            message = self.pubsub.get_message(timeout=0.05)
            if not message:
                continue
            if message["channel"].decode().startswith("resr:rules:sync:"):
                self.reloads += 1
            else:
                self.actions.append(msgpack.unpackb(message["data"], raw=False))
                if expect is None:
                    deadline = time.monotonic() + timeout
        return self.actions

    def close(self) -> None:
        self.pubsub.close()
        self.r.delete(f"resr:rules:{self.sid}")
        self.r.close()


@pytest.fixture
def sid() -> str:
    return f"test-{uuid.uuid4().hex[:8]}"


@pytest.fixture
def plugin(redis_uri: str, sid: str):
    p = FakePlugin(redis_uri, sid)
    yield p
    p.close()


@pytest.fixture
def server(redis_uri: str, sid: str, plugin: FakePlugin):
    s = resr.Server(sid, redis_uri)
    yield s
    s.close()


def wait_for(predicate, timeout: float = 3.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.02)
    return False
