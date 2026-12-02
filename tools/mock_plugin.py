#!/usr/bin/env python3
"""Mock RESR-Plugin: conformance check + round-trip benchmark for any SDK, no Minecraft needed.

It plays the Paper side of Wire Protocol v1 against a running SDK ``diamond_test`` example:

1. waits until the SDK registered ``interact:DIAMOND_BLOCK:RIGHT_CLICK_BLOCK`` (SADD + RELOAD),
2. publishes one non-matching event (GOLD_BLOCK) that the SDK must ignore,
3. publishes N diamond-block clicks, each for a unique player uuid,
4. expects exactly one SEND_MESSAGE and one ``GIVE_ITEM EMERALD x1`` per click and reports the
   publish -> action round-trip time.

Usage:
    python tools/mock_plugin.py [--count 200] [--server-id lobby] [--redis-uri redis://127.0.0.1:6379]

Requires: pip install redis msgpack
"""

from __future__ import annotations

import argparse
import asyncio
import statistics
import sys
import time
import uuid

import msgpack
import redis.asyncio as aioredis

RULE = "interact:DIAMOND_BLOCK:RIGHT_CLICK_BLOCK"


def interact_event(server_id: str, player_uuid: str, block: str) -> bytes:
    return msgpack.packb(
        {
            "event": "interact",
            "server": server_id,
            "ts": int(time.time() * 1000),
            "player": {"uuid": player_uuid, "name": "MockPlayer"},
            "data": {
                "block": block,
                "action": "RIGHT_CLICK_BLOCK",
                "world": "world",
                "x": 100,
                "y": 64,
                "z": -200,
            },
        },
        use_bin_type=True,
    )


async def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--server-id", default="lobby")
    parser.add_argument("--redis-uri", default="redis://127.0.0.1:6379")
    parser.add_argument("--count", type=int, default=200, help="number of diamond clicks to publish")
    parser.add_argument("--interval-ms", type=float, default=2.0, help="pause between events")
    parser.add_argument("--wait", type=float, default=30.0, help="seconds to wait for the SDK's rule")
    parser.add_argument("--label", default="sdk", help="name printed in the result line")
    args = parser.parse_args()

    sid = args.server_id
    redis = aioredis.from_url(args.redis_uri)
    pubsub = redis.pubsub()
    await pubsub.subscribe(f"resr:actions:{sid}", f"resr:rules:sync:{sid}")

    # 1. rule registration ---------------------------------------------------------
    got_reload = False
    deadline = time.monotonic() + args.wait
    while time.monotonic() < deadline:
        message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=0.2)
        if message and message["channel"].decode() == f"resr:rules:sync:{sid}":
            got_reload = got_reload or message["data"] == b"RELOAD"
        if await redis.sismember(f"resr:rules:{sid}", RULE):
            # A RELOAD may have been published before we subscribed; give it a moment.
            if got_reload or time.monotonic() > deadline - args.wait + 1.0:
                break
    else:
        print(f"[{args.label}] FAIL: rule {RULE!r} never appeared in resr:rules:{sid}")
        return 1
    await asyncio.sleep(0.3)  # let the SDK finish subscribing to the events channel

    # 2 + 3. publish ---------------------------------------------------------------
    ignored_uuid = str(uuid.uuid4())
    await redis.publish(f"resr:events:{sid}", interact_event(sid, ignored_uuid, "GOLD_BLOCK"))

    sent: dict[str, float] = {}
    messages: dict[str, int] = {}
    gives: dict[str, float] = {}
    errors: list[str] = []

    def on_action(raw: bytes) -> None:
        now = time.perf_counter()
        try:
            action = msgpack.unpackb(raw, raw=False)
            kind, target, payload = action["action"], action["uuid"], action["payload"]
        except Exception as exc:  # noqa: BLE001
            errors.append(f"malformed action payload: {exc!r}")
            return
        if kind == "BROADCAST_MESSAGE":
            return  # another script process sharing this server id (e.g. hello_loop)
        if target not in sent:
            errors.append(f"{kind} for unexpected uuid {target} (ignored event leaked?)")
        elif kind == "SEND_MESSAGE":
            if not isinstance(payload.get("message"), str) or not payload["message"]:
                errors.append("SEND_MESSAGE without payload.message")
            messages[target] = messages.get(target, 0) + 1
        elif kind == "GIVE_ITEM":
            if payload.get("material") != "EMERALD" or payload.get("amount") != 1:
                errors.append(f"GIVE_ITEM with unexpected payload {payload!r}")
            if target in gives:
                errors.append(f"duplicate GIVE_ITEM for {target}")
            gives[target] = now - sent[target]
        else:
            errors.append(f"unexpected action {kind}")

    async def drain(timeout: float) -> None:
        while True:
            message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=timeout)
            if message is None:
                return
            if message["channel"].decode() == f"resr:actions:{sid}":
                on_action(message["data"])

    for _ in range(args.count):
        player_uuid = str(uuid.uuid4())
        sent[player_uuid] = time.perf_counter()
        await redis.publish(f"resr:events:{sid}", interact_event(sid, player_uuid, "DIAMOND_BLOCK"))
        await drain(args.interval_ms / 1000.0)

    deadline = time.monotonic() + 5.0
    while len(gives) < args.count and time.monotonic() < deadline:
        await drain(0.1)
    await drain(0.3)

    await pubsub.aclose()
    await redis.aclose()

    # 4. verdict -------------------------------------------------------------------
    missing = [u for u in sent if u not in gives or messages.get(u) != 1]
    if missing:
        errors.append(f"{len(missing)}/{args.count} clicks did not get exactly one SEND_MESSAGE + GIVE_ITEM")
    if errors:
        print(f"[{args.label}] FAIL")
        for error in sorted(set(errors))[:10]:
            print(f"  - {error}")
        return 1

    rtt = sorted(v * 1000.0 for v in gives.values())
    p = lambda q: rtt[min(len(rtt) - 1, int(len(rtt) * q))]  # noqa: E731
    print(
        f"[{args.label}] OK  n={len(rtt)}  round-trip ms: "
        f"min={rtt[0]:.3f} p50={p(0.50):.3f} p95={p(0.95):.3f} p99={p(0.99):.3f} "
        f"max={rtt[-1]:.3f} mean={statistics.fmean(rtt):.3f}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
