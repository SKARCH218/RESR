from __future__ import annotations

import threading

import pytest

import resr
from conftest import wait_for


def test_registration_adds_rule_and_requests_reload(server, plugin):
    @server.on_interact(block="DIAMOND_BLOCK", action="RIGHT_CLICK_BLOCK")
    def _(e): ...

    # Registration is synchronous: once the decorator returned the rule is in Redis.
    assert "interact:DIAMOND_BLOCK:RIGHT_CLICK_BLOCK" in plugin.rules()
    plugin.pump(0.5)
    assert plugin.reloads >= 1


@pytest.mark.parametrize(
    "register, expected",
    [
        (lambda s: s.on_interact(block="DIAMOND_BLOCK"), "interact:DIAMOND_BLOCK:*"),
        (lambda s: s.on_interact(), "interact:*:*"),
        (lambda s: s.on_block_break(block="STONE"), "block_break:STONE"),
        (lambda s: s.on_chat(), "chat:*"),
        (lambda s: s.on_join(), "join:*"),
        (lambda s: s.on_quit(), "quit:*"),
    ],
)
def test_rule_strings(server, plugin, register, expected):
    register(server)(lambda e: None)
    assert expected in plugin.rules()
    assert expected in server.rules


def test_handler_receives_event_fields(server, plugin):
    got = []

    @server.on_interact(block="DIAMOND_BLOCK")
    def _(e):
        got.append(e)

    uid = plugin.event("interact", {"block": "DIAMOND_BLOCK", "action": "RIGHT_CLICK_BLOCK", "x": 1, "y": 2, "z": 3})
    assert wait_for(lambda: got)
    e = got[0]
    assert e.event == "interact"
    assert e.player.uuid == uid and e.player.name == "Tester"
    assert (e.block, e.action, e.x) == ("DIAMOND_BLOCK", "RIGHT_CLICK_BLOCK", 1)
    assert isinstance(e.latency, float) and e.latency < 1000
    with pytest.raises(AttributeError):
        e.nope


def test_filters_are_reapplied_on_the_sdk_side(server, plugin):
    got = []
    server.on_interact(block="DIAMOND_BLOCK", action="RIGHT_CLICK_BLOCK")(lambda e: got.append(e.block))
    plugin.event("interact", {"block": "GOLD_BLOCK", "action": "RIGHT_CLICK_BLOCK"})
    plugin.event("interact", {"block": "DIAMOND_BLOCK", "action": "LEFT_CLICK_BLOCK"})
    plugin.event("interact", {"block": "DIAMOND_BLOCK", "action": "RIGHT_CLICK_BLOCK"})
    assert wait_for(lambda: len(got) >= 1)
    server.flush()
    assert got == ["DIAMOND_BLOCK"]


def test_wildcard_and_event_type_routing(server, plugin):
    seen = []
    server.on_interact()(lambda e: seen.append(("interact", e.block)))
    server.on_join()(lambda e: seen.append(("join", None)))
    plugin.event("interact", {"block": "ANYTHING", "action": "LEFT_CLICK_BLOCK"})
    plugin.event("join")
    plugin.event("quit")  # nobody subscribed
    assert wait_for(lambda: len(seen) >= 2)
    assert sorted(seen, key=str) == [("interact", "ANYTHING"), ("join", None)]


def test_two_handlers_for_one_event_both_run(server, plugin):
    hits = []
    server.on_chat()(lambda e: hits.append("a"))
    server.on_chat()(lambda e: hits.append("b"))
    plugin.event("chat", {"message": "hi"})
    assert wait_for(lambda: len(hits) == 2)
    assert sorted(hits) == ["a", "b"]


def test_actions_have_wire_format_and_keep_call_order(server, plugin):
    uid = "00000000-0000-0000-0000-000000000001"
    p = resr.Player(server, uid, "Tester")
    p.msg("<green>hi")
    p.actionbar("bar")
    p.title("T", "S", 1, 2, 3)
    p.give("EMERALD", 5)
    p.run("say x", "CONSOLE")
    server.broadcast("all")
    server.command("stop")
    assert server.flush(3.0)
    actions = plugin.pump(2.0, expect=7)

    assert [a["action"] for a in actions] == [
        "SEND_MESSAGE", "SEND_ACTIONBAR", "SEND_TITLE", "GIVE_ITEM", "RUN_COMMAND", "BROADCAST_MESSAGE", "RUN_COMMAND",
    ]
    assert actions[0] == {"action": "SEND_MESSAGE", "uuid": uid, "payload": {"message": "<green>hi"}}
    assert actions[2]["payload"] == {"title": "T", "subtitle": "S", "fade_in": 1, "stay": 2, "fade_out": 3}
    assert actions[3]["payload"] == {"material": "EMERALD", "amount": 5}
    assert actions[4]["payload"] == {"command": "say x", "executor": "CONSOLE"}
    assert actions[5]["uuid"] == "*"
    assert "uuid" not in actions[6]  # console commands carry no target player
    assert actions[6]["payload"] == {"command": "stop", "executor": "CONSOLE"}


def test_player_run_defaults_to_player_executor(server, plugin):
    resr.Player(server, "u", "n").run("spawn")
    server.flush(3.0)
    assert plugin.pump(1.0, expect=1)[0]["payload"] == {"command": "spawn", "executor": "PLAYER"}


def test_handler_can_reply_to_the_event_player(server, plugin):
    @server.on_chat()
    def _(e):
        e.player.msg("pong")

    uid = plugin.event("chat", {"message": "ping"})
    actions = plugin.pump(2.0, expect=1)
    assert actions and actions[0]["uuid"] == uid and actions[0]["payload"]["message"] == "pong"


def test_async_handler_is_supported(server, plugin):
    got = []

    @server.on_chat()
    async def _(e):
        got.append(e.message)

    plugin.event("chat", {"message": "async"})
    assert wait_for(lambda: got == ["async"])


def test_failing_handler_does_not_stop_event_delivery(server, plugin):
    seen = []

    @server.on_chat()
    def _(e):
        seen.append(e.message)
        if e.message == "boom":
            raise RuntimeError("boom")

    plugin.event("chat", {"message": "boom"})
    plugin.event("chat", {"message": "after"})
    assert wait_for(lambda: seen == ["boom", "after"] or seen == ["after", "boom"])


def test_slow_handler_does_not_block_other_events(server, plugin):
    gate = threading.Event()
    done = []

    @server.on_chat()
    def _(e):
        if e.message == "slow":
            gate.wait(5)
        done.append(e.message)

    plugin.event("chat", {"message": "slow"})
    plugin.event("chat", {"message": "fast"})
    assert wait_for(lambda: "fast" in done)
    assert "slow" not in done
    gate.set()
    assert wait_for(lambda: "slow" in done)


def test_malformed_payload_is_dropped(server, plugin):
    got = []
    server.on_chat()(lambda e: got.append(e.message))
    plugin.r.publish(f"resr:events:{plugin.sid}", b"\xc1not-msgpack")
    plugin.event("chat", {"message": "ok"})
    assert wait_for(lambda: got == ["ok"])


def test_rules_added_after_start_are_registered_and_receive_events(server, plugin):
    got = []
    server.on_chat()(lambda e: got.append(1))
    plugin.event("chat", {"message": "1"})
    assert wait_for(lambda: got)
    server.on_join()(lambda e: got.append(2))
    assert "join:*" in plugin.rules()
    plugin.event("join")
    assert wait_for(lambda: 2 in got)


def test_registering_still_works_after_rules_key_was_deleted(server, plugin):
    server.on_chat()(lambda e: None)
    assert plugin.rules() == {"chat:*"}
    plugin.r.delete(f"resr:rules:{plugin.sid}")  # e.g. Redis restarted without persistence
    # Registering another rule must not depend on the deleted state.
    server.on_join()(lambda e: None)
    assert "join:*" in plugin.rules()


def test_close_is_idempotent_and_blocks_new_actions(redis_uri, sid):
    s = resr.Server(sid, redis_uri)
    s.close()
    s.close()
    with pytest.raises(RuntimeError):
        s.broadcast("late")


def test_context_manager_closes(redis_uri, sid):
    with resr.Server(sid, redis_uri) as s:
        s.broadcast("x")
    with pytest.raises(RuntimeError):
        s.broadcast("y")


def test_unreachable_redis_raises_connection_error():
    with pytest.raises((ConnectionError, TimeoutError)):
        resr.Server("nope", "redis://127.0.0.1:1", connect_timeout=1.0)
