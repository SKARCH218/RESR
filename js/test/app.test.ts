import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { beforeEach, afterEach, describe, it } from "node:test";
import { decode, encode } from "@msgpack/msgpack";
import { Redis } from "ioredis";
import { ResrApp } from "../src/index.js";

const URI = process.env.RESR_REDIS_URI ?? "redis://127.0.0.1:6379";

const redisUp = await (async () => {
  const probe = new Redis(URI, { lazyConnect: true, retryStrategy: () => null, maxRetriesPerRequest: 0 });
  probe.on("error", () => {});
  try {
    await probe.connect();
    return true;
  } catch {
    return false;
  } finally {
    probe.disconnect();
  }
})();

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
async function waitFor(pred: () => boolean, ms = 3000): Promise<boolean> {
  const end = Date.now() + ms;
  while (Date.now() < end) {
    if (pred()) return true;
    await sleep(20);
  }
  return pred();
}

/** Plays the Paper side: publishes events and records actions. */
class FakePlugin {
  readonly pub = new Redis(URI);
  readonly sub = new Redis(URI);
  readonly actions: any[] = [];
  reloads = 0;
  constructor(readonly sid: string) {}

  async start() {
    this.sub.on("messageBuffer", (ch: Buffer, msg: Buffer) => {
      if (ch.toString() === `resr:rules:sync:${this.sid}`) this.reloads++;
      else this.actions.push(decode(msg));
    });
    await this.sub.subscribe(`resr:actions:${this.sid}`, `resr:rules:sync:${this.sid}`);
  }
  rules() {
    return this.pub.smembers(`resr:rules:${this.sid}`);
  }
  async event(name: string, data: Record<string, unknown> = {}, player = randomUUID()) {
    const body = { event: name, server: this.sid, ts: Date.now(), player: { uuid: player, name: "Tester" }, data };
    const packed = encode(body);
    await this.pub.publish(`resr:events:${this.sid}`, Buffer.from(packed));
    return player;
  }
  async stop() {
    await this.pub.del(`resr:rules:${this.sid}`);
    this.pub.disconnect();
    this.sub.disconnect();
  }
}

describe("ResrApp (needs Redis)", { skip: redisUp ? false : "no Redis available" }, () => {
  let sid: string;
  let plugin: FakePlugin;
  let app: ResrApp;
  let running: Promise<void>;

  beforeEach(async () => {
    sid = `test-${randomUUID().slice(0, 8)}`;
    plugin = new FakePlugin(sid);
    await plugin.start();
    app = new ResrApp({ serverId: sid, redisUri: URI });
  });
  afterEach(async () => {
    app.stop();
    await running?.catch(() => {});
    await plugin.stop();
  });

  async function start() {
    running = app.run();
    assert.ok(await waitFor(() => plugin.reloads > 0), "plugin never saw RELOAD");
  }

  it("registers rules (SADD) and publishes RELOAD", async () => {
    app.onInteract({ block: "DIAMOND_BLOCK", action: "RIGHT_CLICK_BLOCK" }, () => {});
    app.onChat(() => {});
    await start();
    assert.deepEqual((await plugin.rules()).sort(), ["chat:*", "interact:DIAMOND_BLOCK:RIGHT_CLICK_BLOCK"]);
  });

  it("builds rule strings with wildcards for omitted filters", () => {
    app = new ResrApp({ serverId: "x" });
    app.onInteract({ block: "A" }, () => {});
    app.onInteract({}, () => {});
    app.onBlockBreak({ block: "STONE" }, () => {});
    app.onJoin(() => {});
    app.onQuit(() => {});
    assert.deepEqual(app.rules, ["block_break:STONE", "interact:*:*", "interact:A:*", "join:*", "quit:*"]);
  });

  it("delivers decoded events with data and latency", async () => {
    const got: any[] = [];
    app.onInteract({ block: "DIAMOND_BLOCK" }, (e) => void got.push(e));
    await start();
    const uid = await plugin.event("interact", { block: "DIAMOND_BLOCK", action: "RIGHT_CLICK_BLOCK", x: 1 });
    assert.ok(await waitFor(() => got.length === 1));
    assert.equal(got[0].player.uuid, uid);
    assert.equal(got[0].data.x, 1);
    assert.ok(got[0].latencyMs() < 1000);
  });

  it("re-applies filters on the SDK side", async () => {
    const got: string[] = [];
    app.onInteract({ block: "DIAMOND_BLOCK", action: "RIGHT_CLICK_BLOCK" }, (e) => void got.push(String(e.data.block)));
    await start();
    await plugin.event("interact", { block: "GOLD_BLOCK", action: "RIGHT_CLICK_BLOCK" });
    await plugin.event("interact", { block: "DIAMOND_BLOCK", action: "LEFT_CLICK_BLOCK" });
    await plugin.event("interact", { block: "DIAMOND_BLOCK", action: "RIGHT_CLICK_BLOCK" });
    assert.ok(await waitFor(() => got.length >= 1));
    await sleep(150);
    assert.deepEqual(got, ["DIAMOND_BLOCK"]);
  });

  it("sends actions in the wire format", async () => {
    await start();
    const uid = "00000000-0000-0000-0000-000000000001";
    const { Player } = await import("../src/index.js");
    const p = new Player(app, uid, "Tester");
    await p.sendMessage("hi");
    await p.sendActionbar("bar");
    await p.sendTitle("T", "S", 1, 2, 3);
    await p.giveItem("EMERALD", 5);
    await p.runCommand("spawn");
    await app.broadcast("all");
    await app.runConsoleCommand("stop");
    assert.ok(await waitFor(() => plugin.actions.length === 7));
    assert.deepEqual(
      plugin.actions.map((a) => a.action),
      ["SEND_MESSAGE", "SEND_ACTIONBAR", "SEND_TITLE", "GIVE_ITEM", "RUN_COMMAND", "BROADCAST_MESSAGE", "RUN_COMMAND"],
    );
    assert.deepEqual(plugin.actions[0], { action: "SEND_MESSAGE", uuid: uid, payload: { message: "hi" } });
    assert.deepEqual(plugin.actions[2].payload, { title: "T", subtitle: "S", fade_in: 1, stay: 2, fade_out: 3 });
    assert.deepEqual(plugin.actions[3].payload, { material: "EMERALD", amount: 5 });
    assert.deepEqual(plugin.actions[4].payload, { command: "spawn", executor: "PLAYER" });
    assert.equal(plugin.actions[5].uuid, "*");
    assert.equal("uuid" in plugin.actions[6], false);
    assert.deepEqual(plugin.actions[6].payload, { command: "stop", executor: "CONSOLE" });
  });

  it("lets a handler reply to the event's player", async () => {
    app.onChat(async (e) => {
      await e.player.sendMessage("pong");
    });
    await start();
    const uid = await plugin.event("chat", { message: "ping" });
    assert.ok(await waitFor(() => plugin.actions.length === 1));
    assert.equal(plugin.actions[0].uuid, uid);
  });

  it("keeps working after a handler throws", async () => {
    const seen: string[] = [];
    app.onChat((e) => {
      seen.push(String(e.data.message));
      if (e.data.message === "boom") throw new Error("boom");
    });
    await start();
    await plugin.event("chat", { message: "boom" });
    await plugin.event("chat", { message: "after" });
    assert.ok(await waitFor(() => seen.length === 2));
  });

  it("does not let a slow handler block other events", async () => {
    let release!: () => void;
    const gate = new Promise<void>((r) => (release = r));
    const done: string[] = [];
    app.onChat(async (e) => {
      if (e.data.message === "slow") await gate;
      done.push(String(e.data.message));
    });
    await start();
    await plugin.event("chat", { message: "slow" });
    await plugin.event("chat", { message: "fast" });
    assert.ok(await waitFor(() => done.includes("fast")));
    assert.ok(!done.includes("slow"));
    release();
    assert.ok(await waitFor(() => done.includes("slow")));
  });

  it("honours maxConcurrency", async () => {
    app = new ResrApp({ serverId: sid, redisUri: URI, maxConcurrency: 1 });
    let active = 0;
    let peak = 0;
    let finished = 0;
    app.onChat(async () => {
      peak = Math.max(peak, ++active);
      await sleep(30);
      active--;
      finished++;
    });
    await start();
    for (let i = 0; i < 4; i++) await plugin.event("chat", { message: String(i) });
    assert.ok(await waitFor(() => finished === 4));
    assert.equal(peak, 1);
  });

  it("drops malformed payloads without dying", async () => {
    const got: string[] = [];
    app.onChat((e) => void got.push(String(e.data.message)));
    await start();
    await plugin.pub.publish(`resr:events:${sid}`, Buffer.from([0xc1, 0x00]));
    await plugin.event("chat", { message: "ok" });
    assert.ok(await waitFor(() => got.length === 1));
  });

  it("refuses to send before run()", async () => {
    app = new ResrApp({ serverId: "x" });
    await assert.rejects(() => app.broadcast("early"), /not running/);
  });
});
