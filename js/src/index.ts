/**
 * RESR-Script-js: implementation of the RESR Wire Protocol v1 (see PLAN.md, section 3).
 *
 *   resr:rules:<sid>       Set of subscription rules (plain UTF-8 strings)
 *   resr:rules:sync:<sid>  Pub/Sub, "RELOAD" tells the plugin to re-read the Set
 *   resr:events:<sid>      Pub/Sub, plugin -> SDK, MessagePack
 *   resr:actions:<sid>     Pub/Sub, SDK -> plugin, MessagePack
 */
import { decode, encode } from "@msgpack/msgpack";
import { Redis } from "ioredis";

export type Handler = (event: ResrEvent) => Promise<void> | void;

export interface ResrAppOptions {
  serverId?: string;
  redisUri?: string;
  /** Maximum number of handlers running at once (default 100). */
  maxConcurrency?: number;
}

/** Which `data` fields a rule's filter segments are compared against, per event type. */
const FILTER_FIELDS: Record<string, readonly string[]> = {
  interact: ["block", "action"],
  block_break: ["block"],
};

/** The player an event is about; its methods publish actions back to the server. */
export class Player {
  constructor(
    private readonly app: ResrApp,
    readonly uuid: string,
    readonly name: string,
  ) {}

  /** Send a chat message (MiniMessage format). */
  sendMessage(message: string): Promise<void> {
    return this.app.sendAction("SEND_MESSAGE", this.uuid, { message });
  }

  /** Show an action bar message (MiniMessage format). */
  sendActionbar(message: string): Promise<void> {
    return this.app.sendAction("SEND_ACTIONBAR", this.uuid, { message });
  }

  /** Show a title; timings are in ticks. */
  sendTitle(title: string, subtitle = "", fadeIn = 10, stay = 70, fadeOut = 20): Promise<void> {
    return this.app.sendAction("SEND_TITLE", this.uuid, {
      title,
      subtitle,
      fade_in: fadeIn,
      stay,
      fade_out: fadeOut,
    });
  }

  /** Give `amount` of a Bukkit Material (e.g. "EMERALD"). */
  giveItem(material: string, amount = 1): Promise<void> {
    return this.app.sendAction("GIVE_ITEM", this.uuid, { material, amount });
  }

  /** Run a command as this player ("PLAYER") or as the console ("CONSOLE"). */
  runCommand(command: string, executor: "PLAYER" | "CONSOLE" = "PLAYER"): Promise<void> {
    return this.app.sendAction("RUN_COMMAND", this.uuid, { command, executor });
  }
}

export class ResrEvent {
  constructor(
    readonly event: string,
    readonly server: string,
    readonly ts: number,
    readonly player: Player,
    readonly data: Record<string, unknown>,
  ) {}

  /** Milliseconds between the plugin stamping the event and now (clock-skew sensitive). */
  latencyMs(): number {
    return performance.timeOrigin + performance.now() - this.ts;
  }
}

interface Registration {
  event: string;
  filters: string[];
  handler: Handler;
}

function matches(reg: Registration, event: ResrEvent): boolean {
  const fields = FILTER_FIELDS[event.event] ?? [];
  return reg.filters.every((expected, i) => {
    if (expected === "*") return true;
    const field = fields[i];
    return field !== undefined && String(event.data[field]) === expected;
  });
}

export class ResrApp {
  readonly serverId: string;
  readonly redisUri: string;
  readonly rulesKey: string;
  readonly rulesSyncChannel: string;
  readonly eventsChannel: string;
  readonly actionsChannel: string;

  private readonly maxConcurrency: number;
  private readonly registrations = new Map<string, Registration[]>();
  private readonly queue: Array<() => void> = [];
  private active = 0;
  private pub?: Redis;
  private sub?: Redis;
  private stopRun?: () => void;

  constructor(options: ResrAppOptions = {}) {
    this.serverId = options.serverId ?? "lobby";
    this.redisUri = options.redisUri ?? "redis://127.0.0.1:6379";
    this.maxConcurrency = options.maxConcurrency ?? 100;
    this.rulesKey = `resr:rules:${this.serverId}`;
    this.rulesSyncChannel = `resr:rules:sync:${this.serverId}`;
    this.eventsChannel = `resr:events:${this.serverId}`;
    this.actionsChannel = `resr:actions:${this.serverId}`;
  }

  // ---------------------------------------------------------------- registration

  /** Register a handler for `<event>:<filter_1>:<filter_2>` (`*` is a wildcard). */
  on(event: string, filters: string[], handler: Handler): this {
    const list = this.registrations.get(event) ?? [];
    list.push({ event, filters, handler });
    this.registrations.set(event, list);
    return this;
  }

  onInteract(filter: { block?: string; action?: string }, handler: Handler): this {
    return this.on("interact", [filter.block ?? "*", filter.action ?? "*"], handler);
  }

  onBlockBreak(filter: { block?: string }, handler: Handler): this {
    return this.on("block_break", [filter.block ?? "*"], handler);
  }

  onChat(handler: Handler): this {
    return this.on("chat", ["*"], handler);
  }

  onJoin(handler: Handler): this {
    return this.on("join", ["*"], handler);
  }

  onQuit(handler: Handler): this {
    return this.on("quit", ["*"], handler);
  }

  get rules(): string[] {
    const rules = new Set<string>();
    for (const list of this.registrations.values()) {
      for (const reg of list) rules.add([reg.event, ...reg.filters].join(":"));
    }
    return [...rules].sort();
  }

  // ---------------------------------------------------------------- actions

  /** Publish a raw action payload (Wire Protocol v1, section 3.3). */
  async sendAction(action: string, uuid: string | null, payload: Record<string, unknown>): Promise<void> {
    if (!this.pub) throw new Error("ResrApp is not running; call app.run() first");
    const body: Record<string, unknown> = { action, payload };
    if (uuid !== null) body.uuid = uuid;
    const packed = encode(body);
    await this.pub.publish(this.actionsChannel, Buffer.from(packed.buffer, packed.byteOffset, packed.byteLength));
  }

  /** Send a chat message (MiniMessage format) to everyone on the server. */
  broadcast(message: string): Promise<void> {
    return this.sendAction("BROADCAST_MESSAGE", "*", { message });
  }

  /** Run a command as the server console. */
  runConsoleCommand(command: string): Promise<void> {
    return this.sendAction("RUN_COMMAND", null, { command, executor: "CONSOLE" });
  }

  // ---------------------------------------------------------------- run loop

  /** Register rules, then receive and dispatch events until `stop()` is called. */
  async run(): Promise<void> {
    // A connection in subscriber mode cannot issue commands, hence two clients.
    const pub = (this.pub = new Redis(this.redisUri));
    const sub = (this.sub = new Redis(this.redisUri));
    pub.on("error", (err: Error) => console.error("[resr] redis error:", err.message));
    sub.on("error", (err: Error) => console.error("[resr] redis error:", err.message));

    try {
      sub.on("messageBuffer", (_channel: Buffer, message: Buffer) => this.dispatch(message));
      // Subscribe first so no event published right after the RELOAD is missed.
      await sub.subscribe(this.eventsChannel);

      const rules = this.rules;
      if (rules.length > 0) await pub.sadd(this.rulesKey, ...rules);
      await pub.publish(this.rulesSyncChannel, "RELOAD");
      console.log(`[resr] registered ${rules.length} rule(s) on ${this.rulesKey}: ${rules.join(", ")}`);

      await new Promise<void>((resolve) => {
        this.stopRun = resolve;
      });
    } finally {
      sub.disconnect();
      pub.disconnect();
      this.pub = this.sub = this.stopRun = undefined;
    }
  }

  /** Makes a pending `run()` resolve and closes both connections. */
  stop(): void {
    this.stopRun?.();
  }

  private dispatch(raw: Buffer): void {
    let event: ResrEvent;
    try {
      const body = decode(raw) as Record<string, any>;
      event = new ResrEvent(
        body.event,
        body.server ?? this.serverId,
        Number(body.ts),
        new Player(this, body.player.uuid, body.player.name),
        body.data ?? {},
      );
    } catch (err) {
      console.warn(`[resr] dropped malformed event payload (${raw.length} bytes):`, err);
      return;
    }
    for (const reg of this.registrations.get(event.event) ?? []) {
      // Handlers are never awaited here: a slow one must not stall the receive path.
      if (matches(reg, event)) this.schedule(reg.handler, event);
    }
  }

  private schedule(handler: Handler, event: ResrEvent): void {
    const start = () => {
      this.active++;
      Promise.resolve()
        .then(() => handler(event))
        .catch((err) => console.error(`[resr] handler failed for '${event.event}' event:`, err))
        .finally(() => {
          this.active--;
          this.queue.shift()?.();
        });
    };
    if (this.active < this.maxConcurrency) start();
    else this.queue.push(start);
  }
}
