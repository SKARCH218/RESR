/**
 * Standard RESR test scenario: right-click a diamond block -> latency message + 1 emerald.
 *
 *   npm install && npm run example        (Node.js)
 *   bun install && bun run example:bun    (Bun)
 */
import { ResrApp } from "../src/index.js";

const app = new ResrApp({
  serverId: process.env.RESR_SERVER_ID ?? "lobby",
  redisUri: process.env.RESR_REDIS_URI ?? "redis://127.0.0.1:6379",
});

app.onInteract({ block: "DIAMOND_BLOCK", action: "RIGHT_CLICK_BLOCK" }, async (event) => {
  const latencyMs = event.latencyMs(); // now (epoch ms) - event.ts
  await event.player.sendMessage(
    `<aqua>[JS]</aqua> 클릭 감지! 왕복 전 지연: <yellow>${latencyMs.toFixed(2)}ms`,
  );
  await event.player.giveItem("EMERALD", 1);
});

process.on("SIGINT", () => app.stop());
process.on("SIGTERM", () => app.stop());

await app.run();
