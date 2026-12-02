package kr.zepick.resr.examples

import kotlinx.coroutines.runBlocking
import kr.zepick.resr.script.ResrApp

/**
 * Standard RESR test scenario: right-click a diamond block -> latency message + 1 emerald.
 *
 *     ./gradlew run
 */
fun main() = runBlocking {
    val app = ResrApp(
        serverId = System.getenv("RESR_SERVER_ID") ?: "lobby",
        redisUri = System.getenv("RESR_REDIS_URI") ?: "redis://127.0.0.1:6379",
    )

    app.onInteract(block = "DIAMOND_BLOCK", action = "RIGHT_CLICK_BLOCK") { event ->
        val latencyMs = event.latencyMs() // now (epoch ms) - event.ts
        event.player.sendMessage(
            "<aqua>[Kotlin]</aqua> 클릭 감지! 왕복 전 지연: <yellow>${"%.2f".format(latencyMs)}ms",
        )
        event.player.giveItem("EMERALD", 1)
    }

    app.run()
}
