package kr.zepick.resr.config

import org.bukkit.plugin.java.JavaPlugin

data class ResrConfig(
    val serverId: String,
    val redisUri: String,
) {
    val rulesKey: String get() = "resr:rules:$serverId"
    val rulesSyncChannel: String get() = "resr:rules:sync:$serverId"
    val eventsChannel: String get() = "resr:events:$serverId"
    val actionsChannel: String get() = "resr:actions:$serverId"

    companion object {
        fun load(plugin: JavaPlugin): ResrConfig {
            plugin.saveDefaultConfig()
            plugin.reloadConfig()
            val cfg = plugin.config
            return ResrConfig(
                serverId = cfg.getString("server-id")?.takeIf { it.isNotBlank() } ?: "lobby",
                redisUri = cfg.getString("redis-uri")?.takeIf { it.isNotBlank() } ?: "redis://127.0.0.1:6379",
            )
        }
    }
}
