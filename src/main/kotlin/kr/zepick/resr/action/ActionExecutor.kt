package kr.zepick.resr.action

import com.fasterxml.jackson.databind.JsonNode
import net.kyori.adventure.text.minimessage.MiniMessage
import net.kyori.adventure.title.Title
import net.kyori.adventure.util.Ticks
import org.bukkit.Bukkit
import org.bukkit.Material
import org.bukkit.entity.Player
import org.bukkit.inventory.ItemStack
import org.bukkit.plugin.java.JavaPlugin
import java.util.UUID
import java.util.logging.Level

/**
 * Executes action payloads (Wire Protocol v1, section 3.3). [handle] is called on a Redis
 * (Netty) thread; everything touching the Bukkit API is hopped onto the main thread.
 */
class ActionExecutor(private val plugin: JavaPlugin) {
    private val miniMessage = MiniMessage.miniMessage()

    fun handle(root: JsonNode) {
        val action = root.path("action").asText("")
        if (action.isEmpty()) {
            plugin.logger.warning("Dropped action payload without an 'action' field")
            return
        }
        // "*" addresses everyone (BROADCAST_MESSAGE) and is not a player uuid.
        val uuid = root.path("uuid").asText("").takeIf { it.isNotEmpty() && it != "*" }?.let {
            try {
                UUID.fromString(it)
            } catch (_: IllegalArgumentException) {
                plugin.logger.warning("Dropped $action: invalid uuid '$it'")
                return
            }
        }
        val payload = root.path("payload")

        if (!plugin.isEnabled) return
        Bukkit.getScheduler().runTask(plugin, Runnable {
            try {
                execute(action, uuid, payload)
            } catch (e: Exception) {
                plugin.logger.log(Level.WARNING, "Action $action failed", e)
            }
        })
    }

    private fun execute(action: String, uuid: UUID?, payload: JsonNode) {
        // Console commands and broadcasts do not need an online target player.
        if (action == "RUN_COMMAND" && payload.path("executor").asText("CONSOLE").uppercase() != "PLAYER") {
            runCommand(null, payload)
            return
        }

        if (action == "BROADCAST_MESSAGE") {
            Bukkit.broadcast(miniMessage.deserialize(payload.path("message").asText("")))
            return
        }

        val player = uuid?.let(Bukkit::getPlayer) ?: return // offline or missing target: nothing to do

        when (action) {
            "SEND_MESSAGE" -> player.sendMessage(miniMessage.deserialize(payload.path("message").asText("")))
            "SEND_ACTIONBAR" -> player.sendActionBar(miniMessage.deserialize(payload.path("message").asText("")))
            "SEND_TITLE" -> sendTitle(player, payload)
            "GIVE_ITEM" -> giveItem(player, payload)
            "RUN_COMMAND" -> runCommand(player, payload)
            else -> plugin.logger.warning("Unknown action '$action'")
        }
    }

    private fun sendTitle(player: Player, payload: JsonNode) {
        val times = Title.Times.times(
            Ticks.duration(payload.path("fade_in").asLong(10)),
            Ticks.duration(payload.path("stay").asLong(70)),
            Ticks.duration(payload.path("fade_out").asLong(20)),
        )
        player.showTitle(
            Title.title(
                miniMessage.deserialize(payload.path("title").asText("")),
                miniMessage.deserialize(payload.path("subtitle").asText("")),
                times,
            ),
        )
    }

    private fun giveItem(player: Player, payload: JsonNode) {
        val name = payload.path("material").asText("")
        val material = Material.matchMaterial(name)
        if (material == null || !material.isItem) {
            plugin.logger.warning("GIVE_ITEM: unknown material '$name'")
            return
        }
        var remaining = payload.path("amount").asInt(1).coerceIn(1, 36 * 64)
        while (remaining > 0) {
            val size = minOf(remaining, material.maxStackSize)
            remaining -= size
            // Whatever does not fit in the inventory is dropped at the player's feet.
            player.inventory.addItem(ItemStack(material, size)).values.forEach {
                player.world.dropItemNaturally(player.location, it)
            }
        }
    }

    private fun runCommand(player: Player?, payload: JsonNode) {
        val command = payload.path("command").asText("").removePrefix("/")
        if (command.isBlank()) return
        Bukkit.dispatchCommand(player ?: Bukkit.getConsoleSender(), command)
    }
}
