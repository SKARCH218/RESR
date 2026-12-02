package kr.zepick.resr.listener

import io.papermc.paper.event.player.AsyncChatEvent
import kr.zepick.resr.redis.RedisBridge
import net.kyori.adventure.text.serializer.plain.PlainTextComponentSerializer
import org.bukkit.entity.Player
import org.bukkit.event.EventHandler
import org.bukkit.event.EventPriority
import org.bukkit.event.Listener
import org.bukkit.event.block.BlockBreakEvent
import org.bukkit.event.player.PlayerInteractEvent
import org.bukkit.event.player.PlayerJoinEvent
import org.bukkit.event.player.PlayerQuitEvent
import org.bukkit.inventory.EquipmentSlot

/**
 * Push-down filter: every handler bails out before building any payload unless a script
 * registered a matching rule.
 */
class FilteredEventListener(private val bridge: RedisBridge) : Listener {

    @EventHandler(priority = EventPriority.MONITOR, ignoreCancelled = true)
    fun onInteract(event: PlayerInteractEvent) {
        if (!bridge.hasEvent("interact")) return
        // Bukkit fires this once per hand; only report the main hand to avoid duplicates.
        if (event.hand == EquipmentSlot.OFF_HAND) return

        val block = event.clickedBlock
        val blockName = block?.type?.name ?: "AIR"
        val action = event.action.name
        if (!bridge.matches("interact", blockName, action)) return

        val location = block?.location ?: event.player.location
        publish(
            "interact", event.player,
            mapOf(
                "block" to blockName,
                "action" to action,
                "world" to location.world.name,
                "x" to location.blockX,
                "y" to location.blockY,
                "z" to location.blockZ,
            ),
        )
    }

    @EventHandler(priority = EventPriority.MONITOR, ignoreCancelled = true)
    fun onBlockBreak(event: BlockBreakEvent) {
        if (!bridge.hasEvent("block_break")) return
        val block = event.block
        val blockName = block.type.name
        if (!bridge.matches("block_break", blockName)) return

        publish(
            "block_break", event.player,
            mapOf(
                "block" to blockName,
                "world" to block.world.name,
                "x" to block.x,
                "y" to block.y,
                "z" to block.z,
            ),
        )
    }

    /** Fired off the main thread; publishing is thread-safe so no hop is needed. */
    @EventHandler(priority = EventPriority.MONITOR, ignoreCancelled = true)
    fun onChat(event: AsyncChatEvent) {
        if (!bridge.matches("chat")) return
        val message = PlainTextComponentSerializer.plainText().serialize(event.message())
        publish("chat", event.player, mapOf("message" to message))
    }

    @EventHandler(priority = EventPriority.MONITOR, ignoreCancelled = true)
    fun onJoin(event: PlayerJoinEvent) {
        if (!bridge.matches("join")) return
        publish("join", event.player, emptyMap())
    }

    @EventHandler(priority = EventPriority.MONITOR, ignoreCancelled = true)
    fun onQuit(event: PlayerQuitEvent) {
        if (!bridge.matches("quit")) return
        publish("quit", event.player, emptyMap())
    }

    private fun publish(event: String, player: Player, data: Map<String, Any?>) {
        bridge.publishEvent(event, player.uniqueId, player.name, data)
    }
}
