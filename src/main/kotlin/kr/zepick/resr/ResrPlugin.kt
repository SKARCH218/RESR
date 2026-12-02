package kr.zepick.resr

import kr.zepick.resr.action.ActionExecutor
import kr.zepick.resr.config.ResrConfig
import kr.zepick.resr.listener.FilteredEventListener
import kr.zepick.resr.redis.RedisBridge
import org.bukkit.plugin.java.JavaPlugin
import java.util.logging.Level

class ResrPlugin : JavaPlugin() {
    private var bridge: RedisBridge? = null

    override fun onEnable() {
        val config = ResrConfig.load(this)
        val bridge = RedisBridge(config, logger)
        bridge.actionHandler = ActionExecutor(this)::handle

        try {
            bridge.start()
        } catch (e: Exception) {
            logger.log(Level.SEVERE, "Could not connect to Redis at ${config.redisUri}; disabling", e)
            bridge.stop()
            server.pluginManager.disablePlugin(this)
            return
        }
        this.bridge = bridge

        server.pluginManager.registerEvents(FilteredEventListener(bridge), this)

        // Safety net for RELOAD notifications missed while the Pub/Sub link was reconnecting.
        server.scheduler.runTaskTimerAsynchronously(this, Runnable { bridge.reloadRules() }, RESYNC_TICKS, RESYNC_TICKS)

        logger.info("RESR bridge ready (server-id=${config.serverId}, rules=${bridge.rules.size})")
    }

    override fun onDisable() {
        bridge?.stop()
        bridge = null
    }

    private companion object {
        const val RESYNC_TICKS = 20L * 60
    }
}
