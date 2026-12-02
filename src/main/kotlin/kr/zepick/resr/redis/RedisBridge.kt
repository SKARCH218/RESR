package kr.zepick.resr.redis

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.lettuce.core.RedisClient
import io.lettuce.core.api.StatefulRedisConnection
import io.lettuce.core.codec.ByteArrayCodec
import io.lettuce.core.codec.RedisCodec
import io.lettuce.core.codec.StringCodec
import io.lettuce.core.pubsub.RedisPubSubAdapter
import io.lettuce.core.pubsub.StatefulRedisPubSubConnection
import kr.zepick.resr.config.ResrConfig
import org.msgpack.jackson.dataformat.MessagePackFactory
import java.time.Duration
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.logging.Level
import java.util.logging.Logger

/**
 * Owns both Redis connections (one for commands/PUBLISH, one dedicated to Pub/Sub), the
 * in-memory rule cache and MessagePack (de)serialization. Deliberately free of Bukkit
 * types so it can run on any thread.
 */
class RedisBridge(
    private val config: ResrConfig,
    private val logger: Logger,
) {
    private val mapper: ObjectMapper = ObjectMapper(MessagePackFactory()).registerKotlinModule()
    private val codec: RedisCodec<String, ByteArray> = RedisCodec.of(StringCodec.UTF8, ByteArrayCodec.INSTANCE)

    /** Raw rule strings mirrored from the `resr:rules:<server_id>` Redis Set. */
    val rules: MutableSet<String> = ConcurrentHashMap.newKeySet<String>()

    @Volatile
    private var index: RuleIndex = RuleIndex.EMPTY

    /** Invoked on a Lettuce (Netty) thread for every decoded action payload. */
    @Volatile
    var actionHandler: ((JsonNode) -> Unit)? = null

    private var client: RedisClient? = null
    private var commands: StatefulRedisConnection<String, ByteArray>? = null
    private var pubSub: StatefulRedisPubSubConnection<String, ByteArray>? = null

    /** Connects, subscribes and loads the rule set. Blocks; throws if Redis is unreachable. */
    fun start() {
        val client = RedisClient.create(config.redisUri).also { this.client = it }
        client.setDefaultTimeout(Duration.ofSeconds(5))

        commands = client.connect(codec)
        val pubSub = client.connectPubSub(codec).also { this.pubSub = it }

        pubSub.addListener(object : RedisPubSubAdapter<String, ByteArray>() {
            override fun message(channel: String, message: ByteArray) {
                when (channel) {
                    config.rulesSyncChannel -> reloadRules()
                    config.actionsChannel -> handleAction(message)
                }
            }
        })
        // Subscribe before the initial load so a RELOAD racing with startup is not lost.
        pubSub.sync().subscribe(config.rulesSyncChannel, config.actionsChannel)

        applyRules(commands!!.sync().smembers(config.rulesKey))
    }

    fun stop() {
        runCatching { pubSub?.close() }
        runCatching { commands?.close() }
        runCatching { client?.shutdown(Duration.ZERO, Duration.ofSeconds(2)) }
        pubSub = null
        commands = null
        client = null
        rules.clear()
        index = RuleIndex.EMPTY
    }

    /** Re-reads the rule Set asynchronously and swaps the in-memory cache. */
    fun reloadRules() {
        val connection = commands ?: return
        connection.async().smembers(config.rulesKey).whenComplete { members, error ->
            if (error != null) {
                logger.log(Level.WARNING, "Failed to reload rules from ${config.rulesKey}", error)
            } else {
                applyRules(members)
            }
        }
    }

    private fun applyRules(members: Collection<ByteArray>) {
        val fresh = members.mapTo(HashSet()) { String(it, Charsets.UTF_8) }
        if (fresh == rules) return // periodic resync with nothing new
        rules.retainAll(fresh)
        rules.addAll(fresh)
        index = RuleIndex.of(fresh)
        logger.info("Synced ${fresh.size} rule(s) from ${config.rulesKey}")
    }

    /** True if at least one rule exists for this event type (cheap pre-check). */
    fun hasEvent(event: String): Boolean = index.hasEvent(event)

    /** True if any cached rule matches `event:filter_1:filter_2`. */
    fun matches(event: String, vararg filters: String): Boolean = index.matches(event, *filters)

    /** Serializes and publishes an event payload (Wire Protocol v1, section 3.2). Thread-safe. */
    fun publishEvent(event: String, playerUuid: UUID, playerName: String, data: Map<String, Any?>) {
        val connection = commands ?: return
        val payload = mapOf(
            "event" to event,
            "server" to config.serverId,
            "ts" to System.currentTimeMillis(),
            "player" to mapOf("uuid" to playerUuid.toString(), "name" to playerName),
            "data" to data,
        )
        try {
            connection.async().publish(config.eventsChannel, mapper.writeValueAsBytes(payload))
        } catch (e: Exception) {
            logger.log(Level.WARNING, "Failed to publish '$event' event", e)
        }
    }

    private fun handleAction(message: ByteArray) {
        val handler = actionHandler ?: return
        try {
            handler(mapper.readTree(message))
        } catch (e: Exception) {
            logger.log(Level.WARNING, "Dropped malformed action payload (${message.size} bytes)", e)
        }
    }
}
