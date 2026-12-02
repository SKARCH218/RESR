package kr.zepick.resr.script

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.readValue
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.lettuce.core.RedisClient
import io.lettuce.core.api.StatefulRedisConnection
import io.lettuce.core.codec.ByteArrayCodec
import io.lettuce.core.codec.RedisCodec
import io.lettuce.core.codec.StringCodec
import io.lettuce.core.pubsub.RedisPubSubAdapter
import kotlinx.coroutines.CoroutineExceptionHandler
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.future.await
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withPermit
import org.msgpack.jackson.dataformat.MessagePackFactory
import java.time.Duration

/*
 * RESR-Script-kt: implementation of the RESR Wire Protocol v1 (see PLAN.md, section 3).
 *
 *   resr:rules:<sid>       Set of subscription rules (plain UTF-8 strings)
 *   resr:rules:sync:<sid>  Pub/Sub, "RELOAD" tells the plugin to re-read the Set
 *   resr:events:<sid>      Pub/Sub, plugin -> SDK, MessagePack
 *   resr:actions:<sid>     Pub/Sub, SDK -> plugin, MessagePack
 */

typealias Handler = suspend (Event) -> Unit

/** Which `data` fields a rule's filter segments are compared against, per event type. */
private val FILTER_FIELDS: Map<String, List<String>> = mapOf(
    "interact" to listOf("block", "action"),
    "block_break" to listOf("block"),
)

/** The player an event is about; its methods publish actions back to the server. */
class Player internal constructor(
    private val app: ResrApp,
    val uuid: String,
    val name: String,
) {
    /** Sends a chat message (MiniMessage format). */
    suspend fun sendMessage(message: String) =
        app.sendAction("SEND_MESSAGE", uuid, mapOf("message" to message))

    /** Shows an action bar message (MiniMessage format). */
    suspend fun sendActionbar(message: String) =
        app.sendAction("SEND_ACTIONBAR", uuid, mapOf("message" to message))

    /** Shows a title; timings are in ticks. */
    suspend fun sendTitle(title: String, subtitle: String = "", fadeIn: Int = 10, stay: Int = 70, fadeOut: Int = 20) =
        app.sendAction(
            "SEND_TITLE", uuid,
            mapOf("title" to title, "subtitle" to subtitle, "fade_in" to fadeIn, "stay" to stay, "fade_out" to fadeOut),
        )

    /** Gives [amount] of a Bukkit `Material` (e.g. `"EMERALD"`). */
    suspend fun giveItem(material: String, amount: Int = 1) =
        app.sendAction("GIVE_ITEM", uuid, mapOf("material" to material, "amount" to amount))

    /** Runs a command as this player (`"PLAYER"`) or as the console (`"CONSOLE"`). */
    suspend fun runCommand(command: String, executor: String = "PLAYER") =
        app.sendAction("RUN_COMMAND", uuid, mapOf("command" to command, "executor" to executor))

    override fun toString(): String = "Player(name=$name, uuid=$uuid)"
}

/** A decoded event payload (Wire Protocol v1, section 3.2). */
class Event internal constructor(
    val event: String,
    val server: String,
    val ts: Long,
    val player: Player,
    val data: Map<String, Any?>,
) {
    /** Milliseconds between the plugin stamping the event and now (clock-skew sensitive). */
    fun latencyMs(): Double {
        val now = java.time.Instant.now()
        return now.epochSecond * 1000.0 + now.nano / 1_000_000.0 - ts
    }
}

private class Registration(val event: String, val filters: List<String>, val handler: Handler) {
    val rule: String get() = (listOf(event) + filters).joinToString(":")

    fun matches(e: Event): Boolean {
        val fields = FILTER_FIELDS[e.event].orEmpty()
        return filters.withIndex().all { (i, expected) ->
            expected == "*" || (i < fields.size && e.data[fields[i]]?.toString() == expected)
        }
    }
}

class ResrApp(
    val serverId: String = "lobby",
    val redisUri: String = "redis://127.0.0.1:6379",
    /** Maximum number of handlers running at once. */
    private val maxConcurrency: Int = 100,
) {
    private val rulesKey = "resr:rules:$serverId"
    private val rulesSyncChannel = "resr:rules:sync:$serverId"
    private val eventsChannel = "resr:events:$serverId"
    private val actionsChannel = "resr:actions:$serverId"

    private val mapper: ObjectMapper = ObjectMapper(MessagePackFactory()).registerKotlinModule()
    private val codec: RedisCodec<String, ByteArray> = RedisCodec.of(StringCodec.UTF8, ByteArrayCodec.INSTANCE)
    private val registrations = HashMap<String, MutableList<Registration>>()

    @Volatile
    private var commands: StatefulRedisConnection<String, ByteArray>? = null

    // ---------------------------------------------------------------- registration

    /** Registers a handler for `<event>:<filter_1>:<filter_2>` (`*` is a wildcard). */
    fun on(event: String, vararg filters: String, handler: Handler): ResrApp = apply {
        registrations.getOrPut(event) { ArrayList() }.add(Registration(event, filters.toList(), handler))
    }

    fun onInteract(block: String = "*", action: String = "*", handler: Handler) = on("interact", block, action, handler = handler)
    fun onBlockBreak(block: String = "*", handler: Handler) = on("block_break", block, handler = handler)
    fun onChat(handler: Handler) = on("chat", "*", handler = handler)
    fun onJoin(handler: Handler) = on("join", "*", handler = handler)
    fun onQuit(handler: Handler) = on("quit", "*", handler = handler)

    val rules: List<String>
        get() = registrations.values.flatten().map { it.rule }.distinct().sorted()

    // ---------------------------------------------------------------- actions

    /** Publishes a raw action payload (Wire Protocol v1, section 3.3); `uuid = null` omits the field. */
    suspend fun sendAction(action: String, uuid: String?, payload: Map<String, Any?>) {
        val connection = commands ?: error("ResrApp is not running; call run() first")
        val body = LinkedHashMap<String, Any?>(3)
        body["action"] = action
        if (uuid != null) body["uuid"] = uuid
        body["payload"] = payload
        connection.async().publish(actionsChannel, mapper.writeValueAsBytes(body)).await()
    }

    /** Sends a chat message (MiniMessage format) to everyone on the server. */
    suspend fun broadcast(message: String) =
        sendAction("BROADCAST_MESSAGE", "*", mapOf("message" to message))

    /** Runs a command as the server console. */
    suspend fun runConsoleCommand(command: String) =
        sendAction("RUN_COMMAND", null, mapOf("command" to command, "executor" to "CONSOLE"))

    // ---------------------------------------------------------------- run loop

    /** Registers the rules, then receives and dispatches events until the coroutine is cancelled. */
    suspend fun run(): Unit = coroutineScope {
        val client = RedisClient.create(redisUri)
        val errors = CoroutineExceptionHandler { _, e -> System.err.println("[resr] handler failed: $e") }
        val handlers = CoroutineScope(SupervisorJob(coroutineContext[kotlinx.coroutines.Job]) + Dispatchers.Default + errors)
        val semaphore = Semaphore(maxConcurrency)
        try {
            // A connection in subscriber mode cannot issue commands, hence two connections.
            val connection = client.connectAsync(codec, io.lettuce.core.RedisURI.create(redisUri)).await()
            commands = connection
            val pubSub = client.connectPubSubAsync(codec, io.lettuce.core.RedisURI.create(redisUri)).await()

            pubSub.addListener(object : RedisPubSubAdapter<String, ByteArray>() {
                // Called on a Netty thread: decode, then hand off so it never blocks on a handler.
                override fun message(channel: String, message: ByteArray) {
                    val event = decode(message) ?: return
                    for (reg in registrations[event.event].orEmpty()) {
                        if (reg.matches(event)) {
                            handlers.launch { semaphore.withPermit { reg.handler(event) } }
                        }
                    }
                }
            })
            // Subscribe first so no event published right after the RELOAD is missed.
            pubSub.async().subscribe(eventsChannel).await()

            val rules = rules
            if (rules.isNotEmpty()) {
                connection.async().sadd(rulesKey, *rules.map { it.toByteArray() }.toTypedArray()).await()
            }
            connection.async().publish(rulesSyncChannel, "RELOAD".toByteArray()).await()
            System.err.println("[resr] registered ${rules.size} rule(s) on $rulesKey: $rules")

            awaitCancellation()
        } finally {
            handlers.cancel()
            commands = null
            client.shutdown(Duration.ZERO, Duration.ofSeconds(2))
        }
    }

    private fun decode(raw: ByteArray): Event? = try {
        val body: Map<String, Any?> = mapper.readValue(raw)
        val player = body["player"] as Map<*, *>
        @Suppress("UNCHECKED_CAST")
        Event(
            event = body["event"] as String,
            server = body["server"] as? String ?: serverId,
            ts = (body["ts"] as Number).toLong(),
            player = Player(this, player["uuid"] as String, player["name"] as String),
            data = body["data"] as? Map<String, Any?> ?: emptyMap(),
        )
    } catch (e: Exception) {
        System.err.println("[resr] dropped malformed event payload (${raw.size} bytes): $e")
        null
    }
}
