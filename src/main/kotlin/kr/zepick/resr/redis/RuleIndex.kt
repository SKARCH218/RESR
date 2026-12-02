package kr.zepick.resr.redis

/**
 * Immutable, pre-split view of the subscription rules, grouped by event type so the hot
 * path (every Bukkit event) costs one map lookup when nobody subscribed to that event.
 *
 * Rule format: `<event_type>[:<filter_1>[:<filter_2>]]`. A `*` segment matches anything,
 * and filters a rule leaves out are treated as `*` (so `interact:DIAMOND_BLOCK` matches
 * every click action).
 */
class RuleIndex private constructor(private val byEvent: Map<String, Array<Array<String>>>) {

    fun hasEvent(event: String): Boolean = byEvent.containsKey(event)

    fun matches(event: String, vararg filters: String): Boolean {
        val rules = byEvent[event] ?: return false
        for (rule in rules) {
            if (ruleMatches(rule, filters)) return true
        }
        return false
    }

    private fun ruleMatches(rule: Array<String>, filters: Array<out String>): Boolean {
        for (i in rule.indices) {
            val segment = rule[i]
            if (segment == "*") continue
            if (i >= filters.size || segment != filters[i]) return false
        }
        return true
    }

    companion object {
        val EMPTY = RuleIndex(emptyMap())

        fun of(rules: Collection<String>): RuleIndex {
            val grouped = HashMap<String, MutableList<Array<String>>>()
            for (rule in rules) {
                val parts = rule.split(':')
                val event = parts[0]
                if (event.isEmpty()) continue
                grouped.getOrPut(event) { ArrayList() }
                    .add(parts.subList(1, parts.size).toTypedArray())
            }
            return RuleIndex(grouped.mapValues { it.value.toTypedArray() })
        }
    }
}
