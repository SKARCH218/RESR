package kr.zepick.resr.redis

import kotlin.test.Test
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class RuleIndexTest {
    @Test
    fun emptyIndexMatchesNothing() {
        assertFalse(RuleIndex.EMPTY.hasEvent("join"))
        assertFalse(RuleIndex.EMPTY.matches("join", "*"))
    }

    @Test
    fun exactRuleMatchesOnlyItsFilters() {
        val index = RuleIndex.of(listOf("interact:DIAMOND_BLOCK:RIGHT_CLICK_BLOCK"))
        assertTrue(index.matches("interact", "DIAMOND_BLOCK", "RIGHT_CLICK_BLOCK"))
        assertFalse(index.matches("interact", "GOLD_BLOCK", "RIGHT_CLICK_BLOCK"))
        assertFalse(index.matches("interact", "DIAMOND_BLOCK", "LEFT_CLICK_BLOCK"))
    }

    @Test
    fun omittedFiltersActAsWildcards() {
        val index = RuleIndex.of(listOf("interact:DIAMOND_BLOCK"))
        assertTrue(index.matches("interact", "DIAMOND_BLOCK", "RIGHT_CLICK_BLOCK"))
        assertTrue(index.matches("interact", "DIAMOND_BLOCK", "LEFT_CLICK_BLOCK"))
        assertFalse(index.matches("interact", "GOLD_BLOCK", "RIGHT_CLICK_BLOCK"))
    }

    @Test
    fun starSegmentMatchesAnything() {
        val index = RuleIndex.of(listOf("interact:*:RIGHT_CLICK_BLOCK", "chat:*", "join"))
        assertTrue(index.matches("interact", "ANY", "RIGHT_CLICK_BLOCK"))
        assertFalse(index.matches("interact", "ANY", "LEFT_CLICK_BLOCK"))
        assertTrue(index.matches("chat", "hello"))
        assertTrue(index.matches("join"))
    }

    @Test
    fun ruleWithMoreSegmentsThanFiltersDoesNotMatch() {
        val index = RuleIndex.of(listOf("block_break:STONE:EXTRA"))
        assertFalse(index.matches("block_break", "STONE"))
    }

    @Test
    fun eventsAreIndependent() {
        val index = RuleIndex.of(listOf("block_break:STONE"))
        assertTrue(index.hasEvent("block_break"))
        assertFalse(index.hasEvent("interact"))
        assertFalse(index.matches("interact", "STONE"))
    }

    @Test
    fun anyOfSeveralRulesIsEnough() {
        val index = RuleIndex.of(listOf("interact:GOLD_BLOCK:*", "interact:DIAMOND_BLOCK:*"))
        assertTrue(index.matches("interact", "GOLD_BLOCK", "RIGHT_CLICK_BLOCK"))
        assertTrue(index.matches("interact", "DIAMOND_BLOCK", "RIGHT_CLICK_BLOCK"))
        assertFalse(index.matches("interact", "STONE", "RIGHT_CLICK_BLOCK"))
    }

    @Test
    fun blankEventNamesAreIgnored() {
        val index = RuleIndex.of(listOf("", ":x"))
        assertFalse(index.hasEvent(""))
    }
}
