package com.project.mq.storage;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AckRangesTest {

    @Test
    void mergesOutOfOrderAndAdjacentAcknowledgementsIntoDisjointHalfOpenRanges() {
        AckRanges ranges = new AckRanges();
        assertTrue(ranges.add(5));
        assertTrue(ranges.add(3));
        assertTrue(ranges.add(4));
        assertTrue(ranges.add(8));
        assertTrue(ranges.add(9));
        assertEquals(List.of(new AckRange(3, 6), new AckRange(8, 10)), ranges.ranges());

        assertFalse(ranges.add(4), "acknowledging an already acknowledged sequence is idempotent");
        assertTrue(ranges.contains(5));
        assertFalse(ranges.contains(7));
        assertEquals(6, ranges.contiguousThrough(3));
        assertEquals(0, ranges.contiguousThrough(0), "a gap before an acknowledged range stops immediately");

        assertTrue(ranges.add(6));
        assertTrue(ranges.add(7));
        assertEquals(List.of(new AckRange(3, 10)), ranges.ranges(),
                "filling the gap must merge both neighbours");
        assertEquals(10, ranges.contiguousThrough(3));
    }

    @Test
    void trimmingTheReclaimedPrefixKeepsOnlyTheUnreclaimedAcknowledgements() {
        AckRanges ranges = new AckRanges();
        assertTrue(ranges.addRange(0, 5));
        assertTrue(ranges.addRange(7, 12));
        assertTrue(ranges.addRange(12, 15));
        assertEquals(List.of(new AckRange(0, 5), new AckRange(7, 15)), ranges.ranges());

        ranges.removeBelow(5);
        assertEquals(List.of(new AckRange(7, 15)), ranges.ranges());
        assertFalse(ranges.contains(4));
        assertTrue(ranges.contains(7));
        assertEquals(5, ranges.contiguousThrough(5), "the removed prefix is not itself acknowledged");
        assertEquals(15, ranges.contiguousThrough(7));

        ranges.removeBelow(9);
        assertEquals(List.of(new AckRange(9, 15)), ranges.ranges());
        assertEquals(15, ranges.contiguousThrough(9));
    }

    @Test
    void reportsWhetherARangeAddsAnyAcknowledgement() {
        AckRanges ranges = new AckRanges();
        assertTrue(ranges.addRange(0, 5));
        assertFalse(ranges.addRange(1, 4), "a fully contained range is not a new acknowledgement");
        assertTrue(ranges.addRange(3, 9), "a range extending the known set is a change");
        assertEquals(List.of(new AckRange(0, 9)), ranges.ranges());
    }

    @Test
    void rejectsEmptyBackwardsAndNegativeRanges() {
        assertThrows(IllegalArgumentException.class, () -> new AckRange(-1, 2));
        assertThrows(IllegalArgumentException.class, () -> new AckRange(4, 4));
        assertThrows(IllegalArgumentException.class, () -> new AckRange(5, 4));
        AckRanges ranges = new AckRanges();
        assertThrows(IllegalArgumentException.class, () -> ranges.addRange(3, 3));
        assertThrows(IllegalArgumentException.class, () -> ranges.removeBelow(-1));
    }
}
