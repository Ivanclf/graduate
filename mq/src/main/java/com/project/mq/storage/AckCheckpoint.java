package com.project.mq.storage;

import java.util.List;
import java.util.Objects;

/**
 * Immutable acknowledgement snapshot: sequences below {@code reclaimedThrough} are acked
 * and no longer retained; {@code acknowledgedRanges} covers the acked suffix from that
 * low watermark up to {@code nextSequence}.
 */
record AckCheckpoint(long nextSequence, long reclaimedThrough, List<AckRange> acknowledgedRanges) {

    AckCheckpoint {
        Objects.requireNonNull(acknowledgedRanges, "acknowledgedRanges");
        acknowledgedRanges = List.copyOf(acknowledgedRanges);
        if (nextSequence < 0) {
            throw new IllegalArgumentException("nextSequence must not be negative: " + nextSequence);
        }
        if (reclaimedThrough < 0 || reclaimedThrough > nextSequence) {
            throw new IllegalArgumentException("reclaimedThrough " + reclaimedThrough
                    + " is outside [0, " + nextSequence + "]");
        }
        long previousEnd = reclaimedThrough;
        for (AckRange range : acknowledgedRanges) {
            if (range.startInclusive() < reclaimedThrough || range.startInclusive() < previousEnd
                    || range.endExclusive() > nextSequence) {
                throw new IllegalArgumentException("acknowledgement range " + range
                        + " is outside the retained window [" + reclaimedThrough + ", "
                        + nextSequence + ") or overlaps its predecessor");
            }
            previousEnd = range.endExclusive();
        }
    }
}
