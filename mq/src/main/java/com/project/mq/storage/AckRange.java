package com.project.mq.storage;

/**
 * A half-open run of acknowledged, queue-local sequence numbers: {@code [startInclusive,
 * endExclusive)}. The in-memory acknowledgement set is the union of sorted, disjoint ranges.
 */
public record AckRange(long startInclusive, long endExclusive) {

    public AckRange {
        if (startInclusive < 0) {
            throw new IllegalArgumentException("range start must not be negative: " + startInclusive);
        }
        if (startInclusive >= endExclusive) {
            throw new IllegalArgumentException("range must be non-empty and increasing: ["
                    + startInclusive + ", " + endExclusive + ")");
        }
    }
}
