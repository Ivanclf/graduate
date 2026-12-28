package com.project.mq.storage;

import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * A compact acknowledgement set side-car to the append-only log. Ranges are sorted by
 * start, disjoint, half-open and coalesced whenever an acknowledgement closes a gap.
 */
final class AckRanges {

    private final TreeMap<Long, Long> ranges = new TreeMap<>();

    boolean add(long sequence) {
        if (sequence < 0) {
            throw new IllegalArgumentException("sequence must not be negative: " + sequence);
        }
        if (sequence == Long.MAX_VALUE) {
            throw new IllegalArgumentException("sequence is too large to form a half-open range: " + sequence);
        }
        if (contains(sequence)) {
            return false;
        }
        addRange(sequence, sequence + 1);
        return true;
    }

    boolean addRange(long startInclusive, long endExclusive) {
        new AckRange(startInclusive, endExclusive);
        long start = startInclusive;
        long end = endExclusive;

        Map.Entry<Long, Long> previous = ranges.floorEntry(start);
        if (previous != null && previous.getValue() >= end) {
            return false;
        }
        if (previous != null && previous.getValue() >= start) {
            start = previous.getKey();
            end = Math.max(end, previous.getValue());
            ranges.remove(previous.getKey());
        }

        Map.Entry<Long, Long> next = ranges.ceilingEntry(start);
        while (next != null && next.getKey() <= end) {
            end = Math.max(end, next.getValue());
            ranges.remove(next.getKey());
            next = ranges.ceilingEntry(start);
        }
        ranges.put(start, end);
        return true;
    }

    void remove(long sequence) {
        Map.Entry<Long, Long> range = ranges.floorEntry(sequence);
        if (range == null || sequence >= range.getValue()) return;
        long start = range.getKey();
        long end = range.getValue();
        ranges.remove(start);
        if (start < sequence) ranges.put(start, sequence);
        if (sequence + 1 < end) ranges.put(sequence + 1, end);
    }

    boolean contains(long sequence) {
        if (sequence < 0) {
            return false;
        }
        Map.Entry<Long, Long> range = ranges.floorEntry(sequence);
        return range != null && sequence < range.getValue();
    }

    /**
     * Returns the exclusive end of the acknowledged run starting at {@code start}, or
     * {@code start} itself when that sequence is not acknowledged.
     */
    long contiguousThrough(long start) {
        if (start < 0) {
            throw new IllegalArgumentException("start must not be negative: " + start);
        }
        Map.Entry<Long, Long> range = ranges.floorEntry(start);
        if (range == null || range.getValue() <= start) {
            return start;
        }
        return range.getValue();
    }

    /** Drops everything below a newly durable low watermark; a crossing range is clipped. */
    void removeBelow(long exclusiveBoundary) {
        if (exclusiveBoundary < 0) {
            throw new IllegalArgumentException("boundary must not be negative: " + exclusiveBoundary);
        }
        Long crossingEnd = null;
        var iterator = ranges.entrySet().iterator();
        while (iterator.hasNext()) {
            Map.Entry<Long, Long> range = iterator.next();
            if (range.getKey() >= exclusiveBoundary) {
                break;
            }
            if (range.getValue() > exclusiveBoundary) {
                crossingEnd = range.getValue();
            }
            iterator.remove();
        }
        if (crossingEnd != null) {
            ranges.put(exclusiveBoundary, crossingEnd);
        }
    }

    List<AckRange> rangesFrom(long base) {
        List<AckRange> result = new java.util.ArrayList<>();
        ranges.forEach((start, end) -> {
            if (end > base) result.add(new AckRange(Math.max(start, base), end));
        });
        return result;
    }

    List<AckRange> ranges() {
        return ranges.entrySet().stream()
                .map(range -> new AckRange(range.getKey(), range.getValue()))
                .toList();
    }

    AckRanges copy() {
        AckRanges copy = new AckRanges();
        ranges.forEach(copy.ranges::put);
        return copy;
    }

    void addAll(List<AckRange> acknowledgedRanges) {
        for (AckRange range : acknowledgedRanges) {
            addRange(range.startInclusive(), range.endExclusive());
        }
    }
}
