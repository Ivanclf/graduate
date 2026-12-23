package com.project.mq.storage;

/** Immutable diagnostic information about one immutable-data / mutable-sparse-index segment. */
public record SegmentInfo(long baseSequence, long messageCount, long bytes, int indexEntries) {
}
