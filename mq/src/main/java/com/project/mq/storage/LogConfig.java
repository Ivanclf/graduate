package com.project.mq.storage;

/**
 * Bounds for the T05 prototype segment log. Segment rollover happens only between
 * batches; a single batch larger than the threshold may exceed it rather than be split.
 */
public record LogConfig(long maxSegmentBytes, long indexIntervalBytes, int maxBatchBytes) {

    public static final long DEFAULT_MAX_SEGMENT_BYTES = 1024 * 1024;
    public static final long DEFAULT_INDEX_INTERVAL_BYTES = 4096;
    public static final int DEFAULT_MAX_BATCH_BYTES = 64 * 1024 * 1024;

    public LogConfig {
        if (maxSegmentBytes < 1) {
            throw new IllegalArgumentException("maxSegmentBytes must be positive: " + maxSegmentBytes);
        }
        if (indexIntervalBytes < 1) {
            throw new IllegalArgumentException("indexIntervalBytes must be positive: " + indexIntervalBytes);
        }
        if (maxBatchBytes < 1) {
            throw new IllegalArgumentException("maxBatchBytes must be positive: " + maxBatchBytes);
        }
        if (maxBatchBytes > Integer.MAX_VALUE - QueueLog.BATCH_HEADER_BYTES) {
            throw new IllegalArgumentException("maxBatchBytes cannot exceed "
                    + (Integer.MAX_VALUE - QueueLog.BATCH_HEADER_BYTES) + ": " + maxBatchBytes);
        }
    }

    public LogConfig(long maxSegmentBytes, long indexIntervalBytes) {
        this(maxSegmentBytes, indexIntervalBytes, DEFAULT_MAX_BATCH_BYTES);
    }

    public static LogConfig defaults() {
        return new LogConfig(DEFAULT_MAX_SEGMENT_BYTES, DEFAULT_INDEX_INTERVAL_BYTES);
    }
}
