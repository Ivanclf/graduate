package com.project.mq.benchmark;

import java.util.Arrays;

/**
 * Descriptive latency statistics for one benchmark configuration. Percentiles use the
 * nearest-rank definition: rank = ceil(p/100 * n) with ranks starting at one.
 */
public record LatencyStatistics(long count, double minMs, double maxMs, double meanMs,
                                double p50Ms, double p95Ms, double p99Ms) {

    public static LatencyStatistics of(long[] samplesNs) {
        if (samplesNs == null || samplesNs.length == 0) {
            throw new IllegalArgumentException("at least one latency sample is required");
        }
        long[] sorted = samplesNs.clone();
        Arrays.sort(sorted);
        long sum = 0;
        for (long sample : sorted) {
            if (sample < 0) {
                throw new IllegalArgumentException("latency samples must not be negative");
            }
            sum = Math.addExact(sum, sample);
        }
        double mean = (double) sum / sorted.length;
        return new LatencyStatistics(sorted.length, toMillis(sorted[0]), toMillis(sorted[sorted.length - 1]),
                mean / 1_000_000.0, toMillis(percentileNs(sorted, 50.0)),
                toMillis(percentileNs(sorted, 95.0)), toMillis(percentileNs(sorted, 99.0)));
    }

    private static long percentileNs(long[] sorted, double percentile) {
        long rank = Math.max(1, (long) Math.ceil(percentile / 100.0 * sorted.length));
        return sorted[(int) Math.min(sorted.length - 1, rank - 1)];
    }

    private static double toMillis(long nanoseconds) {
        return nanoseconds / 1_000_000.0;
    }
}
