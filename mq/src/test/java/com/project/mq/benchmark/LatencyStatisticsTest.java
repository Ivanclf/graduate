package com.project.mq.benchmark;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class LatencyStatisticsTest {

    @Test
    void usesNearestRankPercentilesAndDoesNotReorderTheCallersSamples() {
        long[] samples = new long[100];
        for (int i = 0; i < samples.length; i++) {
            samples[i] = 100 - i;
        }

        LatencyStatistics statistics = LatencyStatistics.of(samples);

        assertEquals(100, statistics.count());
        assertEquals(1e-6, statistics.minMs(), 1e-15);
        assertEquals(1e-4, statistics.maxMs(), 1e-15);
        assertEquals(50.5e-6, statistics.meanMs(), 1e-15);
        assertEquals(50e-6, statistics.p50Ms(), 1e-15);
        assertEquals(95e-6, statistics.p95Ms(), 1e-15);
        assertEquals(99e-6, statistics.p99Ms(), 1e-15);
        assertEquals(100, samples[0], "the input array must stay in arrival order");
        assertEquals(1, samples[99]);
    }

    @Test
    void roundsNearestRankUpForSmallSamplesAndRejectsAnEmptySet() {
        LatencyStatistics statistics = LatencyStatistics.of(new long[]{40, 10, 30, 20});

        assertEquals(1e-5, statistics.minMs(), 1e-15);
        assertEquals(4e-5, statistics.maxMs(), 1e-15);
        assertEquals(2.5e-5, statistics.meanMs(), 1e-15);
        assertEquals(2e-5, statistics.p50Ms(), 1e-15);
        assertEquals(4e-5, statistics.p95Ms(), 1e-15);
        assertEquals(4e-5, statistics.p99Ms(), 1e-15);
        assertThrows(IllegalArgumentException.class, () -> LatencyStatistics.of(new long[0]));
    }
}
