package com.project.mq.benchmark;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WritePathBenchmarkTest {

    @TempDir
    Path tempDir;

    @Test
    void smokeRunCoversTheThreeDurableStrategiesAndWritesBothCsvTables() throws Exception {
        Path output = tempDir.resolve("output");
        WritePathBenchmark.run(output, tempDir.resolve("data"), "unit-test", 1, 8);

        List<String> raw = Files.readAllLines(output.resolve("raw-rounds.csv"));
        List<String> summary = Files.readAllLines(output.resolve("summary.csv"));
        List<String> latencySamples = Files.readAllLines(output.resolve("latency-samples.csv"));
        assertEquals(12, raw.size(), "header plus eleven variants including the concurrency controls");
        assertEquals(raw.size(), summary.size(), "one summary row per raw variant for a single round");
        assertTrue(raw.get(0).startsWith("strategy,parameter,durable,round,messages,"));
        String rawBody = String.join("\n", raw);
        assertTrue(rawBody.contains("per-record,1,true,"));
        assertTrue(rawBody.contains("batch,8,true,"));
        assertTrue(rawBody.contains("batch,32,true,"));
        assertTrue(rawBody.contains("batch,128,true,"));
        assertTrue(rawBody.contains("concurrent-per-record,8,true,"));
        assertTrue(rawBody.contains("concurrent-per-record,32,true,"));
        assertTrue(rawBody.contains("concurrent-per-record,128,true,"));
        assertTrue(rawBody.contains("group-commit,8,true,"));
        assertTrue(rawBody.contains("group-commit,32,true,"));
        assertTrue(rawBody.contains("group-commit,128,true,"));
        assertTrue(rawBody.contains("page-cache-only,1,false,"));
        String metadata = Files.readString(output.resolve("metadata.txt"));
        assertTrue(metadata.contains("label=unit-test"));
        assertTrue(metadata.contains("appendsPerProducer=8"));
        assertTrue(metadata.contains("durableField=true means completion after forceData"));
        assertTrue(metadata.contains("fixed batches timestamp each message when it enters the batch"),
                "fixed-batch latency must be defined from per-message handoff, not after the batch is collected");
        assertTrue(metadata.contains("gitCommit="));
        assertTrue(metadata.contains("gitWorktreeDirty="));
        assertTrue(metadata.contains("benchmarkClassSha256="));
        assertTrue(metadata.contains("latencySamples=latency-samples.csv"));
        assertTrue(metadata.contains("fsyncCalls=instrumented QueueLog.forceData"));

        String[] rawHeader = raw.get(0).split(",");
        String[] summaryHeader = summary.get(0).split(",");
        Map<String, Integer> rawColumns = columns(rawHeader);
        Map<String, Integer> summaryColumns = columns(summaryHeader);
        Map<String, List<Long>> samplesByVariant = new HashMap<>();
        for (int i = 1; i < latencySamples.size(); i++) {
            String[] sample = latencySamples.get(i).split(",");
            samplesByVariant.computeIfAbsent(sample[0] + "," + sample[1], ignored -> new java.util.ArrayList<>())
                    .add(Long.parseLong(sample[4]));
        }
        for (int i = 1; i < raw.size(); i++) {
            String[] round = raw.get(i).split(",");
            String[] aggregate = summary.get(i).split(",");
            assertEquals(rawHeader.length, round.length);
            assertEquals(summaryHeader.length, aggregate.length);
            assertEquals(value(round, rawColumns, "strategy"), value(aggregate, summaryColumns, "strategy"));
            assertEquals(value(round, rawColumns, "parameter"), value(aggregate, summaryColumns, "parameter"));
            long messages = Long.parseLong(value(round, rawColumns, "messages"));
            long batches = Long.parseLong(value(round, rawColumns, "write_batches"));
            long fsyncCalls = Long.parseLong(value(round, rawColumns, "fsync_calls"));
            boolean forced = Boolean.parseBoolean(value(round, rawColumns, "durable"));
            assertEquals(messages, Long.parseLong(value(aggregate, summaryColumns, "messages_total")));
            assertEquals(batches, Long.parseLong(value(aggregate, summaryColumns, "write_batches_total")));
            assertEquals(fsyncCalls, Long.parseLong(value(aggregate, summaryColumns, "fsync_calls_total")));
            assertEquals(fsyncCalls, forced ? batches : 0);
            List<Long> samples = samplesByVariant.get(
                    value(aggregate, summaryColumns, "strategy") + ","
                            + value(aggregate, summaryColumns, "parameter"));
            assertEquals(messages, samples.size(), "latency-samples.csv must hold every pooled sample");
            LatencyStatistics recomputed = LatencyStatistics.of(
                    samples.stream().mapToLong(Long::longValue).toArray());
            assertEquals(Double.parseDouble(value(aggregate, summaryColumns, "p50_ms_pooled")),
                    recomputed.p50Ms(), 0.0001);
            assertEquals(Double.parseDouble(value(aggregate, summaryColumns, "p95_ms_pooled")),
                    recomputed.p95Ms(), 0.0001);
            assertEquals(Double.parseDouble(value(aggregate, summaryColumns, "p99_ms_pooled")),
                    recomputed.p99Ms(), 0.0001);
            assertEquals((double) messages / batches,
                    Double.parseDouble(value(round, rawColumns, "avg_batch_messages")), 1e-6);
            assertEquals(messages * 1_000_000_000.0 / Long.parseLong(value(round, rawColumns, "elapsed_ns")),
                    Double.parseDouble(value(round, rawColumns, "throughput_msg_s")), 0.06);
            assertEquals(Double.parseDouble(value(round, rawColumns, "throughput_msg_s")),
                    Double.parseDouble(value(aggregate, summaryColumns, "throughput_msg_s_median")), 0.06);
            assertEquals(Double.parseDouble(value(round, rawColumns, "p99_ms")),
                    Double.parseDouble(value(aggregate, summaryColumns, "p99_ms_pooled")), 0.0001);
        }
        assertFalse(Files.exists(tempDir.resolve("data")), "temporary benchmark data must be cleaned");
    }

    private static Map<String, Integer> columns(String[] header) {
        Map<String, Integer> result = new HashMap<>();
        for (int i = 0; i < header.length; i++) {
            result.put(header[i], i);
        }
        return result;
    }

    private static String value(String[] row, Map<String, Integer> columns, String name) {
        return row[columns.get(name)];
    }
}
