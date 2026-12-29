package com.project.mq.benchmark;

import com.project.mq.protocol.AmqpConstants;
import com.project.mq.protocol.AmqpContentHeader;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.channels.WritableByteChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OutboundSendPathTest {

    @TempDir
    Path tempDir;

    @Test
    void planningVisitsSourceSlicesLinearlyAndHandlesLargeLogicalOffsets() {
        int payload = AmqpConstants.FRAME_MIN_SIZE - AmqpConstants.FRAME_OVERHEAD;
        var slices = new java.util.AbstractList<FileBackedMessage.PayloadSlice>() {
            int visits;
            @Override public int size() { return 128; }
            @Override public FileBackedMessage.PayloadSlice get(int index) {
                visits++;
                return new FileBackedMessage.PayloadSlice((long) index * (payload + 8), payload);
            }
        };
        assertEquals(128, FileBackedMessage.planBodyFrames(slices, payload * slices.size(),
                AmqpConstants.FRAME_MIN_SIZE).size());
        assertTrue(slices.visits <= 2 * slices.size());
        var huge = new FileBackedMessage.PayloadSlice(0, Integer.MAX_VALUE);
        var plans = FileBackedMessage.planBodyFrames(List.of(huge), Integer.MAX_VALUE, 1_500_000_000);
        assertEquals(2, plans.size());
        assertEquals(huge.length(), plans.stream().mapToLong(p -> p.payloadLength()).sum());
    }

    @Test
    void truncatedRegionReportsFailureInsteadOfReturningZeroForever() throws Exception {
        Path path = Files.write(tempDir.resolve("short.bin"), new byte[3]);
        try (var file = FileChannel.open(path, StandardOpenOption.READ)) {
            var region = new SharedFileRegion(file, 3, 4);
            try {
                assertThrows(java.io.IOException.class, () ->
                        region.transferTo(Channels.newChannel(new ByteArrayOutputStream()), 0));
            } finally {
                region.release();
            }
        }
    }

    @Test
    void spooledPayloadIsRepresentedByFileSlicesAndSurvivesSplitAndMergePlans() throws Exception {
        int bodyBytes = 100_003;
        FileBackedMessage message = FileBackedMessage.write(
                tempDir.resolve("message.spool"), bodyBytes, 65_536);

        assertEquals(bodyBytes, message.bodyBytes());
        assertEquals(bodyBytes, message.body().length);
        assertEquals(15, message.headerPayload().length);
        AmqpContentHeader header = AmqpContentHeader.parse(message.headerPayload());
        assertEquals(bodyBytes, header.bodySize());
        assertEquals(2, header.deliveryMode());

        byte[] fromFile = new byte[bodyBytes];
        long logicalOffset = 0;
        try (FileChannel channel = FileChannel.open(message.file(), StandardOpenOption.READ)) {
            for (FileBackedMessage.PayloadSlice slice : message.bodySlices()) {
                assertTrue(slice.position() >= 0);
                assertTrue(slice.length() > 0);
                ByteBuffer target = ByteBuffer.allocate(Math.toIntExact(slice.length()));
                while (target.hasRemaining()) {
                    int read = channel.read(target, slice.position() + target.position());
                    if (read < 0) {
                        throw new AssertionError("spool ended inside a recorded payload slice");
                    }
                }
                System.arraycopy(target.array(), 0, fromFile, (int) logicalOffset, target.array().length);
                logicalOffset += slice.length();
            }
        }
        assertEquals(bodyBytes, logicalOffset);
        assertArrayEquals(message.body(), fromFile, "file slices must cover exactly the original BODY bytes");

        for (int frameMax : List.of(8_192, 65_536, 131_072, 262_144)) {
            int maxPayload = frameMax - AmqpConstants.FRAME_OVERHEAD;
            List<FileBackedMessage.BodyFramePlan> plans = message.planBodyFrames(frameMax);
            assertEquals((bodyBytes + maxPayload - 1) / maxPayload, plans.size());
            int nextOffset = 0;
            try (FileChannel channel = FileChannel.open(message.file(), StandardOpenOption.READ)) {
                for (FileBackedMessage.BodyFramePlan plan : plans) {
                    assertEquals(nextOffset, plan.logicalOffset());
                    assertTrue(plan.payloadLength() > 0 && plan.payloadLength() <= maxPayload);
                    assertFalse(plan.slices().isEmpty());
                    byte[] actual = new byte[plan.payloadLength()];
                    int written = 0;
                    for (FileBackedMessage.PayloadSlice slice : plan.slices()) {
                        assertTrue(slice.length() > 0);
                        ByteBuffer target = ByteBuffer.wrap(actual, written, Math.toIntExact(slice.length()));
                        int cursor = 0;
                        while (target.hasRemaining()) {
                            int read = channel.read(target, slice.position() + cursor);
                            if (read < 0) {
                                throw new AssertionError("spool ended inside a planned payload slice");
                            }
                            cursor += read;
                        }
                        written += Math.toIntExact(slice.length());
                    }
                    assertEquals(plan.payloadLength(), written);
                    assertArrayEquals(java.util.Arrays.copyOfRange(message.body(),
                                    nextOffset, nextOffset + plan.payloadLength()), actual,
                            "refragmentation must preserve every byte in order at frame-max " + frameMax);
                    if (frameMax == 8_192) {
                        assertTrue(plan.slices().get(0).length() < message.bodySlices().get(0).length(),
                                "a target BODY frame must split a larger source BODY payload");
                    }
                    if (frameMax == 131_072) {
                        assertTrue(plan.slices().size() > 1,
                                "a target BODY frame must be able to coalesce several source payload spans");
                    }
                    nextOffset += plan.payloadLength();
                }
            }
            assertEquals(bodyBytes, nextOffset);
        }

        FileBackedMessage empty = FileBackedMessage.write(
                tempDir.resolve("empty.spool"), 0, AmqpConstants.FRAME_MIN_SIZE);
        assertTrue(empty.bodySlices().isEmpty());
        assertTrue(empty.planBodyFrames(8_192).isEmpty());
        assertEquals(0, AmqpContentHeader.parse(empty.headerPayload()).bodySize());

        assertThrows(IllegalArgumentException.class, () -> message.planBodyFrames(AmqpConstants.FRAME_MIN_SIZE - 1));
    }

    @Test
    void sharedFileRegionTransfersItsExactRangeWithoutClosingItsOwnerChannel() throws Exception {
        byte[] fileBytes = new byte[256];
        for (int i = 0; i < fileBytes.length; i++) {
            fileBytes[i] = (byte) (i * 13 + 5);
        }
        Path file = tempDir.resolve("region.bin");
        Files.write(file, fileBytes);

        try (FileChannel channel = FileChannel.open(file, StandardOpenOption.READ)) {
            SharedFileRegion region = new SharedFileRegion(channel, 31, 74);
            ByteArrayOutputStream received = new ByteArrayOutputStream();
            WritableByteChannel target = Channels.newChannel(received);
            long requestedOffset = 0;
            while (region.transferred() < region.count()) {
                long written = region.transferTo(target, requestedOffset);
                if (written == 0) {
                    throw new AssertionError("file-backed transfer made no progress");
                }
                requestedOffset += written;
            }
            assertArrayEquals(java.util.Arrays.copyOfRange(fileBytes, 31, 105), received.toByteArray());
            assertEquals(74, region.transferred());
            assertEquals(region.transferred(), region.transfered());
            assertEquals(0, region.transferTo(target, requestedOffset));
            assertEquals(1, region.refCnt());
            region.release();
            assertEquals(0, region.refCnt());
            assertTrue(channel.isOpen(), "the shared read channel outlives an individual FileRegion");
        }
    }

    @Test
    void realLoopbackMatrixExercisesBothPathsAndItsCsvCanBeRecomputedFromSamples() throws Exception {
        Path output = tempDir.resolve("output");
        Path data = tempDir.resolve("data");
        List<SendPathBenchmark.PayloadCase> payloads = List.of(
                new SendPathBenchmark.PayloadCase(8_191, 2_048, 65_536),
                new SendPathBenchmark.PayloadCase(20_000, 2_048, 8_192));
        List<Integer> frameMaxes = List.of(8_192, 65_536);

        SendPathBenchmark.runMatrix(output, data, "unit-test", 1, "run-unit-test",
                payloads, frameMaxes);

        List<String> raw = Files.readAllLines(output.resolve("raw-rounds.csv"));
        List<String> summary = Files.readAllLines(output.resolve("summary.csv"));
        List<String> samples = Files.readAllLines(output.resolve("latency-samples.csv"));
        assertEquals(1 + payloads.size() * frameMaxes.size() * 2, raw.size());
        assertEquals(1 + payloads.size() * frameMaxes.size() * 2, summary.size());

        String[] rawHeader = raw.get(0).split(",", -1);
        String[] summaryHeader = summary.get(0).split(",", -1);
        java.util.Map<String, Integer> rawColumns = columns(rawHeader);
        java.util.Map<String, Integer> summaryColumns = columns(summaryHeader);
        assertEquals("path", rawHeader[0]);
        assertTrue(Files.readString(output.resolve("metadata.txt")).contains("run_id=run-unit-test"));
        assertTrue(Files.readString(output.resolve("metadata.txt")).contains("label=unit-test"));
        assertTrue(Files.readString(output.resolve("metadata.txt")).contains("rounds=1"));
        assertTrue(Files.readString(output.resolve("metadata.txt")).contains("warmup_runs_per_path_and_configuration=1"));
        assertTrue(Files.readString(output.resolve("metadata.txt")).contains("process_cpu_scope="));
        assertTrue(Files.readString(output.resolve("metadata.txt")).contains("file_region_path="));
        assertTrue(Files.readString(output.resolve("metadata.txt")).contains("source_frame_maxes=[65536, 8192]"));
        assertTrue(Files.readString(output.resolve("metadata.txt")).contains("claim_scope="));
        assertTrue(Files.readString(output.resolve("metadata.txt")).contains("runtimeArtifactSha256="));

        java.util.Map<String, List<Long>> samplesByConfiguration = new java.util.HashMap<>();
        for (int i = 1; i < samples.size(); i++) {
            String[] row = samples.get(i).split(",", -1);
            assertEquals(7, row.length);
            samplesByConfiguration.computeIfAbsent(
                    row[0] + "|" + row[1] + "|" + row[2] + "|" + row[3],
                    ignored -> new ArrayList<>()).add(Long.parseLong(row[6]));
        }

        for (int i = 1; i < raw.size(); i++) {
            String[] row = raw.get(i).split(",", -1);
            String[] aggregate = summary.get(i).split(",", -1);
            assertEquals(rawHeader.length, row.length);
            assertEquals(summaryHeader.length, aggregate.length);
            String path = value(row, rawColumns, "path");
            int bodyBytes = Integer.parseInt(value(row, rawColumns, "body_bytes"));
            int sourceFrameMax = Integer.parseInt(value(row, rawColumns, "source_frame_max"));
            int frameMax = Integer.parseInt(value(row, rawColumns, "frame_max"));
            int messages = Integer.parseInt(value(row, rawColumns, "messages"));
            SendPathBenchmark.PayloadCase payload = payloads.stream()
                    .filter(candidate -> candidate.bodyBytes() == bodyBytes
                            && candidate.sourceFrameMax() == sourceFrameMax)
                    .findFirst().orElseThrow();
            int expectedMessages = payload.messages();
            int expectedWindow = SendPathBenchmark.windowMessages(bodyBytes, expectedMessages);
            int expectedFrames = (bodyBytes + (frameMax - AmqpConstants.FRAME_OVERHEAD) - 1)
                    / (frameMax - AmqpConstants.FRAME_OVERHEAD);
            assertEquals(expectedMessages, messages);
            assertEquals(expectedWindow, Integer.parseInt(value(row, rawColumns, "window_messages")));
            assertTrue(expectedWindow < expectedMessages,
                    "the smoke matrix must cross at least one window permit boundary");
            assertEquals(expectedFrames, Integer.parseInt(value(row, rawColumns, "body_frames_per_message")));
            assertEquals(messages, Integer.parseInt(value(row, rawColumns, "validated_messages")));
            long totalBodyBytes = (long) bodyBytes * messages;
            long elapsedNs = Long.parseLong(value(row, rawColumns, "elapsed_ns"));
            assertTrue(elapsedNs > 0);
            assertEquals(totalBodyBytes * 1_000_000_000.0 / elapsedNs / (1024.0 * 1024.0),
                    Double.parseDouble(value(row, rawColumns, "throughput_mib_s")), 0.001);
            assertTrue(Long.parseLong(value(row, rawColumns, "process_cpu_ns")) >= 0);
            assertTrue(Long.parseLong(value(row, rawColumns, "server_thread_cpu_ns")) >= 0);

            if ("copy".equals(path)) {
                assertEquals(totalBodyBytes, Long.parseLong(value(row, rawColumns, "copy_body_bytes")));
                assertEquals(0, Long.parseLong(value(row, rawColumns, "file_region_count")));
                assertEquals(0, Long.parseLong(value(row, rawColumns, "file_region_bytes")));
                assertEquals(0, Long.parseLong(value(row, rawColumns, "file_region_transferred_bytes")));
            } else {
                assertEquals("file-region", path);
                assertEquals(0, Long.parseLong(value(row, rawColumns, "copy_body_bytes")));
                assertTrue(Long.parseLong(value(row, rawColumns, "file_region_count")) >= expectedFrames);
                assertEquals(totalBodyBytes, Long.parseLong(value(row, rawColumns, "file_region_bytes")));
                assertEquals(totalBodyBytes,
                        Long.parseLong(value(row, rawColumns, "file_region_transferred_bytes")));
            }

            List<Long> configurationSamples = samplesByConfiguration.get(
                    path + "|" + bodyBytes + "|" + sourceFrameMax + "|" + frameMax);
            assertEquals(messages, configurationSamples.size());
            LatencyStatistics statistics = LatencyStatistics.of(
                    configurationSamples.stream().mapToLong(Long::longValue).toArray());
            assertEquals(path, value(aggregate, summaryColumns, "path"));
            assertEquals(bodyBytes, Integer.parseInt(value(aggregate, summaryColumns, "body_bytes")));
            assertEquals(sourceFrameMax,
                    Integer.parseInt(value(aggregate, summaryColumns, "source_frame_max")));
            assertEquals(frameMax, Integer.parseInt(value(aggregate, summaryColumns, "frame_max")));
            assertEquals(messages, Integer.parseInt(value(aggregate, summaryColumns, "messages_total")));
            assertEquals(expectedWindow,
                    Integer.parseInt(value(aggregate, summaryColumns, "window_messages")));
            assertEquals(Double.parseDouble(value(row, rawColumns, "throughput_mib_s")),
                    Double.parseDouble(value(aggregate, summaryColumns, "throughput_mib_s_median")), 0.001);
            assertEquals(statistics.p50Ms(),
                    Double.parseDouble(value(aggregate, summaryColumns, "p50_ms_pooled")), 0.0001);
            assertEquals(statistics.p99Ms(),
                    Double.parseDouble(value(aggregate, summaryColumns, "p99_ms_pooled")), 0.0001);
            assertEquals(statistics.meanMs(),
                    Double.parseDouble(value(aggregate, summaryColumns, "mean_ms_pooled")), 0.0001);
            assertEquals(Double.parseDouble(value(row, rawColumns, "p99_ms")),
                    Double.parseDouble(value(aggregate, summaryColumns, "round_p99_ms_min")), 0.0001);
            assertEquals(Double.parseDouble(value(row, rawColumns, "p99_ms")),
                    Double.parseDouble(value(aggregate, summaryColumns, "round_p99_ms_max")), 0.0001);
        }
        String stdout = Files.readString(output.resolve("summary.txt"));
        assertTrue(stdout.contains("all_configurations_completed=true"));
        assertTrue(stdout.contains("expected_round_rows=8"));
        assertTrue(stdout.contains("observed_round_rows=8"));
        assertTrue(stdout.contains("expected_summary_rows=8"));
        assertTrue(stdout.contains("observed_summary_rows=8"));
        assertTrue(stdout.contains("expected_validated_messages=16384"));
        assertTrue(stdout.contains("observed_validated_messages=16384"));
        assertFalse(Files.exists(data), "temporary benchmark data must be cleaned");
    }

    private static java.util.Map<String, Integer> columns(String[] header) {
        java.util.Map<String, Integer> result = new java.util.HashMap<>();
        for (int i = 0; i < header.length; i++) {
            result.put(header[i], i);
        }
        return result;
    }

    private static String value(String[] row, java.util.Map<String, Integer> columns, String name) {
        return row[columns.get(name)];
    }
}
