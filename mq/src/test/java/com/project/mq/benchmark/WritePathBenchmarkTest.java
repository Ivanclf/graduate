package com.project.mq.benchmark;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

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
        assertEquals(9, raw.size(), "header plus eight variants");
        assertEquals(raw.size(), summary.size(), "one summary row per raw variant for a single round");
        assertTrue(raw.get(0).startsWith("strategy,parameter,durable,round,messages,"));
        String rawBody = String.join("\n", raw);
        assertTrue(rawBody.contains("per-record,1,true,"));
        assertTrue(rawBody.contains("batch,8,true,"));
        assertTrue(rawBody.contains("batch,32,true,"));
        assertTrue(rawBody.contains("batch,128,true,"));
        assertTrue(rawBody.contains("group-commit,8,true,"));
        assertTrue(rawBody.contains("group-commit,32,true,"));
        assertTrue(rawBody.contains("group-commit,128,true,"));
        assertTrue(rawBody.contains("page-cache-only,1,false,"));
        assertTrue(Files.readString(output.resolve("metadata.txt")).contains("label=unit-test"));
        assertFalse(Files.exists(tempDir.resolve("data")), "temporary benchmark data must be cleaned");
    }
}
