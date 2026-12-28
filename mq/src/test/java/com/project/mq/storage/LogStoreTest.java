package com.project.mq.storage;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LogStoreTest {

    @TempDir
    Path tempDir;

    @Test
    void queueNamesMapToStableIsolatedDirectoriesWithoutPathTraversal() throws Exception {
        Path root = tempDir.resolve("store");
        try (LogStore store = new LogStore(root, LogConfig.defaults())) {
            QueueLog orders = store.openQueue("orders");
            assertSame(orders, store.openQueue("orders"));
            QueueLog traversal = store.openQueue("../../outside");
            QueueLog slash = store.openQueue("..\\..\\outside");
            QueueLog unicode = store.openQueue("中文.队列");

            List<Path> directories = List.of(
                    store.queueDirectory("orders"),
                    store.queueDirectory("../../outside"),
                    store.queueDirectory("..\\..\\outside"),
                    store.queueDirectory("中文.队列"));
            for (Path directory : directories) {
                assertEquals(root.toAbsolutePath().normalize(), directory.toAbsolutePath().normalize().getParent());
                assertTrue(Files.isDirectory(directory));
            }
            assertNotEquals(directories.get(1), directories.get(2));
            assertNotEquals(directories.get(0), directories.get(1));
            assertNotEquals(directories.get(3), directories.get(0));
            assertEquals(directories.get(0), store.queueDirectory("orders"));
        }

        try (LogStore reopened = new LogStore(root, LogConfig.defaults())) {
            Path sameName = reopened.queueDirectory("orders");
            reopened.close();
            try (LogStore third = new LogStore(root, LogConfig.defaults())) {
                assertEquals(third.queueDirectory("orders"), sameName,
                    "directory mapping must not depend on process-local state");
            }
        }
    }
}
