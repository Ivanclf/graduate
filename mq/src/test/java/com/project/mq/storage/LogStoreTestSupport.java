package com.project.mq.storage;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Predicate;

/**
 * Test-only helpers for constructing a {@link LogStore} with an injectable deletion
 * failure predicate. Server-level cleanup-retry tests can use this without changing the
 * production API; the store still uses the package-private {@link LogStore.FileDeleter}
 * constructor that unit tests rely on.
 */
public final class LogStoreTestSupport {

    private LogStoreTestSupport() {
    }

    /**
     * Creates a store whose file deletion fails with {@code IOException("injected delete
     * failure")} whenever {@code failDelete.test(path)} is true. Every other path is
     * deleted normally with {@link Files#deleteIfExists(Path)}.
     */
    public static LogStore create(Path root, LogConfig config, Predicate<Path> failDelete)
            throws IOException {
        Objects.requireNonNull(failDelete, "failDelete");
        return new LogStore(root, config, path -> {
            if (failDelete.test(path)) {
                throw new IOException("injected delete failure");
            }
            return Files.deleteIfExists(path);
        });
    }

    /**
     * Creates a store whose first tombstone-file force fails after the marker has been
     * created. Later attempts use the real durability barrier, so a caller can prove that
     * the failed generation is retired and its cleanup is retryable.
     */
    public static LogStore createWithFailingFirstMarkerForce(Path root, LogConfig config)
            throws IOException {
        AtomicBoolean failFirst = new AtomicBoolean(true);
        LogStore.DeletionSync sync = new LogStore.DeletionSync() {
            @Override
            public void forceMarker(FileChannel marker) throws IOException {
                if (failFirst.compareAndSet(true, false)) {
                    throw new IOException("injected first marker force failure");
                }
                marker.force(true);
            }

            @Override
            public void forceDirectory(Path directory) throws IOException {
                AckCheckpointFile.forceDirectory(directory);
            }
        };
        return new LogStore(root, config, Files::deleteIfExists, sync);
    }
}
