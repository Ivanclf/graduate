package com.project.mq.storage;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Root directory for per-queue logs. AMQP queue names are arbitrary shortstr values, so
 * they never become path components: a stable SHA-256 name is the only directory key.
 */
public final class LogStore implements AutoCloseable {

    private final Path root;
    private final LogConfig config;
    private final Map<String, QueueLog> queues = new LinkedHashMap<>();
    private boolean closed;

    public LogStore(Path root, LogConfig config) throws IOException {
        this.root = Objects.requireNonNull(root, "root").toAbsolutePath().normalize();
        this.config = Objects.requireNonNull(config, "config");
        Files.createDirectories(this.root);
    }

    public LogConfig config() {
        return config;
    }

    /** A deterministic, collision-resistant direct child of the store root. */
    public synchronized Path queueDirectory(String queueName) {
        Objects.requireNonNull(queueName, "queueName");
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256")
                    .digest(queueName.getBytes(StandardCharsets.UTF_8));
            return root.resolve("q-" + HexFormat.of().formatHex(digest));
        } catch (NoSuchAlgorithmException impossible) {
            throw new AssertionError("SHA-256 is required by every Java runtime", impossible);
        }
    }

    public synchronized QueueLog openQueue(String queueName) throws IOException {
        ensureOpen();
        QueueLog existing = queues.get(queueName);
        if (existing != null) {
            return existing;
        }
        Path directory = queueDirectory(queueName);
        Files.createDirectories(directory);
        QueueLog log = new QueueLog(directory, config);
        queues.put(queueName, log);
        return log;
    }

    /**
     * Closes this store's live writer, removes it from the cache, then holds the queue's
     * exclusive directory lock while deleting its data/index generation. A writer owned by
     * another store or process makes deletion fail instead of unlinking live files. The
     * empty directory and its {@code .lock} inode are retained so the lock cannot be split
     * by a delete/reopen race; a later declaration starts again at sequence zero.
     */
    public synchronized void deleteQueue(String queueName) throws IOException {
        ensureOpen();
        Objects.requireNonNull(queueName, "queueName");
        QueueLog existing = queues.remove(queueName);
        if (existing != null) {
            // If this fails, ownership is not confirmed; do not unlink anything.
            existing.close();
        }
        Path directory = queueDirectory(queueName);
        if (!Files.isDirectory(directory)) {
            return;
        }
        Path lockFile = directory.resolve(".lock");
        try (FileChannel channel = FileChannel.open(lockFile,
                StandardOpenOption.CREATE, StandardOpenOption.WRITE)) {
            FileLock deletionLock;
            try {
                deletionLock = channel.tryLock();
            } catch (OverlappingFileLockException alreadyOpenInThisJvm) {
                throw new IOException("queue log is already open for writing; refusing deletion: "
                        + directory, alreadyOpenInThisJvm);
            }
            if (deletionLock == null) {
                throw new IOException("queue log is already open for writing; refusing deletion: " + directory);
            }
            try {
                List<Path> paths;
                try (var walk = Files.walk(directory)) {
                    paths = walk.filter(path -> !path.equals(directory) && !path.equals(lockFile))
                            .sorted(Comparator.reverseOrder())
                            .toList();
                }
                IOException failure = null;
                for (Path path : paths) {
                    try {
                        Files.deleteIfExists(path);
                    } catch (IOException deleteFailure) {
                        if (failure == null) {
                            failure = deleteFailure;
                        } else {
                            failure.addSuppressed(deleteFailure);
                        }
                    }
                }
                if (failure != null) {
                    throw failure;
                }
            } finally {
                deletionLock.release();
            }
        }
    }

    @Override
    public synchronized void close() throws IOException {
        if (closed) {
            return;
        }
        closed = true;
        IOException first = null;
        for (QueueLog log : queues.values()) {
            try {
                log.close();
            } catch (IOException failure) {
                if (first == null) {
                    first = failure;
                } else {
                    first.addSuppressed(failure);
                }
            }
        }
        if (first != null) {
            throw first;
        }
    }

    private void ensureOpen() {
        if (closed) {
            throw new IllegalStateException("log store is closed");
        }
    }
}
