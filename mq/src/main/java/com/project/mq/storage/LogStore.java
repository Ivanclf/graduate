package com.project.mq.storage;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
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

    /** Marker left in a queue directory while deletion is incomplete. */
    static final String DELETION_MARKER = ".deleting";

    private final Path root;
    private final LogConfig config;
    private final FileDeleter fileDeleter;
    private final Map<String, QueueLog> queues = new LinkedHashMap<>();
    private boolean closed;

    public LogStore(Path root, LogConfig config) throws IOException {
        this(root, config, Files::deleteIfExists);
    }

    LogStore(Path root, LogConfig config, FileDeleter fileDeleter) throws IOException {
        this.root = Objects.requireNonNull(root, "root").toAbsolutePath().normalize();
        this.config = Objects.requireNonNull(config, "config");
        this.fileDeleter = Objects.requireNonNull(fileDeleter, "fileDeleter");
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
        while (true) {
            try {
                QueueLog log = new QueueLog(directory, config);
                queues.put(queueName, log);
                return log;
            } catch (QueueLog.PendingDeletionException pending) {
                // QueueLog checked the marker while holding the writer lock and released
                // it. Finish *that* pending deletion; if another store already removed
                // the marker, deleteGeneration returns without touching its new log.
                deleteGeneration(queueName, false);
            }
        }
    }

    /**
     * Closes this store's live writer, removes it from the cache, then holds the queue's
     * exclusive directory lock while deleting its data/index generation. A writer owned by
     * another store or process makes deletion fail instead of unlinking live files. The
     * empty directory and its {@code .lock} inode are retained so the lock cannot be split
     * by a delete/reopen race; a later declaration starts again at sequence zero.
     *
     * <p>Before closing the writer or unlinking anything, this method writes a
     * {@value #DELETION_MARKER} marker while the live writer still owns the directory
     * lock. If closing or deleting fails midway, the marker stays behind and
     * {@link #openQueue(String)} finishes the cleanup before it may create a new
     * generation. QueueLog checks the same marker after acquiring the writer lock, so a
     * concurrent opener cannot race the check and recover old data.</p>
     */
    public synchronized void deleteQueue(String queueName) throws IOException {
        ensureOpen();
        Objects.requireNonNull(queueName, "queueName");
        Path directory = queueDirectory(queueName);
        QueueLog existing = queues.get(queueName);
        if (existing != null) {
            if (!Files.isDirectory(directory)) {
                queues.remove(queueName);
                existing.close();
                return;
            }
            // QueueLog verifies that this cached object is still the writer-lock owner
            // and writes the tombstone inside the same monitor. A stale cached log that
            // was closed directly must not write into a directory now owned by another store.
            if (!existing.prepareForDeletion()) {
                queues.remove(queueName);
                existing.close();
            } else {
                queues.remove(queueName);
                try {
                    existing.close();
                    deleteGeneration(queueName, false);
                } catch (IOException | RuntimeException failure) {
                    // The marker was written before any of these steps. Return an outcome
                    // tied to this call; observing the transient marker later would race
                    // with another store that completes the cleanup and removes it.
                    throw new DeletionTombstonedException(failure);
                }
                return;
            }
        }
        if (!Files.isDirectory(directory)) {
            return;
        }
        // No cached writer in this store: either finish a tombstoned deletion, or this
        // is an explicit delete of an unopened/stale generation, which keeps the old
        // deleteQueue contract by creating its marker under the directory lock first.
        deleteGeneration(queueName, true);
    }

    /**
     * Requires the caller to hold the store monitor. Acquires the directory's exclusive
     * lock and rechecks the marker under that lock. A missing marker means another store
     * already completed this cleanup; in that case nothing is deleted. When deleting,
     * every file except the lock and marker is removed, then the marker is removed last.
     */
    private void deleteGeneration(String queueName, boolean createMarkerIfMissing) throws IOException {
        Path directory = queueDirectory(queueName);
        if (!Files.isDirectory(directory)) {
            return;
        }
        Path lockFile = directory.resolve(".lock");
        Path marker = directory.resolve(DELETION_MARKER);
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
                if (!hasDeletionMarker(directory)) {
                    if (!createMarkerIfMissing) {
                        // Another store completed the pending cleanup and removed the
                        // marker (possibly creating a fresh generation). Do not touch it.
                        return;
                    }
                    writeDeletionMarker(directory);
                }
                List<Path> paths;
                try {
                    try (var walk = Files.walk(directory)) {
                        paths = walk.filter(path -> !path.equals(directory) && !path.equals(lockFile)
                                        && !path.equals(marker))
                                .sorted(Comparator.reverseOrder())
                                .toList();
                    }
                } catch (UncheckedIOException traversalFailure) {
                    throw traversalFailure.getCause();
                }
                IOException failure = null;
                for (Path path : paths) {
                    try {
                        fileDeleter.deleteIfExists(path);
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
                Files.deleteIfExists(marker);
            } finally {
                deletionLock.release();
            }
        }
    }

    /** Caller holds either the queue writer lock or the directory deletion lock. */
    static void writeDeletionMarker(Path directory) throws IOException {
        Path marker = directory.resolve(DELETION_MARKER);
        try (FileChannel markerChannel = FileChannel.open(marker,
                StandardOpenOption.CREATE, StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS)) {
            try {
                markerChannel.force(true);
            } catch (IOException forceFailure) {
                if (!Files.isRegularFile(marker, LinkOption.NOFOLLOW_LINKS)) {
                    throw forceFailure;
                }
            }
        }
    }

    /**
     * A deletion marker authorizes removing a whole generation only while it is the
     * regular file this code writes. A directory, symlink or other special object with
     * the same name is invalid state, not a tombstone: fail closed without deleting data.
     */
    static boolean hasDeletionMarker(Path directory) throws IOException {
        Path marker = directory.resolve(DELETION_MARKER);
        if (!Files.exists(marker, LinkOption.NOFOLLOW_LINKS)) {
            return false;
        }
        if (!Files.isRegularFile(marker, LinkOption.NOFOLLOW_LINKS)) {
            throw new CorruptedLogException("deletion marker is not a regular file: " + marker);
        }
        return true;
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

    @FunctionalInterface
    interface FileDeleter {
        boolean deleteIfExists(Path path) throws IOException;
    }

    /**
     * A delete attempt has written its tombstone, so the old generation must never be
     * reopened even if this particular attempt could not finish deleting its files.
     */
    public static final class DeletionTombstonedException extends IOException {
        private DeletionTombstonedException(Throwable cause) {
            super(cause.getMessage(), cause);
        }
    }
}
