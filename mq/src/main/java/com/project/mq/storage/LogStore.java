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
import java.util.Optional;
import java.util.regex.Pattern;

/**
 * Root directory for per-queue logs. AMQP queue names are arbitrary shortstr values, so
 * they never become path components: a stable SHA-256 name is the only directory key.
 */
public final class LogStore implements AutoCloseable {

    /** Marker left in a queue directory while deletion is incomplete. */
    static final String DELETION_MARKER = ".deleting";
    private static final Pattern QUEUE_DIRECTORY = Pattern.compile("q-[0-9a-f]{64}");
    private static final Pattern RETAINED_DATA_FILE = Pattern.compile("\\d{20}\\.(?:log|index)");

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

    /**
     * Actual on-disk sizes of retained data segments and sparse index files under the
     * queue directories. The filesystem is authoritative rather than the cached map:
     * after a failed deletion the QueueLog has been removed from {@code queues} but its
     * tombstoned .log/.index files still consume storage until an unlink succeeds. Scan
     * depth is fixed at two levels and lock/metadata/checkpoint side-cars are excluded,
     * so this is a bounded directory walk rather than a recursive unbounded scan.
     */
    public synchronized long retainedLogBytes() {
        ensureOpen();
        try (var paths = Files.walk(root, 2)) {
            long bytes = 0;
            for (Path path : paths.toList()) {
                if (Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)
                        && RETAINED_DATA_FILE.matcher(path.getFileName().toString()).matches()) {
                    bytes = Math.addExact(bytes, Files.size(path));
                }
            }
            return bytes;
        } catch (IOException | UncheckedIOException failure) {
            throw new IllegalStateException("cannot measure retained durable log bytes under " + root,
                    failure);
        }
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
        if (existing != null && existing.isOpen()) {
            return existing;
        }
        if (existing != null) {
            queues.remove(queueName, existing);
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
     * Persists a recovered durable queue's declaration. The queue generation's metadata
     * is written through a forced temporary file and atomic rename before the declaration
     * is acknowledged to the publisher. Re-registering an identical declaration is
     * idempotent; changing flags or arguments of an existing generation is corruption,
     * not a silent redeclaration. The root directory is forced on POSIX so a newly created
     * queue directory entry is durable too.
     */
    public synchronized void registerDurableQueue(QueueDefinition definition) throws IOException {
        ensureOpen();
        Objects.requireNonNull(definition, "definition");
        Path directory = queueDirectory(definition.name());
        if (Files.exists(directory) && !Files.isDirectory(directory)) {
            throw new IOException("durable queue path is not a directory: " + directory);
        }
        Files.createDirectories(directory);
        if (Files.exists(directory.resolve(DELETION_MARKER), LinkOption.NOFOLLOW_LINKS)) {
            deleteGenerationAt(directory, false);
        }
        Optional<QueueDefinition> existing = QueueMetadataFile.read(directory);
        if (existing.isPresent() && !existing.get().equals(definition)) {
            throw new CorruptedLogException("durable queue metadata disagrees with declaration for '"
                    + definition.name() + "' in " + directory);
        }
        if (existing.isEmpty()) {
            if (hasGenerationWithoutMetadata(directory)) {
                throw new CorruptedLogException("queue.meta is missing for non-empty durable queue generation in "
                        + directory + "; refusing to adopt legacy data under a new declaration");
            }
            QueueMetadataFile.write(directory, definition);
        }
        Files.deleteIfExists(QueueMetadataFile.temporaryPath(directory));
        AckCheckpointFile.forceDirectory(root);
    }

    /**
     * Persists that a durable auto-delete queue has actually had a consumer. The fact is
     * kept in a separate CRC-protected lifecycle side-car so queue.meta remains readable
     * by older binaries and its declaration equality is unchanged.
     */
    public synchronized void markDurableQueueHadConsumer(String queueName) throws IOException {
        ensureOpen();
        Objects.requireNonNull(queueName, "queueName");
        Path directory = queueDirectory(queueName);
        QueueDefinition definition = QueueMetadataFile.read(directory)
                .orElseThrow(() -> new IOException("durable queue metadata is missing for '" + queueName + "'"));
        if (!definition.name().equals(queueName)) {
            throw new CorruptedLogException("durable queue metadata name '"
                    + definition.name() + "' does not match queue '" + queueName + "'");
        }
        QueueLifecycleFile.writeHadConsumer(directory);
    }

    /**
     * True only when the durable queue lifecycle side-car records a consumer. Missing
     * side-car state (including directories written by older binaries) returns false,
     * preferring to keep a queue over deleting it on an unknown historical lifecycle.
     */
    public synchronized boolean durableQueueHadConsumer(String queueName) throws IOException {
        ensureOpen();
        Objects.requireNonNull(queueName, "queueName");
        Path directory = queueDirectory(queueName);
        QueueDefinition definition = QueueMetadataFile.read(directory)
                .orElseThrow(() -> new IOException("durable queue metadata is missing for '" + queueName + "'"));
        if (!definition.name().equals(queueName)) {
            throw new CorruptedLogException("durable queue metadata name '"
                    + definition.name() + "' does not match queue '" + queueName + "'");
        }
        return QueueLifecycleFile.hadConsumer(directory);
    }

    /**
     * Reads all authoritative durable queue declarations under this root. Metadata is
     * optional only for directories that never became durable queues (for example a
     * directly opened T05/T07 log); a present but malformed file, or one filed under a
     * directory that is not the SHA-256 name of its declaration, fails recovery closed.
     */
    public synchronized List<QueueDefinition> durableQueueDefinitions() throws IOException {
        ensureOpen();
        List<Path> directories;
        try (var paths = Files.list(root)) {
            directories = paths.filter(Files::isDirectory)
                    .filter(path -> QUEUE_DIRECTORY.matcher(path.getFileName().toString()).matches())
                    .sorted()
                    .toList();
        }
        List<QueueDefinition> definitions = new java.util.ArrayList<>();
        for (Path directory : directories) {
            Path marker = directory.resolve(DELETION_MARKER);
            if (Files.exists(marker, LinkOption.NOFOLLOW_LINKS)) {
                // A delete that was interrupted after its forced tombstone must finish,
                // not resurrect the old declaration as a fresh empty queue on startup.
                deleteGenerationAt(directory, false);
                continue;
            }
            Optional<QueueDefinition> metadata = QueueMetadataFile.read(directory);
            if (metadata.isEmpty()) {
                if (hasGenerationWithoutMetadata(directory)) {
                    throw new CorruptedLogException("queue.meta is missing for non-empty durable queue generation in "
                            + directory + "; refusing to recover or overwrite an unidentifiable legacy generation");
                }
                continue;
            }
            QueueDefinition definition = metadata.get();
            if (!queueDirectory(definition.name()).equals(directory.toAbsolutePath().normalize())) {
                throw new CorruptedLogException("durable queue metadata name '" + definition.name()
                        + "' does not match its hash directory " + directory.getFileName());
            }
            definitions.add(definition);
        }
        return List.copyOf(definitions);
    }

    /**
     * A durable generation leaves data, index or checkpoint artifacts. A directory with
     * only its stable lock inode (and possibly an uncommitted metadata temp) has never
     * committed a durable generation and may be adopted by the first real declaration.
     * Non-empty artifacts without {@code queue.meta} are deliberately fail-closed: T05/T07
     * logs did not record their queue name or attributes, so silently choosing the next
     * declaration would mix two generations and resurrect unacknowledged old messages.
     */
    private static boolean hasGenerationWithoutMetadata(Path directory) throws IOException {
        try (var entries = Files.list(directory)) {
            return entries.anyMatch(path -> {
                String name = path.getFileName().toString();
                return !name.equals(".lock") && !name.equals(QueueMetadataFile.TEMP_FILE_NAME);
            });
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
        deleteGenerationAt(queueDirectory(queueName), createMarkerIfMissing);
    }

    private void deleteGenerationAt(Path directory, boolean createMarkerIfMissing) throws IOException {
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
