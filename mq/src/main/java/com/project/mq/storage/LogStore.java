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
    private final DeletionSync deletionSync;
    private final Map<String, QueueLog> queues = new LinkedHashMap<>();
    private volatile boolean closed;
    private final java.util.concurrent.atomic.AtomicLong retained = new java.util.concurrent.atomic.AtomicLong();
    private final java.util.concurrent.atomic.AtomicLong failureEpoch =
            new java.util.concurrent.atomic.AtomicLong();
    private final Object measurementLock = new Object();
    private final java.util.concurrent.ConcurrentMap<Path, Usage> usage = new java.util.concurrent.ConcurrentHashMap<>();
    private volatile long metadataBytes;
    private volatile boolean measurementFailed;

    public LogStore(Path root, LogConfig config) throws IOException {
        this(root, config, Files::deleteIfExists, DEFAULT_DELETION_SYNC);
    }

    LogStore(Path root, LogConfig config, FileDeleter fileDeleter) throws IOException {
        this(root, config, fileDeleter, DEFAULT_DELETION_SYNC);
    }

    LogStore(Path root, LogConfig config, FileDeleter fileDeleter, DeletionSync deletionSync)
            throws IOException {
        Objects.requireNonNull(root, "root");
        if (!Files.isDirectory(root)) Files.createDirectories(root);
        this.root = root.toRealPath();
        this.config = Objects.requireNonNull(config, "config");
        this.fileDeleter = Objects.requireNonNull(fileDeleter, "fileDeleter");
        this.deletionSync = Objects.requireNonNull(deletionSync, "deletionSync");
        reconcile();
    }

    public LogConfig config() {
        return config;
    }

    /** Constant-time pressure sample. Fail closed until the next successful inventory. */
    public long retainedLogBytes() {
        ensureOpen();
        return measurementFailed ? Long.MAX_VALUE : retained.get();
    }

    public long metadataBytes() {
        return metadataBytes;
    }

    private Usage usage(Path directory) {
        return usage.computeIfAbsent(directory, ignored -> new Usage());
    }

    // No filesystem operation holds this monitor. A concurrent mutation invalidates
    // the scan even when the write was subsequently rolled back.
    final class Usage {
        private long bytes;
        private long revision;
        private int writers;

        void failed() {
            synchronized (measurementLock) {
                failureEpoch.incrementAndGet();
                measurementFailed = true;
            }
        }

        synchronized void begin() {
            writers++;
            revision++;
        }

        synchronized void end(long delta) {
            writers--;
            revision++;
            bytes += delta;
            retained.addAndGet(delta);
        }

        long scan(Path directory) throws IOException {
            return scan(directory, false);
        }

        // QueueLog owns the single writer lock during recovery / rollback. Its
        // post-operation measurement supersedes any overlapping periodic sample.
        long scan(Path directory, boolean authoritative) throws IOException {
            long version;
            synchronized (this) {
                version = revision;
            }
            if (Files.isSymbolicLink(directory)) throw new IOException("linked queue directory " + directory);
            long data = 0;
            long metadata = 0;
            try (var files = Files.newDirectoryStream(directory)) {
                for (Path file : files) {
                    java.nio.file.attribute.BasicFileAttributes attrs;
                    try {
                        attrs = Files.readAttributes(file, java.nio.file.attribute.BasicFileAttributes.class,
                                LinkOption.NOFOLLOW_LINKS);
                    } catch (java.nio.file.NoSuchFileException replaced) {
                        // Checkpoint temps are routinely renamed during a live inventory.
                        if (!RETAINED_DATA_FILE.matcher(file.getFileName().toString()).matches()) continue;
                        synchronized (this) {
                            if (writers != 0 || revision != version) return metadata;
                        }
                        throw replaced;
                    }
                    if (attrs.isSymbolicLink()) throw new IOException("linked queue file " + file);
                    if (!attrs.isRegularFile()) continue;
                    if (RETAINED_DATA_FILE.matcher(file.getFileName().toString()).matches()) {
                        data += attrs.size();
                    } else {
                        metadata += attrs.size();
                    }
                }
            } catch (java.nio.file.NoSuchFileException vanished) {
                if (Files.exists(directory)) throw vanished;
                data = 0;
            }
            synchronized (this) {
                if (writers == 0 && (authoritative || revision == version)) {
                    retained.addAndGet(data - bytes);
                    bytes = data;
                    revision++;
                }
            }
            return metadata;
        }
    }

    /** Reconcile one queue at a time without taking the broker or store lock. */
    public void reconcile() throws IOException {
        long metadata = 0;
        long epoch;
        synchronized (measurementLock) {
            epoch = failureEpoch.get();
        }
        // A removed directory no longer appears in the enumeration. Recheck such
        // entries through Usage.scan so concurrent writers keep their revision guard.
        var unseen = new java.util.HashSet<>(usage.keySet());
        try (var directories = Files.newDirectoryStream(root)) {
            for (Path directory : directories) {
                if (QUEUE_DIRECTORY.matcher(directory.getFileName().toString()).matches()) {
                    unseen.remove(directory);
                    metadata += usage(directory).scan(directory);
                }
            }
            for (Path directory : unseen) {
                metadata += usage(directory).scan(directory);
            }
            metadataBytes = metadata;
            // A mutation failure that happened while this inventory was scanning may
            // belong to a directory already visited; only an epoch unchanged from the
            // start guarantees the scan observed (or supersedes) every failure.
            synchronized (measurementLock) {
                if (epoch == failureEpoch.get()) {
                    measurementFailed = false;
                }
            }
        } catch (IOException | RuntimeException failure) {
            synchronized (measurementLock) {
                failureEpoch.incrementAndGet();
                measurementFailed = true;
            }
            throw failure;
        }
    }

    private void refreshDirectory(Path directory) {
        try {
            usage(directory).scan(directory, true);
        } catch (IOException | RuntimeException failure) {
            synchronized (measurementLock) {
                failureEpoch.incrementAndGet();
                measurementFailed = true;
            }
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
        if (Files.isSymbolicLink(directory)) throw new IOException("linked queue directory " + directory);
        Files.createDirectories(directory);
        while (true) {
            try {
                QueueLog log;
                Usage current = usage(directory);
                current.begin();
                try {
                    log = new QueueLog(directory, config);
                } finally {
                    current.end(0);
                    refreshDirectory(directory);
                }
                log.attachUsage(current);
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

    /** Open and register as one store operation. A failed declaration may only
     * close a writer that it acquired itself. */
    public synchronized QueueLog openDurableQueue(QueueDefinition definition) throws IOException {
        String name = definition.name();
        QueueLog previous = queues.get(name);
        QueueLog opened = openQueue(name);
        try {
            registerDurableQueue(definition);
            return opened;
        } catch (IOException | RuntimeException failure) {
            if (opened != previous && queues.remove(name, opened)) {
                try {
                    opened.close();
                } catch (IOException closeFailure) {
                    failure.addSuppressed(closeFailure);
                }
            }
            throw failure;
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
        if (Files.isSymbolicLink(directory)) throw new IOException("linked queue directory " + directory);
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
        } else {
            // A previous attempt may have installed the metadata but failed to sync it.
            AckCheckpointFile.forceDirectory(directory);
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
        if (Files.isSymbolicLink(directory)) throw new IOException("linked queue directory " + directory);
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
        if (Files.isSymbolicLink(directory)) throw new IOException("linked queue directory " + directory);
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
        List<Path> candidates;
        try (var paths = Files.list(root)) {
            candidates = paths.filter(path -> QUEUE_DIRECTORY.matcher(path.getFileName().toString()).matches())
                    .sorted()
                    .toList();
        }
        List<Path> directories = new java.util.ArrayList<>();
        for (Path candidate : candidates) {
            if (Files.isSymbolicLink(candidate)) {
                throw new CorruptedLogException("linked queue directory " + candidate);
            }
            if (Files.isDirectory(candidate, LinkOption.NOFOLLOW_LINKS)) {
                directories.add(candidate);
            }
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
            if (Files.isSymbolicLink(directory)) {
                // The cached generation's path was replaced by a link. Never write the
                // tombstone through it; QueueLog additionally verifies lock ownership.
                throw new IOException("linked queue directory " + directory);
            }
            if (!Files.isDirectory(directory)) {
                queues.remove(queueName);
                existing.close();
                return;
            }
            // QueueLog verifies that this cached object is still the writer-lock owner
            // and writes the tombstone inside the same monitor. A stale cached log that
            // was closed directly must not write into a directory now owned by another store.
            boolean prepared;
            try {
                prepared = existing.prepareForDeletion(deletionSync);
            } catch (IOException | RuntimeException failure) {
                // prepareForDeletion creates the tombstone before forcing it. A force
                // failure can therefore leave the marker behind even though the call
                // throws. Report that outcome as tombstoned so no caller can keep using
                // the generation and startup recovery cannot delete data that is still
                // being accepted and confirmed as live.
                boolean markerExists;
                try {
                    markerExists = hasDeletionMarker(directory);
                } catch (IOException | RuntimeException inspectionFailure) {
                    failure.addSuppressed(inspectionFailure);
                    markerExists = false;
                }
                if (!markerExists) {
                    throw failure;
                }
                queues.remove(queueName, existing);
                try {
                    existing.close();
                } catch (IOException | RuntimeException closeFailure) {
                    failure.addSuppressed(closeFailure);
                }
                throw new DeletionTombstonedException(failure);
            }
            if (!prepared) {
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
        if (Files.isSymbolicLink(directory)) throw new IOException("linked queue directory " + directory);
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
        if (Files.isSymbolicLink(directory)) throw new IOException("linked queue directory " + directory);
        Usage current = usage(directory);
        current.begin();
        try {
            deleteFiles(directory, createMarkerIfMissing);
        } finally {
            current.end(0);
            refreshDirectory(directory);
        }
    }

    private void deleteFiles(Path directory, boolean createMarkerIfMissing) throws IOException {
        if (!Files.isDirectory(directory)) {
            return;
        }
        Path lockFile = directory.resolve(".lock");
        Path marker = directory.resolve(DELETION_MARKER);
        try (FileChannel channel = StorageFiles.open(lockFile,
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
                }
                // Force (creating it first when absent) the tombstone file and its queue
                // directory entry before any old data file can be unlinked. Re-forcing an
                // already present marker makes a retry after an earlier force failure
                // idempotent and completes the durability barrier it could not finish.
                writeDeletionMarker(directory, deletionSync);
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
                // The old data files are gone. Their directory removals must be durable
                // before the tombstone that authorizes them may be removed; a force
                // failure leaves the marker in place and makes the delete retryable.
                deletionSync.forceDirectory(directory);
                fileDeleter.deleteIfExists(marker);
                try {
                    // Removing the marker is itself a directory update. A failure here is
                    // propagated instead of being reported as a completed deletion.
                    deletionSync.forceDirectory(directory);
                } catch (IOException finalSyncFailure) {
                    // The unlink was not made durable and a crash could resurrect the
                    // marker. We still hold the directory deletion lock, so no new
                    // generation can have been opened; restore the tombstone before
                    // releasing it so the uncertain state is explicit and retryable.
                    try {
                        writeDeletionMarker(directory, deletionSync);
                    } catch (IOException restoreFailure) {
                        finalSyncFailure.addSuppressed(restoreFailure);
                    }
                    throw finalSyncFailure;
                }
            } finally {
                deletionLock.release();
            }
        }
    }

    /**
     * Caller holds either the queue writer lock or the directory deletion lock. Forces
     * the marker file and then its queue directory entry; every failure propagates.
     */
    static void writeDeletionMarker(Path directory) throws IOException {
        writeDeletionMarker(directory, DEFAULT_DELETION_SYNC);
    }

    /**
     * Idempotently writes and forces the regular tombstone file, then forces the queue
     * directory entry. Opening an existing marker re-forces both the file and the
     * directory, so retries complete an interrupted barrier even when the marker file
     * itself already exists. A force failure is never swallowed: no destructive step may
     * follow a marker or directory force that did not succeed.
     */
    static void writeDeletionMarker(Path directory, DeletionSync deletionSync) throws IOException {
        Objects.requireNonNull(directory, "directory");
        Objects.requireNonNull(deletionSync, "deletionSync");
        Path marker = directory.resolve(DELETION_MARKER);
        try (FileChannel markerChannel = FileChannel.open(marker,
                StandardOpenOption.CREATE, StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS)) {
            deletionSync.forceMarker(markerChannel);
        }
        // The marker's directory entry must be durable before any data file is unlinked.
        deletionSync.forceDirectory(directory);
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
        Exception first = null;
        for (QueueLog log : queues.values()) {
            try {
                log.close();
            } catch (IOException | RuntimeException failure) {
                if (first == null) {
                    first = failure;
                } else if (first != failure) {
                    first.addSuppressed(failure);
                }
            }
        }
        queues.clear();
        if (first instanceof IOException failure) throw failure;
        if (first instanceof RuntimeException failure) throw failure;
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
     * Package-private durability seam for the deletion barrier. Production force operations
     * use the real file channel and directory fsync; tests substitute a deterministic
     * implementation to inject force failures and observe ordering without adding
     * configuration to the production constructors.
     */
    interface DeletionSync {
        void forceMarker(FileChannel marker) throws IOException;

        void forceDirectory(Path directory) throws IOException;
    }

    static final DeletionSync DEFAULT_DELETION_SYNC = new DeletionSync() {
        @Override
        public void forceMarker(FileChannel marker) throws IOException {
            marker.force(true);
        }

        @Override
        public void forceDirectory(Path directory) throws IOException {
            AckCheckpointFile.forceDirectory(directory);
        }
    };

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
