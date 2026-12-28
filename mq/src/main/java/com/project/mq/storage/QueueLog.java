package com.project.mq.storage;

import com.project.mq.protocol.AmqpFrame;

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import java.util.zip.CRC32C;

/**
 * One queue's T05 segmented append log prototype.
 *
 * <p>A batch is a 16-byte big-endian envelope (version, payload length, message count,
 * CRC-32C) followed by complete AMQP content HEADER/BODY wire frames. The CRC covers
 * the first three envelope fields and the payload. All calls into a log are serialized;
 * {@code append} writes through a {@link FileChannel} to the operating-system page cache
 * and deliberately does not claim an fsync boundary (T06). Sequence numbers are
 * zero-based and contiguous.</p>
 *
 * <p>Only the newest segment is considered the recoverable tail. Truncated or otherwise
 * invalid batches at its end are removed as a whole; corruption in an older segment is
 * reported rather than silently deleting data. Sparse indexes are advisory and rebuilt
 * from data batches when missing, malformed or not exactly derived from the log.</p>
 *
 * <p>A queue directory has one active writer: construction holds an exclusive lock on
 * {@code .lock} until {@link #close()}. A failed append is truncated back to its previous
 * end and the append channel is reopened lazily on retry. If that rollback itself fails,
 * the instance is poisoned and rejects further I/O until it is closed and reopened.</p>
 *
 * <p>T07 adds an acknowledgement side-car: {@link #acknowledgeAll(long...)} records a
 * coalesced interval set in {@code ack.checkpoint}, never in the append-only data log.
 * The checkpoint is written to a temporary file, forced, atomically renamed and (on
 * POSIX) followed by a directory force; it is published only after all appended data it
 * references has been forced. Its exclusive low watermark can advance by whole segments
 * only, so a fully acknowledged leading segment is detached and unlinked without ever
 * modifying a batch. A crash leaves either the previous or the atomically published
 * checkpoint; recovery validates the complete disk image before truncating or deleting
 * anything.</p>
 */
public final class QueueLog implements AutoCloseable {

    public static final int FORMAT_VERSION = 1;
    public static final int BATCH_HEADER_BYTES = 16;
    public static final int INDEX_ENTRY_BYTES = 16;

    private static final int VERSION_OFFSET = 0;
    private static final int LENGTH_OFFSET = 4;
    private static final int COUNT_OFFSET = 8;
    private static final int CRC_OFFSET = 12;
    private static final Pattern SEGMENT_NAME = Pattern.compile("\\d{20}\\.log");
    private static final Pattern INDEX_FILE = Pattern.compile("\\d{20}\\.index(?:\\.tmp)?");
    private static final String LOCK_FILE_NAME = ".lock";

    private final Path directory;
    private final LogConfig config;
    private final CheckpointObserver checkpointObserver;
    private final CleanupDeleter cleanupDeleter;
    private final AppendWriteHook appendWriteHook;
    private final FileChannel lockChannel;
    private final List<Segment> segments = new ArrayList<>();
    private int deltasRemaining;
    private AckRanges acknowledged = new AckRanges();
    private final AckRanges deliveryAttempts = new AckRanges();
    private final java.util.Deque<Segment> obsoleteSegments = new java.util.ArrayDeque<>();
    private final java.util.Set<Segment> dirty = new java.util.LinkedHashSet<>();
    private Segment reading;
    private FileChannel reader;
    private long cursorSequence;
    private long cursorPosition;
    private ParsedBatch cached;
    /** Wire bytes of the decoded batch held in {@link #cached}; maintained for O(1) samples. */
    private volatile long cachedBytes;
    private long cachedFirst;
    private long validationOpens;
    private long validationDecodes;

    public long validationOpens() { return validationOpens; }
    public long validationDecodes() { return validationDecodes; }

    private long readOpens;
    private long readDecodes;

    public synchronized long readOpens() { return readOpens; }
    public synchronized long readDecodes() { return readDecodes; }

    /**
     * Decoded frame bytes retained by the sequential read cache, including returned items.
     * The value is maintained when the cache entry is installed or cleared so pressure
     * sampling does not have to walk every frame and can run without taking this monitor.
     */
    public long readCacheBytes() {
        return cachedBytes;
    }

    /** Release the sequential cursor, including any unread portion of a decoded batch. */
    public synchronized void releaseReadCursor() throws IOException {
        closeReader();
    }

    private void closeReader() throws IOException {
        cached = null;
        cachedBytes = 0;
        reading = null;
        if (reader != null) {
            reader.close();
            reader = null;
        }
    }
    private final RecoveryReport recoveryReport;
    private static final java.util.concurrent.ConcurrentHashMap<Path, QueueLog> LOCK_OWNERS =
            new java.util.concurrent.ConcurrentHashMap<>();
    private FileLock writerLock;
    private Object lockFileKey;
    private java.nio.file.attribute.FileTime lockCreationTime;
    private IOException poisoningFailure;
    private Segment active;
    private long nextSequence;
    /** Exclusive low watermark: all seq below it are acknowledged and their segments reclaimed. */
    private long reclaimedThrough;
    private boolean checkpointDirty;
    private boolean directoryEntryDirty;
    private boolean closed;
    private long forceInvocations;
    private long checkpointWrites;
    private long checkpointBytes;
    private long appendedBytes;

    /** Successful log and index writes since open, including reclaimed segments. */
    public synchronized long appendedBytes() { return appendedBytes; }

    /** Successful ack and delivery snapshots, excluding directory syncs. */
    public synchronized long checkpointWrites() { return checkpointWrites; }
    public synchronized long checkpointBytes() { return checkpointBytes; }
    private LogStore.Usage usage;

    synchronized void attachUsage(LogStore.Usage usage) {
        this.usage = usage;
    }

    private void repairUsage(Throwable failure) {
        if (usage == null) return;
        try {
            usage.scan(directory, true);
        } catch (IOException | RuntimeException scanFailure) {
            usage.failed();
            failure.addSuppressed(scanFailure);
        }
    }

    public QueueLog(Path directory, LogConfig config) throws IOException {
        this(directory, config, CheckpointObserver.NONE);
    }

    /** Package-private checkpoint-interruption seam used by deterministic recovery tests. */
    QueueLog(Path directory, LogConfig config, CheckpointObserver checkpointObserver) throws IOException {
        this(directory, config, checkpointObserver, Files::deleteIfExists, NO_WRITE_HOOK);
    }

    /** Package-private failure seams used by deterministic rollback tests. */
    QueueLog(Path directory, LogConfig config, CheckpointObserver checkpointObserver,
             CleanupDeleter cleanupDeleter, AppendWriteHook appendWriteHook) throws IOException {
        this.directory = Objects.requireNonNull(directory, "directory").toAbsolutePath().normalize();
        this.config = Objects.requireNonNull(config, "config");
        this.checkpointObserver = Objects.requireNonNull(checkpointObserver, "checkpointObserver");
        this.cleanupDeleter = Objects.requireNonNull(cleanupDeleter, "cleanupDeleter");
        this.appendWriteHook = Objects.requireNonNull(appendWriteHook, "appendWriteHook");
        Files.createDirectories(this.directory);
        Path lockPath = this.directory.resolve(LOCK_FILE_NAME);
        Object keyBeforeOpen = null;
        java.nio.file.attribute.FileTime creationBeforeOpen = null;
        try {
            java.nio.file.attribute.BasicFileAttributes before = Files.readAttributes(lockPath,
                    java.nio.file.attribute.BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
            keyBeforeOpen = before.fileKey();
            creationBeforeOpen = before.creationTime();
        } catch (java.nio.file.NoSuchFileException newLock) {
            // The open below creates the lock inode.
        }
        this.lockChannel = StorageFiles.open(lockPath,
                StandardOpenOption.CREATE, StandardOpenOption.WRITE);
        boolean constructed = false;
        try {
            synchronized (LOCK_OWNERS) {
                this.writerLock = tryAcquireWriterLock();
                LOCK_OWNERS.put(lockPath, this);
                java.nio.file.attribute.BasicFileAttributes lockAttributes = Files.readAttributes(lockPath,
                        java.nio.file.attribute.BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
                Object keyAfterOpen = lockAttributes.fileKey();
                if (keyBeforeOpen != null && !keyBeforeOpen.equals(keyAfterOpen)) {
                    throw new IOException("queue lock file was replaced during open: " + lockPath);
                }
                if (creationBeforeOpen != null
                        && !creationBeforeOpen.equals(lockAttributes.creationTime())) {
                    throw new IOException("queue lock file was replaced during open: " + lockPath);
                }
                this.lockFileKey = keyAfterOpen;
                this.lockCreationTime = lockAttributes.creationTime();
                if (!ownsCurrentLockFile(lockPath, keyAfterOpen, this.lockCreationTime)) {
                    throw new IOException("queue lock file was replaced during open: " + lockPath);
                }
            }
            if (LogStore.hasDeletionMarker(this.directory)) {
                throw new PendingDeletionException(this.directory);
            }
            AckCheckpointFile.Decoded recoveredCheckpoint = AckCheckpointFile.read(this.directory).orElse(null);
            AckCheckpoint checkpoint = recoveredCheckpoint == null ? null : recoveredCheckpoint.checkpoint();
            if (checkpoint != null) {
                this.reclaimedThrough = checkpoint.reclaimedThrough();
                this.acknowledged.addAll(checkpoint.acknowledgedRanges());
            }
            DeliveryCheckpoint deliveryCheckpoint = DeliveryCheckpointFile.read(this.directory).orElse(null);
            DurableEndCheckpoint durableEndCheckpoint = DurableEndCheckpointFile.read(this.directory).orElse(null);
            Recovery recovery = recover(checkpoint, deliveryCheckpoint, durableEndCheckpoint);
            this.segments.addAll(recovery.segments());
            this.nextSequence = recovery.nextSequence();
            this.recoveryReport = recovery.report();
            this.active = recovery.active();
            if (!recovery.segments().isEmpty()) {
                // A recovered segment's directory entry may never have been fsynced by the
                // previous process. Force the queue directory before a checkpoint can
                // publish a reference to that segment.
                this.directoryEntryDirty = true;
            }
            // Never append a delta behind bytes that recovery did not validate, behind a
            // legacy v1 snapshot, or after truncating a log tail. A clean v2 journal was
            // fully validated, so its next acknowledgement can keep appending 20-byte
            // deltas instead of paying for a complete snapshot + directory sync on reopen.
            boolean reusableJournal = recoveredCheckpoint != null && checkpoint != null
                    && recoveredCheckpoint.journaled() && !recoveredCheckpoint.discardedTail()
                    && recovery.report().discardedTailBytes() == 0
                    && recovery.nextSequence() >= checkpoint.nextSequence();
            this.deltasRemaining = reusableJournal
                    ? Math.max(0, recoveredCheckpoint.deltaBudget()
                            - recoveredCheckpoint.deltasUsed())
                    : 0;
            if (deliveryCheckpoint != null) {
                this.deliveryAttempts.addAll(deliveryCheckpoint.deliveryAttempts());
                this.deliveryAttempts.removeBelow(reclaimedThrough);
            }
            if (this.active != null) {
                this.active.appendChannel = StorageFiles.open(this.active.dataPath,
                        StandardOpenOption.READ, StandardOpenOption.WRITE);
            }
            constructed = true;
        } finally {
            if (!constructed) {
                releaseWriterLockQuietly();
            }
        }
    }

    /**
     * Appends one validated message as a single-message batch and returns its new seq.
     */
    public synchronized long append(MessageContent content) throws IOException {
        return appendBatch(List.of(Objects.requireNonNull(content, "content")));
    }

    /**
     * Appends messages in one envelope and returns the first assigned seq. The batch is
     * never split across segments. A write or index failure rolls the data segment back
     * to the previous end so a retry cannot expose a half batch or skip a sequence.
     */
    public synchronized long appendBatch(List<MessageContent> messages) throws IOException {
        ensureOpen();
        ensureNotPoisoned();
        Objects.requireNonNull(messages, "messages");
        if (messages.isEmpty()) {
            throw new IllegalArgumentException("a batch must contain at least one message");
        }
        List<MessageContent> contents = List.copyOf(messages);
        // A failed checkpoint write may already have been atomically published. Retry it
        // before choosing a segment so an old fully-acked active segment can never receive
        // a new message below the published low watermark.
        completePendingAckWork();
        byte[] batch = encodeBatch(contents);
        long firstSequence = nextSequence;
        long nextSequenceAfterAppend = Math.addExact(nextSequence, contents.size());

        boolean created = false;
        Segment target = active;
        boolean needsNewSegment = target == null || (target.size > 0
                && batch.length > config.maxSegmentBytes() - target.size);
        long nextMessageCount = needsNewSegment ? contents.size()
                : Math.addExact(target.messageCount, contents.size());
        if (needsNewSegment) {
            closeAppendChannel();
            target = new Segment(firstSequence, dataPath(firstSequence), indexPath(firstSequence));
            target.appendChannel = StorageFiles.open(target.dataPath,
                    StandardOpenOption.CREATE_NEW, StandardOpenOption.READ, StandardOpenOption.WRITE);
            created = true;
        }

        long start = target.size;
        boolean addIndex = target.indexes.isEmpty()
                || start - target.indexes.get(target.indexes.size() - 1).position >= config.indexIntervalBytes();
        IndexEntry newEntry = addIndex ? new IndexEntry(firstSequence, start) : null;
        long oldIndexSize = -1;
        if (usage != null) usage.begin();
        try {
            appendWriteHook.beforeWrite(target.dataPath, created, start);
            writeFullyAt(appendChannel(target), batch, start);
            if (newEntry != null) {
                try {
                    oldIndexSize = Files.exists(target.indexPath) ? Files.size(target.indexPath) : -1;
                    appendIndexEntry(target.indexPath, newEntry);
                } catch (IOException indexFailure) {
                    try {
                        if (oldIndexSize < 0) {
                            Files.deleteIfExists(target.indexPath);
                        } else if (Files.exists(target.indexPath)) {
                            try (FileChannel index = StorageFiles.open(target.indexPath, StandardOpenOption.WRITE)) {
                                index.truncate(oldIndexSize);
                            }
                        }
                    } catch (IOException restoreFailure) {
                        indexFailure.addSuppressed(restoreFailure);
                    }
                    throw indexFailure;
                }
            }
            target.size = start + batch.length;
            target.messageCount = nextMessageCount;
            if (newEntry != null) {
                target.indexes.add(newEntry);
            }
            if (created) {
                segments.add(target);
                active = target;
            }
            nextSequence = nextSequenceAfterAppend;
            if (created) {
                directoryEntryDirty = true;
            }
            dirty.add(target);
            long written = batch.length + (addIndex ? INDEX_ENTRY_BYTES : 0L);
            appendedBytes += written;
            if (usage != null) usage.end(written);
            return firstSequence;
        } catch (IOException | RuntimeException failure) {
            boolean rollbackFailed = false;
            boolean cleanupFailed = false;
            try {
                truncateAfterFailedAppend(target, start);
            } catch (IOException rollbackFailure) {
                rollbackFailed = true;
                failure.addSuppressed(rollbackFailure);
            }
            if (!created && !rollbackFailed && target.appendChannel != null
                    && !target.appendChannel.isOpen()) {
                target.appendChannel = null;
            }
            if (created) {
                try {
                    target.appendChannel.close();
                } catch (IOException closeFailure) {
                    failure.addSuppressed(closeFailure);
                }
                target.appendChannel = null;
                try {
                    cleanupDeleter.deleteIfExists(target.dataPath);
                } catch (IOException | RuntimeException deleteFailure) {
                    cleanupFailed = true;
                    failure.addSuppressed(deleteFailure);
                }
                try {
                    cleanupDeleter.deleteIfExists(target.indexPath);
                } catch (IOException | RuntimeException deleteFailure) {
                    cleanupFailed = true;
                    failure.addSuppressed(deleteFailure);
                }
            }
            if (usage != null) usage.end(0);
            repairUsage(failure);
            if (rollbackFailed || cleanupFailed) {
                markPoisoned(failure);
            }
            throw failure;
        }
    }

    /**
     * Reads exactly one reconstructed message by its zero-based seq using the sparse
     * index as a starting hint and then scanning complete batches.
     */
    public synchronized Optional<StoredMessage> read(long sequence) throws IOException {
        ensureOpen();
        ensureNotPoisoned();
        if (sequence < 0 || sequence >= nextSequence || sequence < reclaimedThrough) {
            return Optional.empty();
        }
        Segment segment = segmentFor(sequence);
        if (reading != segment || reader == null || !reader.isOpen()) {
            closeReader();
            reader = StorageFiles.open(segment.dataPath, StandardOpenOption.READ);
            readOpens++;
            reading = segment;
            cursorSequence = segment.baseSequence;
            cursorPosition = 0;
        }
        if (cached != null && sequence >= cachedFirst && sequence < cursorSequence) {
            MessageContent item = cached.messages().get((int) (sequence - cachedFirst));
            if (sequence + 1 == cursorSequence) {
                cached = null;
                cachedBytes = 0;
            }
            return Optional.of(new StoredMessage(sequence, item));
        }
        int low = 0;
        int high = segment.indexes.size();
        while (low + 1 < high) {
            int mid = (low + high) >>> 1;
            if (segment.indexes.get(mid).sequence <= sequence) low = mid;
            else high = mid;
        }
        IndexEntry start = segment.indexes.get(low);
        if (sequence < cursorSequence || start.sequence > cursorSequence) {
            cursorSequence = start.sequence;
            cursorPosition = start.position;
        }
        cached = null;
        cachedBytes = 0;
        try {
            while (cursorPosition < segment.size) {
                ParsedBatch parsed = readBatch(reader, cursorPosition, segment.size);
                readDecodes++;
                cachedFirst = cursorSequence;
                cursorSequence = Math.addExact(cursorSequence, parsed.messages().size());
                cursorPosition += BATCH_HEADER_BYTES + parsed.payloadLength();
                if (sequence < cursorSequence) {
                    if (sequence + 1 < cursorSequence) {
                        cached = parsed;
                        cachedBytes = decodedBytes(parsed);
                    }
                    return Optional.of(new StoredMessage(sequence, parsed.messages().get((int) (sequence - cachedFirst))));
                }
            }
        } catch (InvalidBatchException invalid) {
            throw new CorruptedLogException("cannot read seq " + sequence + " from segment "
                    + segment.dataPath.getFileName() + ": " + invalid.getMessage(), invalid);
        }
        throw new CorruptedLogException("seq " + sequence + " is inside the logged range but was not found in "
                + segment.dataPath.getFileName());
    }

    public synchronized long nextSequence() {
        return nextSequence;
    }

    public synchronized long messageCount() {
        return nextSequence;
    }

    /**
     * Logical bytes retained on disk for this generation: live and not-yet-unlinked
     * obsolete data segments plus their sparse index entries. It is an in-memory read of
     * the maintained segment accounting, not a directory walk. Checkpoints and metadata
     * are small side-cars and are deliberately excluded. {@link LogStore#retainedLogBytes()}
     * uses an on-disk scan instead so it also counts tombstoned files awaiting deletion.
     */
    public synchronized long retainedLogBytes() {
        long bytes = 0;
        for (Segment segment : segments) {
            bytes = Math.addExact(bytes, retainedBytes(segment));
        }
        for (Segment segment : obsoleteSegments) {
            bytes = Math.addExact(bytes, retainedBytes(segment));
        }
        return bytes;
    }

    private static long retainedBytes(Segment segment) {
        return Math.addExact(segment.size, (long) segment.indexes.size() * INDEX_ENTRY_BYTES);
    }

    public synchronized List<SegmentInfo> segments() {
        return segments.stream()
                .map(segment -> new SegmentInfo(segment.baseSequence, segment.messageCount,
                        segment.size, segment.indexes.size()))
                .toList();
    }

    /**
     * Forces every retained segment not yet known to be stable, including older segments
     * that have already been rolled. Newly appended batches are dirty; segments loaded or
     * repaired by recovery are conservatively dirty too until a force succeeds. This is
     * the data boundary used by the T06 durability benchmark: it calls
     * {@link FileChannel#force(boolean)} with metadata enabled on the data file(s). Sparse
     * indexes are advisory and are rebuilt from the data log when absent; index files and
     * directory entries are not forced by this call (checkpoint publication separately
     * syncs the directory on POSIX). A failed force leaves that segment and later dirty
     * segments eligible for a retry. Crash injection and the full recovery boundary are
     * left to T08.
     */
    public synchronized void forceData() throws IOException {
        ensureOpen();
        ensureNotPoisoned();
        for (Iterator<Segment> it = dirty.iterator(); it.hasNext();) {
            Segment segment = it.next();
            if (segment == active && segment.appendChannel != null) {
                FileChannel channel = segment.appendChannel;
                try {
                    forceInvocations++;
                    channel.force(true);
                } catch (IOException failure) {
                    // A closed channel (for example ClosedByInterruptException) can never
                    // recover by itself. Drop the stale pointer and leave unforced set so
                    // the next forceData call uses the independent-channel path below.
                    if (!channel.isOpen()) {
                        segment.appendChannel = null;
                    }
                    throw failure;
                }
            } else {
                try (FileChannel channel = StorageFiles.open(segment.dataPath, StandardOpenOption.WRITE)) {
                    forceInvocations++;
                    channel.force(true);
                }
            }
            it.remove();
        }
    }

    /**
     * Forces every dirty data segment and, on POSIX, the queue directory entry. Publisher
     * confirms for durable messages and delivery-attempt snapshots both use this stronger
     * boundary so a newly created segment cannot disappear before the state that references
     * it. Windows has no directory fsync; the NTFS metadata boundary remains documented.
     */
    public synchronized void forceDataAndDirectory() throws IOException {
        ensureOpen();
        ensureNotPoisoned();
        forceData();
        forceDirectoryIfNeeded();
    }

    private void forceDirectoryIfNeeded() throws IOException {
        if (directoryEntryDirty) {
            AckCheckpointFile.forceDirectory(directory);
            directoryEntryDirty = false;
        }
    }

    /** Number of FileChannel.force(true) invocations made by {@link #forceData()} on this log. */
    public synchronized long forceInvocations() {
        return forceInvocations;
    }

    /**
     * Makes the current log end durable before a positive publisher confirmation is sent.
     *
     * <p>Data and the directory entry are forced first, then a small independent checkpoint
     * records the end as a lower bound. Recovery may observe a longer log (for example a
     * newer unconfirmed append) but must reject a shorter one, including a whole newest
     * segment that silently disappeared. The checkpoint is deliberately a side-car so
     * older T05–T07 logs remain readable without inventing a durable publication.</p>
     */
    public synchronized void commitDurablePublication() throws IOException {
        ensureOpen();
        ensureNotPoisoned();
        forceDataAndDirectory();
        DurableEndCheckpointFile.write(directory, new DurableEndCheckpoint(nextSequence));
    }

    /**
     * Makes the fact that a manual-ack delivery was attempted durable before the broker
     * sends it. This only affects the {@code redelivered} flag after recovery: it is not
     * an acknowledgement and does not reclaim data. The snapshot is written only after all
     * data through {@link #nextSequence()} and the directory have been forced; a failed
     * write leaves the in-memory flag unchanged and propagates so the caller must not send
     * the message. Once recorded, the operation is idempotent until the sequence is
     * acknowledged or reclaimed.
     */
    public synchronized void recordDeliveryAttempt(long sequence) throws IOException {
        recordDeliveryAttempts(sequence);
    }

    /** Mark a caller-reserved delivery batch in one checkpoint before any send. */
    public synchronized void recordDeliveryAttempts(long... sequences) throws IOException {
        ensureOpen();
        ensureNotPoisoned();
        completePendingAckWork();
        for (long sequence : sequences) {
            if (sequence < reclaimedThrough || sequence >= nextSequence || acknowledged.contains(sequence)) {
                throw new IllegalArgumentException("delivery attempt outside live log: " + sequence);
            }
        }
        // Roll back precisely the newly inserted points on a failed atomic replace.
        // A retry must never treat a merely attempted checkpoint as durable.
        long[] added = new long[sequences.length];
        int changed = 0;
        try {
            for (long sequence : sequences) {
                if (deliveryAttempts.add(sequence)) added[changed++] = sequence;
            }
            if (changed == 0) return;
            DeliveryCheckpoint snapshot = new DeliveryCheckpoint(nextSequence, deliveryAttempts.ranges());
            forceDataAndDirectory();
            checkpointBytes += DeliveryCheckpointFile.write(directory, snapshot);
            checkpointWrites++;
        } catch (IOException | RuntimeException failure) {
            while (changed > 0) deliveryAttempts.remove(added[--changed]);
            throw failure;
        }
    }

    /** True for a retained sequence whose manual-ack delivery was durably attempted before. */
    public synchronized boolean wasDeliveryAttempted(long sequence) {
        if (sequence < reclaimedThrough || sequence >= nextSequence) {
            return false;
        }
        return deliveryAttempts.contains(sequence);
    }

    synchronized boolean isOpen() {
        return !closed;
    }

    /**
     * Marks one persisted message sequence as acknowledged and installs an atomic
     * acknowledgement checkpoint. Acknowledgement is idempotent: a sequence below the
     * reclaimed low watermark is already acknowledged, while an unassigned sequence is
     * rejected. The data log is never rewritten. A successful call may also delete whole
     * leading segments whose every sequence is now covered by the acknowledged prefix.
     *
     * <p>If checkpoint I/O fails, the in-memory acknowledgement remains recorded and the
     * next acknowledgement, append or close retries the write. The runtime low watermark
     * only advances after the atomic checkpoint write returns; after a crash the previous
     * or the new checkpoint is authoritative, never a partially written temporary.</p>
     */
    public synchronized void acknowledge(long sequence) throws IOException {
        acknowledgeAll(sequence);
    }

    /**
     * Records a batch of acknowledgements (for example {@code basic.ack multiple}) with
     * one checkpoint write. All sequences are validated before any in-memory state changes.
     */
    public synchronized void acknowledgeAll(long... sequences) throws IOException {
        acknowledgeRanges(List.of(), sequences);
    }

    /** Retry a dirty checkpoint or unfinished segment removal without requiring new traffic. */
    public synchronized void retryPendingAcknowledgements() throws IOException {
        ensureOpen();
        ensureNotPoisoned();
        completePendingAckWork();
    }

    /** The new checkpoint is visible, but sync or segment cleanup failed. */
    public static final class PurgeInstalledException extends IOException {
        PurgeInstalledException(Throwable cause) {
            super("purge checkpoint already installed", cause);
        }
    }

    public synchronized void purgeRanges(List<AckRange> ranges) throws IOException {
        ensureOpen();
        ensureNotPoisoned();
        completePendingAckWork();
        AckRanges previous = acknowledged;
        acknowledged = previous.copy();
        boolean[] installed = {false};
        try {
            acknowledgeRanges(ranges, stage -> {
                if (stage == CheckpointStage.AFTER_REPLACE) installed[0] = true;
                checkpointObserver.at(stage);
            }, new long[0]);
        } catch (IOException | RuntimeException failure) {
            if (installed[0]) throw new PurgeInstalledException(failure);
            acknowledged = previous;
            checkpointDirty = false;
            throw failure;
        }
    }

    /** One checkpoint for a purge, including cold ranges that have never entered memory. */
    public synchronized void acknowledgeRanges(List<AckRange> ranges, long... sequences) throws IOException {
        acknowledgeRanges(ranges, checkpointObserver, sequences);
    }

    private void acknowledgeRanges(List<AckRange> ranges, CheckpointObserver observer, long[] sequences)
            throws IOException {
        ensureOpen();
        ensureNotPoisoned();
        Objects.requireNonNull(sequences, "sequences");
        for (long sequence : sequences) {
            if (sequence < 0 || sequence >= nextSequence) {
                throw new IllegalArgumentException("acknowledgement sequence " + sequence
                        + " is outside [0, " + nextSequence + ")");
            }
        }
        for (AckRange range : ranges) {
            if (range.endExclusive() > nextSequence) throw new IllegalArgumentException("unknown sequence");
        }
        boolean changed = false;
        for (AckRange range : ranges) {
            if (range.endExclusive() > reclaimedThrough) {
                changed |= acknowledged.addRange(Math.max(reclaimedThrough, range.startInclusive()), range.endExclusive());
            }
        }
        for (long sequence : sequences) {
            if (sequence >= reclaimedThrough) {
                changed |= acknowledged.add(sequence);
            }
        }
        if (changed && !checkpointDirty && sequences.length == 1 && ranges.isEmpty()
                && deltasRemaining > 0 && nextReclaimBoundary() == reclaimedThrough) {
            // A failed or partial append must be followed by a full atomic replacement.
            checkpointDirty = true;
            forceDataAndDirectory();
            AckCheckpointFile.append(directory, nextSequence, sequences[0]);
            checkpointBytes += AckCheckpointFile.DELTA_BYTES;
            checkpointWrites++;
            deltasRemaining--;
            checkpointDirty = false;
            return;
        }
        if (changed) {
            checkpointDirty = true;
        }
        completePendingAckWork(observer);
    }

    /**
     * Returns true for an acknowledged retained sequence and for the already reclaimed
     * prefix. Sequences that were never assigned or are not acknowledged return false.
     */
    public synchronized boolean isAcknowledged(long sequence) {
        if (sequence < 0 || sequence >= nextSequence) {
            return false;
        }
        return sequence < reclaimedThrough || acknowledged.contains(sequence);
    }

    /** Sorted, coalesced acknowledged ranges above the reclaimed low watermark. */
    public synchronized List<AckRange> acknowledgedRanges() {
        return acknowledged.ranges();
    }

    /** Exclusive low watermark: sequences {@code [0, reclaimedThrough)} are acked and reclaimed. */
    public synchronized long reclaimedThrough() {
        return reclaimedThrough;
    }

    /**
     * Finishes acknowledgement work that may be pending after an earlier I/O failure.
     * Appends call this first because a checkpoint that was atomically published just
     * before its caller saw an error already includes the advanced low watermark.
     */
    private void completePendingAckWork() throws IOException {
        completePendingAckWork(checkpointObserver);
    }

    private void completePendingAckWork(CheckpointObserver observer) throws IOException {
        if (checkpointDirty) {
            // The checkpoint records nextSequence, including the unacknowledged tail. Its
            // atomic replacement may not become durable ahead of data that is still only
            // in the page cache, or a power loss could leave a checkpoint longer than the
            // recoverable log. Force every appended data segment first (the same boundary
            // as forceData); POSIX also needs the directory entry sync performed below.
            // A poisoned log fails inside forceData and leaves the in-memory acks pending.
            forceData();
            forceDirectoryIfNeeded();

            long snapshotBase = nextReclaimBoundary();
            AckCheckpoint snapshot = new AckCheckpoint(nextSequence, snapshotBase,
                    acknowledged.rangesFrom(snapshotBase));
            checkpointBytes += AckCheckpointFile.write(directory, snapshot, observer);
            deltasRemaining = AckCheckpointFile.deltaBudget(snapshot);
            checkpointWrites++;

            // The atomic replacement returned normally, so the snapshot is now authoritative.
            checkpointDirty = false;
            if (snapshotBase > reclaimedThrough) {
                reclaimedThrough = snapshotBase;
                acknowledged.removeBelow(snapshotBase);
                deliveryAttempts.removeBelow(reclaimedThrough);
                IOException detachFailure = detachObsoleteSegments(snapshotBase);
                if (detachFailure != null) {
                    try {
                        deleteObsoleteSegments();
                    } catch (IOException deleteFailure) {
                        detachFailure.addSuppressed(deleteFailure);
                    }
                    throw detachFailure;
                }
            }
        }
        if (!obsoleteSegments.isEmpty()) {
            deleteObsoleteSegments();
        }
    }

    /** The whole-segment boundary reached by the contiguous acknowledged prefix. */
    private long nextReclaimBoundary() {
        long contiguousAcknowledged = acknowledged.contiguousThrough(reclaimedThrough);
        long boundary = reclaimedThrough;
        for (Segment segment : segments) {
            long end = Math.addExact(segment.baseSequence, segment.messageCount);
            if (segment.baseSequence < boundary) {
                if (end > boundary) {
                    throw new IllegalStateException("segment " + segment.baseSequence
                            + " crosses the reclaimed low watermark " + boundary);
                }
                continue;
            }
            if (segment.baseSequence != boundary || end > contiguousAcknowledged) {
                break;
            }
            boundary = end;
        }
        return boundary;
    }

    /**
     * Removes reclaimed prefixes from the live segment list before any unlink. Closing the
     * old active append channel is part of detaching it; a close failure is returned so
     * the caller can still attempt the unlink and retry cleanup on a later operation.
     */
    private IOException detachObsoleteSegments(long newBase) {
        IOException failure = null;
        int index = 0;
        while (index < segments.size()) {
            Segment segment = segments.get(index);
            long end = Math.addExact(segment.baseSequence, segment.messageCount);
            if (segment.baseSequence >= newBase) break;
            if (end > newBase) {
                throw new IllegalStateException("cannot reclaim part of segment " + segment.baseSequence
                        + ": new low watermark is " + newBase);
            }
            index++;
            if (reading == segment) {
                try {
                    closeReader();
                } catch (IOException closeFailure) {
                    failure = closeFailure;
                }
            }
            obsoleteSegments.add(segment);
            if (segment == active) {
                active = null;
                FileChannel channel = segment.appendChannel;
                segment.appendChannel = null;
                if (channel != null) {
                    try {
                        channel.close();
                    } catch (IOException closeFailure) {
                        failure = closeFailure;
                    }
                }
            }
        }
        segments.subList(0, index).clear();
        return failure;
    }

    private void deleteObsoleteSegments() throws IOException {
        Iterator<Segment> remaining = obsoleteSegments.iterator();
        while (remaining.hasNext()) {
            Segment segment = remaining.next();
            // Stop at the first failure. Deleting a later segment after an earlier one
            // was left behind would create a hole below the checkpoint low watermark
            // that recovery would have to treat as corruption.
            if (usage != null) usage.begin();
            try {
                Files.deleteIfExists(segment.indexPath);
                Files.deleteIfExists(segment.dataPath);
                if (usage != null) usage.end(-retainedBytes(segment));
            } catch (IOException | RuntimeException failure) {
                if (usage != null) usage.end(0);
                if (Files.notExists(segment.indexPath)) segment.indexes.clear();
                repairUsage(failure);
                throw failure;
            }
            remaining.remove();
        }
    }

    public RecoveryReport recoveryReport() {
        return recoveryReport;
    }

    /**
     * Called by LogStore.deleteQueue for a cached log. Writes the deletion marker only
     * while this instance still owns the writer lock, so a closed stale cache entry
     * cannot tombstone a directory that another store has since reopened. Returns false
     * without side effects when this instance no longer owns the writer lock.
     */
    synchronized boolean prepareForDeletion() throws IOException {
        return prepareForDeletion(LogStore.DEFAULT_DELETION_SYNC);
    }

    synchronized boolean prepareForDeletion(LogStore.DeletionSync deletionSync) throws IOException {
        if (closed || writerLock == null || !writerLock.isValid()) {
            return false;
        }
        if (Files.isSymbolicLink(directory)) {
            throw new IOException("linked queue directory " + directory);
        }
        // A renamed/replaced queue directory keeps this object's writer lock valid on the
        // old inode while a new .lock is installed at the same path. Only tombstone the
        // directory this instance still owns.
        Path currentLock = directory.resolve(LOCK_FILE_NAME);
        java.nio.file.attribute.BasicFileAttributes currentAttributes = Files.readAttributes(currentLock,
                java.nio.file.attribute.BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
        if (!ownsCurrentLockFile(currentLock, currentAttributes.fileKey(), currentAttributes.creationTime())) {
            return false;
        }
        // A regular file is the only marker shape that may authorize cleanup. Check it
        // before opening the marker: opening a symlink with CREATE/WRITE would follow it
        // and could make a failed delete look like a committed tombstone later on.
        LogStore.hasDeletionMarker(directory);
        // Force the marker file and its directory entry while this instance still owns
        // the writer lock. A force failure propagates before the caller closes this log
        // or can unlink any data; an already created marker stays for an idempotent
        // retry that re-forces both the file and the directory entry.
        LogStore.writeDeletionMarker(directory, deletionSync);
        return true;
    }

    private boolean ownsCurrentLockFile(Path currentLock, Object currentKey,
                                        java.nio.file.attribute.FileTime currentCreationTime) {
        if (lockFileKey != null && currentKey != null) {
            return Objects.equals(lockFileKey, currentKey);
        }
        if (lockCreationTime != null && currentCreationTime != null
                && !lockCreationTime.equals(currentCreationTime)) {
            return false;
        }
        // Some filesystems do not expose a fileKey (notably Windows when the file is held
        // open). Fall back to a JVM-wide registry of the path currently owned by a live
        // writer so a stale cached instance cannot tombstone a replacement generation
        // opened by another LogStore in the same process.
        return LOCK_OWNERS.get(currentLock) == this;
    }

    @Override
    public synchronized void close() throws IOException {
        if (closed) {
            return;
        }
        IOException failure = null;
        boolean ownsLockPath = false;
        if (checkpointDirty || !obsoleteSegments.isEmpty()) {
            try {
                ownsLockPath = stillOwnsCurrentLockPath();
            } catch (IOException probeFailure) {
                failure = probeFailure;
            }
        }
        // The deletion marker makes this generation unreachable; its checkpoint must not
        // be resurrected while LogStore is wiping the directory.
        if (failure == null
                && !Files.isRegularFile(directory.resolve(LogStore.DELETION_MARKER), LinkOption.NOFOLLOW_LINKS)
                && (checkpointDirty || !obsoleteSegments.isEmpty())
                && ownsLockPath) {
            try {
                completePendingAckWork();
            } catch (IOException ackFailure) {
                failure = ackFailure;
            }
        }
        closed = true;
        try {
            closeReader();
        } catch (IOException closeFailure) {
            if (failure == null) failure = closeFailure;
            else failure.addSuppressed(closeFailure);
        }
        try {
            closeAppendChannel();
        } catch (IOException closeFailure) {
            if (failure == null) {
                failure = closeFailure;
            } else {
                failure.addSuppressed(closeFailure);
            }
        }
        try {
            releaseWriterLock();
        } catch (IOException lockFailure) {
            if (failure == null) {
                failure = lockFailure;
            } else {
                failure.addSuppressed(lockFailure);
            }
        }
        if (failure != null) {
            throw failure;
        }
    }

    private boolean stillOwnsCurrentLockPath() throws IOException {
        Path currentLock = directory.resolve(LOCK_FILE_NAME);
        try {
            java.nio.file.attribute.BasicFileAttributes current = Files.readAttributes(currentLock,
                    java.nio.file.attribute.BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
            return ownsCurrentLockFile(currentLock, current.fileKey(), current.creationTime());
        } catch (java.nio.file.NoSuchFileException missing) {
            return false;
        }
    }

    private void closeAppendChannel() throws IOException {
        Segment segment = active;
        active = null;
        if (segment == null || segment.appendChannel == null) {
            return;
        }
        FileChannel channel = segment.appendChannel;
        segment.appendChannel = null;
        channel.close();
    }

    private FileChannel appendChannel(Segment target) throws IOException {
        FileChannel channel = target.appendChannel;
        if (channel == null) {
            channel = StorageFiles.open(target.dataPath,
                    StandardOpenOption.READ, StandardOpenOption.WRITE);
            target.appendChannel = channel;
        }
        return channel;
    }

    private void truncateAfterFailedAppend(Segment target, long start) throws IOException {
        FileChannel channel = target.appendChannel;
        if (channel != null && channel.isOpen()) {
            channel.truncate(start);
            channel.force(true);
            return;
        }
        try (FileChannel reopened = StorageFiles.open(target.dataPath, StandardOpenOption.WRITE)) {
            reopened.truncate(start);
            reopened.force(true);
        }
    }

    private FileLock tryAcquireWriterLock() throws IOException {
        FileLock acquired;
        try {
            acquired = lockChannel.tryLock();
        } catch (OverlappingFileLockException alreadyLockedInThisJvm) {
            throw new IOException("queue log is already open for writing: " + directory,
                    alreadyLockedInThisJvm);
        }
        if (acquired == null) {
            throw new IOException("queue log is already open for writing: " + directory);
        }
        return acquired;
    }

    private void releaseWriterLock() throws IOException {
        synchronized (LOCK_OWNERS) {
            LOCK_OWNERS.remove(directory.resolve(LOCK_FILE_NAME), this);
        }
        FileLock lock = writerLock;
        writerLock = null;
        IOException failure = null;
        if (lock != null) {
            try {
                lock.release();
            } catch (IOException releaseFailure) {
                failure = releaseFailure;
            }
        }
        try {
            lockChannel.close();
        } catch (IOException closeFailure) {
            if (failure == null) {
                failure = closeFailure;
            } else {
                failure.addSuppressed(closeFailure);
            }
        }
        if (failure != null) {
            throw failure;
        }
    }

    private void releaseWriterLockQuietly() {
        try {
            releaseWriterLock();
        } catch (IOException ignored) {
            // Preserve the constructor's primary failure.
        }
    }

    private void ensureNotPoisoned() throws IOException {
        if (poisoningFailure != null) {
            throw new IOException("queue log is poisoned after a failed append rollback: " + directory,
                    poisoningFailure);
        }
    }

    private static long decodedBytes(ParsedBatch batch) {
        long bytes = 0;
        for (MessageContent message : batch.messages()) {
            for (AmqpFrame frame : message.frames()) {
                bytes += frame.wireSize();
            }
        }
        return bytes;
    }

    private void markPoisoned(Throwable rollbackFailure) {
        if (poisoningFailure == null) {
            poisoningFailure = new IOException("queue log is poisoned after a failed append rollback: "
                    + directory, rollbackFailure);
        }
    }

    private void ensureOpen() {
        if (closed) {
            throw new IllegalStateException("queue log is closed");
        }
    }

    private byte[] encodeBatch(List<MessageContent> messages) {
        int payloadLength = FrameLogCodec.encodedPayloadSize(messages, config.maxBatchBytes());
        if (payloadLength > config.maxBatchBytes()) {
            throw new IllegalArgumentException("batch payload exceeds the configured maximum");
        }
        byte[] batch = new byte[BATCH_HEADER_BYTES + payloadLength];
        ByteBuffer envelope = ByteBuffer.wrap(batch);
        envelope.putInt(FORMAT_VERSION);
        envelope.putInt(payloadLength);
        envelope.putInt(messages.size());
        FrameLogCodec.encodePayloadInto(messages, config.maxBatchBytes(), batch, BATCH_HEADER_BYTES);
        CRC32C crc = new CRC32C();
        crc.update(batch, 0, CRC_OFFSET);
        crc.update(batch, BATCH_HEADER_BYTES, payloadLength);
        ByteBuffer.wrap(batch).putInt(CRC_OFFSET, (int) crc.getValue());
        return batch;
    }

    private Segment segmentFor(long sequence) throws IOException {
        int low = 0;
        int high = segments.size();
        while (low < high) {
            int mid = (low + high) >>> 1;
            if (segments.get(mid).baseSequence <= sequence) low = mid + 1;
            else high = mid;
        }
        Segment found = low == 0 ? null : segments.get(low - 1);
        if (found == null || sequence >= found.baseSequence + found.messageCount) {
            throw new IOException("no segment contains seq " + sequence);
        }
        return found;
    }

    private Recovery recover(AckCheckpoint checkpoint, DeliveryCheckpoint deliveryCheckpoint,
                             DurableEndCheckpoint durableEndCheckpoint)
            throws IOException {
        long checkpointBase = checkpoint == null ? 0 : checkpoint.reclaimedThrough();
        long checkpointNext = checkpoint == null ? 0 : checkpoint.nextSequence();
        // A temp file is never authoritative. Remove whatever a crash left behind; the
        // previous or the atomically installed target checkpoint is the whole truth.
        Files.deleteIfExists(AckCheckpointFile.temporaryPath(directory));
        Files.deleteIfExists(DeliveryCheckpointFile.temporaryPath(directory));
        Files.deleteIfExists(DurableEndCheckpointFile.temporaryPath(directory));
        List<Path> paths = new ArrayList<>();
        try (Stream<Path> files = Files.list(directory)) {
            for (Path path : files.toList()) {
                if (!SEGMENT_NAME.matcher(path.getFileName().toString()).matches()) {
                    continue;
                }
                // A segment-named symlink or directory must fail recovery closed. Filtering
                // non-regular entries out would silently drop that generation and could let
                // this queue reopen at an earlier sequence or truncate a valid tail.
                if (!Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)) {
                    throw new CorruptedLogException("segment entry is not a regular file: "
                            + path.getFileName());
                }
                paths.add(path);
            }
        }
        paths.sort((left, right) -> left.getFileName().toString().compareTo(right.getFileName().toString()));

        int recoverableTail = -1;
        for (int index = 0; index < paths.size(); index++) {
            long baseSequence = parseBaseSequence(paths.get(index));
            if (baseSequence >= checkpointBase && Files.size(paths.get(index)) > 0) {
                recoverableTail = index;
            }
        }

        /*
         * Read-only preflight over every surviving segment, including those a committed
         * checkpoint now makes obsolete. Nothing below may truncate or unlink: a bad
         * checkpoint must fail closed and leave the disk image available for inspection.
         * Only the newest retained segment is allowed to have an incomplete tail; stale
         * segments were fully valid when the checkpoint covering them was published.
         *
         * Obsolete segments below checkpointBase may have holes: a previous cleanup can
         * fail after unlinking some of them. The checkpoint already authorizes deleting
         * all of them, so only the retained chain from checkpointBase must be contiguous.
         */
        List<ScannedSegment> scanned = new ArrayList<>();
        List<Path> obsolete = new ArrayList<>();
        for (int index = 0; index < paths.size(); index++) {
            Path dataPath = paths.get(index);
            long baseSequence = parseBaseSequence(dataPath);
            if (baseSequence < checkpointBase) {
                // The checkpoint already authorises deleting this whole generation. Its
                // payload is not part of the recovered state, so a leftover damaged or
                // partially cleaned segment must not block the queue from opening; it is
                // unlinked below once the retained chain has been validated.
                long nextBase = index + 1 < paths.size()
                        ? parseBaseSequence(paths.get(index + 1)) : Long.MAX_VALUE;
                if (nextBase <= checkpointBase) {
                    // The next segment's first sequence bounds this one without decoding it.
                    obsolete.add(dataPath);
                    continue;
                }
                if (nextBase != Long.MAX_VALUE) {
                    throw new CorruptedLogException("checkpoint low watermark " + checkpointBase
                            + " splits segment " + dataPath.getFileName()
                            + " (next segment starts at seq " + nextBase + ")");
                }
                // The newest segment has no successor to bound it. Validate its envelope
                // chain (accepting the usual torn tail) so a low watermark cannot point
                // into the middle of the only remaining segment.
                ScanResult scan = scanSegment(dataPath, baseSequence, true);
                long end = Math.addExact(baseSequence, scan.messageCount());
                if (end > checkpointBase) {
                    throw new CorruptedLogException("checkpoint low watermark " + checkpointBase
                            + " splits segment " + dataPath.getFileName() + " ending at seq " + end);
                }
                obsolete.add(dataPath);
                continue;
            }
            boolean retainedNewest = index == recoverableTail;
            ScanResult scan = scanSegment(dataPath, baseSequence, retainedNewest);
            scanned.add(new ScannedSegment(dataPath, indexPath(baseSequence), baseSequence, scan, retainedNewest));
        }

        long recoveredNext = checkpointBase;
        for (ScannedSegment segment : scanned) {
            long end = Math.addExact(segment.baseSequence(), segment.scan().messageCount());
            if (segment.baseSequence() < checkpointBase) {
                if (end > checkpointBase) {
                    throw new CorruptedLogException("checkpoint low watermark " + checkpointBase
                            + " splits segment " + segment.dataPath().getFileName() + " ending at seq " + end);
                }
                continue;
            }
            // A genuinely empty placeholder has no data to preserve and must not hide a
            // recoverable invalid tail in the preceding non-empty segment.
            if (segment.scan().bytes() == 0 && segment.scan().discardedTailBytes() == 0) {
                continue;
            }
            if (segment.baseSequence() != recoveredNext) {
                throw new CorruptedLogException("segment " + segment.dataPath().getFileName()
                        + " starts at seq " + segment.baseSequence()
                        + " but the previous retained log prefix ends at " + recoveredNext);
            }
            recoveredNext = end;
        }
        if (checkpoint != null && recoveredNext < checkpointNext) {
            throw new CorruptedLogException("acknowledgement checkpoint records next sequence "
                    + checkpointNext + " but the retained log ends at " + recoveredNext);
        }
        if (deliveryCheckpoint != null && deliveryCheckpoint.nextSequence() > recoveredNext) {
            throw new CorruptedLogException("delivery checkpoint records next sequence "
                    + deliveryCheckpoint.nextSequence() + " but the retained log ends at " + recoveredNext);
        }
        if (durableEndCheckpoint != null && durableEndCheckpoint.nextSequence() > recoveredNext) {
            throw new CorruptedLogException("durable end checkpoint records next sequence "
                    + durableEndCheckpoint.nextSequence() + " but the retained log ends at " + recoveredNext);
        }

        // Validation passed. A checkpoint below this low watermark authorises only fully
        // covered stale segments to be removed; unlink those and any orphaned indexes.
        for (Path dataPath : obsolete) {
            Files.deleteIfExists(indexPath(parseBaseSequence(dataPath)));
            Files.deleteIfExists(dataPath);
        }
        deleteReclaimedOrphanIndexes(checkpointBase);

        List<Segment> recovered = new ArrayList<>();
        long totalMessages = 0;
        int rebuilt = 0;
        int loaded = 0;
        long discarded = 0;
        Segment activeSegment = null;
        for (ScannedSegment scannedSegment : scanned) {
            if (scannedSegment.baseSequence() < checkpointBase) {
                continue;
            }
            ScanResult scan = scannedSegment.scan();
            discarded += scan.discardedTailBytes();
            if (scan.discardedTailBytes() > 0) {
                try (FileChannel writer = StorageFiles.open(scannedSegment.dataPath(), StandardOpenOption.WRITE)) {
                    writer.truncate(scan.bytes());
                }
            }
            if (scan.bytes() == 0) {
                Files.deleteIfExists(scannedSegment.indexPath());
                Files.deleteIfExists(scannedSegment.dataPath());
                continue;
            }

            List<IndexEntry> fromDisk = readIndex(scannedSegment.indexPath(), scan.bytes());
            Segment segment = new Segment(scannedSegment.baseSequence(), scannedSegment.dataPath(),
                    scannedSegment.indexPath());
            segment.messageCount = scan.messageCount();
            segment.size = scan.bytes();
            segment.indexes.addAll(scan.indexes());
            // Re-force repaired files and segments beyond proven durable boundaries.
            long forcedThrough = Math.max(checkpointNext,
                    durableEndCheckpoint == null ? 0 : durableEndCheckpoint.nextSequence());
            if (scan.discardedTailBytes() > 0 || segment.baseSequence + segment.messageCount > forcedThrough) {
                dirty.add(segment);
            }
            if (fromDisk != null && fromDisk.equals(scan.indexes())) {
                loaded++;
            } else {
                writeIndexAtomically(scannedSegment.indexPath(), scan.indexes());
                rebuilt++;
            }
            recovered.add(segment);
            totalMessages = Math.addExact(totalMessages, scan.messageCount());
            if (scannedSegment.retainedNewest()) {
                activeSegment = segment;
            }
        }

        RecoveryReport report = new RecoveryReport(recovered.size(), totalMessages, rebuilt, loaded, discarded);
        return new Recovery(recovered, recoveredNext, report, activeSegment);
    }

    private void deleteReclaimedOrphanIndexes(long checkpointBase) throws IOException {
        if (checkpointBase == 0) {
            return;
        }
        List<Path> candidates;
        try (Stream<Path> files = Files.list(directory)) {
            candidates = files.filter(Files::isRegularFile)
                    .filter(path -> INDEX_FILE.matcher(path.getFileName().toString()).matches())
                    .toList();
        }
        for (Path candidate : candidates) {
            try {
                long base = Long.parseLong(candidate.getFileName().toString().substring(0, 20));
                if (base < checkpointBase) {
                    Files.deleteIfExists(candidate);
                }
            } catch (NumberFormatException ignored) {
                // A 20-digit string beyond long range is not a segment this log created.
            }
        }
    }

    /**
     * Reads and validates a segment without modifying it. Only the newest retained
     * segment may return a valid prefix followed by an invalid tail; the caller applies
     * the actual truncate after checkpoint consistency has been verified.
     */
    private ScanResult scanSegment(Path dataPath, long baseSequence, boolean allowInvalidTail) throws IOException {
        long fileSize = Files.size(dataPath);
        long offset = 0;
        long messageCount = 0;
        long nextBatchSequence = baseSequence;
        List<IndexEntry> indexes = new ArrayList<>();
        try (FileChannel channel = StorageFiles.open(dataPath, StandardOpenOption.READ)) {
            validationOpens++;
            while (offset < fileSize) {
                ParsedBatch parsed;
                try {
                    parsed = readBatch(channel, offset, fileSize, allowInvalidTail);
                    validationDecodes++;
                } catch (InvalidBatchException invalid) {
                    if (!allowInvalidTail) {
                        throw new CorruptedLogException("sealed segment " + dataPath.getFileName()
                                + " is invalid at batch offset " + offset + ": " + invalid.getMessage(), invalid);
                    }
                    return new ScanResult(messageCount, offset, indexes, fileSize - offset);
                }
                if (indexes.isEmpty()
                        || offset - indexes.get(indexes.size() - 1).position >= config.indexIntervalBytes()) {
                    indexes.add(new IndexEntry(nextBatchSequence, offset));
                }
                int count = parsed.messages().size();
                nextBatchSequence = Math.addExact(nextBatchSequence, count);
                messageCount = Math.addExact(messageCount, count);
                offset += BATCH_HEADER_BYTES + parsed.payloadLength();
            }
        }
        return new ScanResult(messageCount, offset, indexes, 0);
    }

    private ParsedBatch readBatch(FileChannel channel, long offset, long limit) throws IOException {
        return readBatch(channel, offset, limit, true);
    }

    /**
     * Reads one batch envelope and payload. Sealed segments only need the envelope fields,
     * CRC and count during preflight; decoding every AMQP content frame there would make
     * recovery O(log size) with large temporary objects for data that is validated again
     * when it is actually read. The newest (possibly torn) segment still decodes fully.
     */
    private ParsedBatch readBatch(FileChannel channel, long offset, long limit, boolean decodeFrames)
            throws IOException {
        if (limit - offset < BATCH_HEADER_BYTES) {
            throw new InvalidBatchException("incomplete batch envelope: only " + (limit - offset) + " bytes");
        }
        byte[] envelope;
        byte[] payload;
        try {
            envelope = readExactly(channel, offset, BATCH_HEADER_BYTES);
            ByteBuffer header = ByteBuffer.wrap(envelope);
            int version = header.getInt(VERSION_OFFSET);
            int payloadLength = header.getInt(LENGTH_OFFSET);
            int messageCount = header.getInt(COUNT_OFFSET);
            int storedCrc = header.getInt(CRC_OFFSET);
            if (version != FORMAT_VERSION) {
                throw new InvalidBatchException("unsupported batch version " + version);
            }
            if (payloadLength <= 0) {
                throw new InvalidBatchException("invalid batch payload length " + payloadLength);
            }
            if (messageCount <= 0) {
                throw new InvalidBatchException("invalid message count " + messageCount);
            }
            if (payloadLength > limit - offset - BATCH_HEADER_BYTES) {
                throw new InvalidBatchException("batch payload declares " + payloadLength
                        + " bytes but only " + (limit - offset - BATCH_HEADER_BYTES) + " remain");
            }
            payload = readExactly(channel, offset + BATCH_HEADER_BYTES, payloadLength);
            CRC32C crc = new CRC32C();
            crc.update(envelope, 0, CRC_OFFSET);
            crc.update(payload);
            if ((int) crc.getValue() != storedCrc) {
                throw new InvalidBatchException("CRC-32C mismatch");
            }
            List<MessageContent> messages;
            if (decodeFrames) {
                try {
                    messages = FrameLogCodec.decodePayload(payload, messageCount);
                } catch (RuntimeException malformed) {
                    throw new InvalidBatchException("invalid AMQP content frames: " + malformed.getMessage(),
                            malformed);
                }
            } else {
                messages = java.util.Collections.nCopies(messageCount, (MessageContent) null);
            }
            return new ParsedBatch(messages, payloadLength);
        } catch (EOFException truncated) {
            throw new InvalidBatchException("batch ended before its declared length", truncated);
        }
    }

    private static byte[] readExactly(FileChannel channel, long position, int length) throws IOException {
        ByteBuffer target = ByteBuffer.allocate(length);
        long cursor = position;
        while (target.hasRemaining()) {
            int read = channel.read(target, cursor);
            if (read < 0) {
                throw new EOFException("unexpected end of log at offset " + cursor);
            }
            if (read == 0) {
                continue;
            }
            cursor += read;
        }
        return target.array();
    }

    private static void writeFullyAt(FileChannel channel, byte[] bytes, long position) throws IOException {
        ByteBuffer source = ByteBuffer.wrap(bytes);
        long cursor = position;
        while (source.hasRemaining()) {
            int written = channel.write(source, cursor);
            if (written == 0) {
                continue;
            }
            cursor += written;
        }
    }

    private static void appendIndexEntry(Path indexFile, IndexEntry entry) throws IOException {
        ByteBuffer bytes = ByteBuffer.allocate(INDEX_ENTRY_BYTES);
        bytes.putLong(entry.sequence);
        bytes.putLong(entry.position);
        bytes.flip();
        try (FileChannel channel = StorageFiles.open(indexFile,
                StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.APPEND)) {
            while (bytes.hasRemaining()) {
                channel.write(bytes);
            }
        }
    }

    private static List<IndexEntry> readIndex(Path indexFile, long segmentSize) throws IOException {
        if (!Files.isRegularFile(indexFile, LinkOption.NOFOLLOW_LINKS)) {
            return null;
        }
        byte[] bytes = StorageFiles.readAllBytes(indexFile);
        if (bytes.length == 0 || bytes.length % INDEX_ENTRY_BYTES != 0) {
            return null;
        }
        List<IndexEntry> entries = new ArrayList<>();
        long previousSequence = -1;
        long previousPosition = -1;
        ByteBuffer source = ByteBuffer.wrap(bytes);
        while (source.hasRemaining()) {
            long sequence = source.getLong();
            long position = source.getLong();
            if (sequence < 0 || sequence <= previousSequence || position <= previousPosition
                    || position < 0 || position >= segmentSize) {
                return null;
            }
            entries.add(new IndexEntry(sequence, position));
            previousSequence = sequence;
            previousPosition = position;
        }
        return List.copyOf(entries);
    }

    private static void writeIndexAtomically(Path indexFile, List<IndexEntry> entries) throws IOException {
        Path temporary = indexFile.resolveSibling(indexFile.getFileName() + ".tmp");
        ByteBuffer bytes = ByteBuffer.allocate(entries.size() * INDEX_ENTRY_BYTES);
        for (IndexEntry entry : entries) {
            bytes.putLong(entry.sequence);
            bytes.putLong(entry.position);
        }
        bytes.flip();
        try (FileChannel channel = StorageFiles.open(temporary, StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)) {
            while (bytes.hasRemaining()) {
                channel.write(bytes);
            }
            channel.force(true);
        }
        try {
            Files.move(temporary, indexFile, StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING);
        } catch (AtomicMoveNotSupportedException unsupported) {
            Files.move(temporary, indexFile, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    private long parseBaseSequence(Path dataPath) throws CorruptedLogException {
        Matcher matcher = SEGMENT_NAME.matcher(dataPath.getFileName().toString());
        if (!matcher.matches()) {
            throw new CorruptedLogException("invalid segment name " + dataPath.getFileName());
        }
        try {
            return Long.parseLong(dataPath.getFileName().toString().substring(0, 20));
        } catch (NumberFormatException overflow) {
            throw new CorruptedLogException("segment base sequence is out of range: " + dataPath.getFileName(),
                    overflow);
        }
    }

    private Path dataPath(long baseSequence) {
        return directory.resolve(String.format(java.util.Locale.ROOT, "%020d.log", baseSequence));
    }

    private Path indexPath(long baseSequence) {
        return directory.resolve(String.format(java.util.Locale.ROOT, "%020d.index", baseSequence));
    }

    private static final class Segment {
        private final long baseSequence;
        private final Path dataPath;
        private final Path indexPath;
        private final List<IndexEntry> indexes = new ArrayList<>();
        private long messageCount;
        private long size;
        private FileChannel appendChannel;

        private Segment(long baseSequence, Path dataPath, Path indexPath) {
            this.baseSequence = baseSequence;
            this.dataPath = dataPath;
            this.indexPath = indexPath;
        }
    }

    private record IndexEntry(long sequence, long position) {
    }

    private record ParsedBatch(List<MessageContent> messages, int payloadLength) {
    }

    private record ScanResult(long messageCount, long bytes, List<IndexEntry> indexes,
                              long discardedTailBytes) {
    }

    private record ScannedSegment(Path dataPath, Path indexPath, long baseSequence,
                                  ScanResult scan, boolean retainedNewest) {
    }

    private record Recovery(List<Segment> segments, long nextSequence, RecoveryReport report,
                            Segment active) {
    }

    @FunctionalInterface
    interface CleanupDeleter {
        boolean deleteIfExists(Path path) throws IOException;
    }

    @FunctionalInterface
    interface AppendWriteHook {
        void beforeWrite(Path dataPath, boolean created, long start) throws IOException;
    }

    private static final AppendWriteHook NO_WRITE_HOOK = (path, created, start) -> { };

    private static final class InvalidBatchException extends RuntimeException {
        private InvalidBatchException(String message) {
            super(message);
        }

        private InvalidBatchException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    /** The directory carries a pending deletion marker; it must be cleaned before reopening. */
    static final class PendingDeletionException extends IOException {
        private PendingDeletionException(Path directory) {
            super("queue log has a pending deletion marker: " + directory);
        }
    }
}
