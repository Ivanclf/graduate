package com.project.mq.benchmark;

import io.netty.channel.FileRegion;
import io.netty.util.AbstractReferenceCounted;
import io.netty.util.IllegalReferenceCountException;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.WritableByteChannel;
import java.util.Objects;
import java.util.function.LongConsumer;

/**
 * A reference-counted positional slice of a caller-owned read-only FileChannel.
 *
 * <p>Unlike {@code DefaultFileRegion(File, ...)}, this does not open or close a channel per
 * frame. One channel can safely back many regions because every transfer is positional.
 * Releasing a region only drops its reference; the owner closes the shared channel after
 * all regions have been released.</p>
 */
final class SharedFileRegion extends AbstractReferenceCounted implements FileRegion {

    private final FileChannel file;
    private final long position;
    private final long count;
    private final LongConsumer transferredObserver;
    private final Runnable releaseObserver;
    private long transferred;

    SharedFileRegion(FileChannel file, long position, long count) {
        this(file, position, count, ignored -> { }, () -> { });
    }

    SharedFileRegion(FileChannel file, long position, long count,
                     LongConsumer transferredObserver, Runnable releaseObserver) {
        this.file = Objects.requireNonNull(file, "file");
        if (position < 0 || count <= 0 || position > Long.MAX_VALUE - count) {
            throw new IllegalArgumentException("invalid file region position/count: "
                    + position + "/" + count);
        }
        this.position = position;
        this.count = count;
        this.transferredObserver = Objects.requireNonNull(transferredObserver, "transferredObserver");
        this.releaseObserver = Objects.requireNonNull(releaseObserver, "releaseObserver");
    }

    @Override
    public long position() {
        return position;
    }

    @Override
    @SuppressWarnings("deprecation")
    public long transfered() {
        return transferred;
    }

    @Override
    public long transferred() {
        return transferred;
    }

    @Override
    public long count() {
        return count;
    }

    @Override
    public long transferTo(WritableByteChannel target, long requestedPosition) throws IOException {
        if (refCnt() <= 0) {
            throw new IllegalReferenceCountException(0);
        }
        if (requestedPosition < 0 || requestedPosition > count) {
            throw new IllegalArgumentException("requested transfer position " + requestedPosition
                    + " is outside region count " + count);
        }
        long remaining = count - requestedPosition;
        if (remaining == 0) {
            return 0L;
        }
        long written = file.transferTo(position + requestedPosition, remaining, target);
        if (written == 0 && file.size() < position + count) {
            throw new java.io.EOFException("file ended before the requested region was transferred");
        }
        if (written > 0) {
            transferred = Math.max(transferred, requestedPosition + written);
            transferredObserver.accept(written);
        }
        return Math.max(0L, written);
    }

    @Override
    public FileRegion retain() {
        super.retain();
        return this;
    }

    @Override
    public FileRegion retain(int increment) {
        super.retain(increment);
        return this;
    }

    @Override
    public FileRegion touch() {
        return this;
    }

    @Override
    public FileRegion touch(Object hint) {
        return this;
    }

    @Override
    protected void deallocate() {
        releaseObserver.run();
    }
}
