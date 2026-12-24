package com.project.mq.storage;

/**
 * The lowest log end that a completed durable publication has forced and published.
 *
 * <p>This is a lower-bound checkpoint, not a second log head: appends may legitimately
 * advance {@link QueueLog#nextSequence()} beyond it before another message is confirmed.
 * Recovery rejects an observed end below this value and accepts a larger one.</p>
 */
record DurableEndCheckpoint(long nextSequence) {
    DurableEndCheckpoint {
        if (nextSequence < 0) {
            throw new IllegalArgumentException("nextSequence must not be negative: " + nextSequence);
        }
    }
}
