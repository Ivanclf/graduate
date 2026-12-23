package com.project.mq.storage;

import java.util.Objects;

/** A reconstructed message and its queue-local, zero-based monotonic sequence number. */
public record StoredMessage(long sequence, MessageContent content) {

    public StoredMessage {
        if (sequence < 0) {
            throw new IllegalArgumentException("sequence must not be negative: " + sequence);
        }
        Objects.requireNonNull(content, "content");
    }
}
