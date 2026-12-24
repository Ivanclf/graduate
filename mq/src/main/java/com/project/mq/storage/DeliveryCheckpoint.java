package com.project.mq.storage;

import java.util.List;
import java.util.Objects;

/**
 * Durable attempt bits for manual-ack deliveries in the retained log window.
 *
 * <p>{@code nextSequence} is the log end observed when the snapshot was written. A
 * delivery is recorded here before it is sent; recovery uses the bit only to decide the
 * {@code redelivered} flag, never to decide whether a message is acknowledged.</p>
 */
record DeliveryCheckpoint(long nextSequence, List<AckRange> deliveryAttempts) {

    DeliveryCheckpoint {
        Objects.requireNonNull(deliveryAttempts, "deliveryAttempts");
        deliveryAttempts = List.copyOf(deliveryAttempts);
        if (nextSequence < 0) {
            throw new IllegalArgumentException("nextSequence must not be negative: " + nextSequence);
        }
        long previousEnd = 0;
        for (AckRange range : deliveryAttempts) {
            if (range.startInclusive() < previousEnd || range.endExclusive() > nextSequence) {
                throw new IllegalArgumentException("delivery attempt range " + range
                        + " is outside [0, " + nextSequence + ") or overlaps its predecessor");
            }
            previousEnd = range.endExclusive();
        }
    }
}
