package com.project.client.pubsub;

import java.util.List;
import java.util.Objects;

/**
 * Deterministic client-side accounting for one client-fanout call.
 *
 * @param copies number of publish calls issued, one per subscriber target
 * @param bodyBytesPublished sum of message-body bytes across those publish calls; this
 *        intentionally excludes AMQP method/header/frame overhead
 * @param queueNames destination queues in the snapshot's registration order
 */
public record FanoutPublishResult(int copies, long bodyBytesPublished, List<String> queueNames) {

    public FanoutPublishResult {
        if (copies < 0) {
            throw new IllegalArgumentException("copies must not be negative");
        }
        if (bodyBytesPublished < 0) {
            throw new IllegalArgumentException("bodyBytesPublished must not be negative");
        }
        queueNames = List.copyOf(Objects.requireNonNull(queueNames, "queueNames"));
        if (copies != queueNames.size()) {
            throw new IllegalArgumentException("copies must equal the number of destination queues");
        }
    }
}
