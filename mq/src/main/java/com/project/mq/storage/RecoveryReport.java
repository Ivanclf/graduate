package com.project.mq.storage;

/** What startup found after validating every persisted batch and index. */
public record RecoveryReport(int segments, long messages, int indexesRebuilt, int indexesLoaded,
                             long discardedTailBytes) {
}
