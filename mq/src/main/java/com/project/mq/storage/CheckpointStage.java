package com.project.mq.storage;

/**
 * Observable points in the acknowledgement-checkpoint write protocol. The package-private
 * hook exists so tests can interrupt the process at each point; production never throws
 * from these stages.
 */
enum CheckpointStage {
    BEFORE_TEMP_OPEN,
    AFTER_TEMP_PARTIAL_WRITE,
    AFTER_TEMP_WRITE,
    AFTER_TEMP_FORCE,
    AFTER_REPLACE,
    AFTER_DIRECTORY_FORCE
}
