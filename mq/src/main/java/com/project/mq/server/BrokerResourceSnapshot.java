package com.project.mq.server;

import java.lang.management.ManagementFactory;
import java.lang.management.MemoryUsage;

/**
 * Point-in-time, immutable T09 resource-monitor view. Broker quantities are accounted
 * values, not estimates of total JVM resident memory: retained bytes include message
 * payloads plus the documented per-message overhead, delivery bytes are the subset with
 * an incomplete or unacknowledged outbound delivery, and storage bytes are durable
 * log-plus-index bytes (absent when storage is not configured).
 */
public record BrokerResourceSnapshot(
        long retainedBytes,
        long retainedMessages,
        long deliveryOutstandingBytes,
        long storageBytes,
        long memoryHighWatermarkBytes,
        long memoryLowWatermarkBytes,
        long storageHighWatermarkBytes,
        long storageLowWatermarkBytes,
        long peakRetainedBytes,
        long peakDeliveryOutstandingBytes,
        long peakStorageBytes,
        long pressureEntries,
        long pressureExits,
        boolean backpressured,
        int pausedConnections,
        long heapUsedBytes,
        long heapCommittedBytes,
        long heapMaxBytes, long assemblingBytes) {

    /**
     * Stable single-line key=value form used by the periodic memory sampler. Keep keys
     * additive so existing experiment parsers remain compatible.
     */
    public String logLine() {
        return "retained_bytes=" + retainedBytes
                + " retained_messages=" + retainedMessages
                + " delivery_bytes=" + deliveryOutstandingBytes
                + " storage_bytes=" + storageBytes
                + " memory_high=" + memoryHighWatermarkBytes
                + " memory_low=" + memoryLowWatermarkBytes
                + " storage_high=" + storageHighWatermarkBytes
                + " storage_low=" + storageLowWatermarkBytes
                + " peak_retained_bytes=" + peakRetainedBytes
                + " peak_delivery_bytes=" + peakDeliveryOutstandingBytes
                + " peak_storage_bytes=" + peakStorageBytes
                + " pressure_entries=" + pressureEntries
                + " pressure_exits=" + pressureExits
                + " backpressured=" + backpressured
                + " paused_connections=" + pausedConnections
                + " heap_used_bytes=" + heapUsedBytes
                + " heap_committed_bytes=" + heapCommittedBytes
                + " heap_max_bytes=" + heapMaxBytes + " assembling_bytes=" + assemblingBytes;
    }

    static MemoryUsage heap() {
        return ManagementFactory.getMemoryMXBean().getHeapMemoryUsage();
    }
}
