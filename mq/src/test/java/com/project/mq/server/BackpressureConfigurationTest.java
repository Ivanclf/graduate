package com.project.mq.server;

import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class BackpressureConfigurationTest {

    @Test
    void defaultsEnableHysteresisForRetainedMemoryAndDurableStorage() {
        AmqpServerProperties properties = new AmqpServerProperties();

        assertEquals(64L * 1024 * 1024, properties.getMemoryHighWatermarkBytes());
        assertEquals(32L * 1024 * 1024, properties.getMemoryLowWatermarkBytes());
        assertEquals(32L * 1024 * 1024, properties.getStorageHighWatermarkBytes());
        assertEquals(24L * 1024 * 1024, properties.getStorageLowWatermarkBytes());
        assertEquals(Duration.ofSeconds(1), properties.getMemoryMonitorInterval());
        assertEquals(Duration.ofSeconds(60), properties.getMaxReadPause());
        assertEquals(Duration.ofSeconds(60), properties.getPendingContentTimeout());
        assertEquals(Duration.ofMinutes(5), properties.getPendingContentMaxDuration());
        properties.validate();
    }

    @Test
    void settingsAreConfigurableAndZeroIntervalDisablesOnlyPeriodicLogging() {
        AmqpServerProperties properties = new AmqpServerProperties();
        properties.setMemoryHighWatermarkBytes(4096);
        properties.setMemoryLowWatermarkBytes(2048);
        properties.setStorageHighWatermarkBytes(8192);
        properties.setStorageLowWatermarkBytes(4096);
        properties.setMemoryMonitorInterval(Duration.ZERO);
        properties.setMaxReadPause(Duration.ofMillis(250));
        properties.setPendingContentTimeout(Duration.ofMillis(750));
        properties.setPendingContentMaxDuration(Duration.ofSeconds(30));

        assertEquals(4096, properties.getMemoryHighWatermarkBytes());
        assertEquals(2048, properties.getMemoryLowWatermarkBytes());
        assertEquals(8192, properties.getStorageHighWatermarkBytes());
        assertEquals(4096, properties.getStorageLowWatermarkBytes());
        assertEquals(Duration.ZERO, properties.getMemoryMonitorInterval());
        assertEquals(Duration.ofMillis(250), properties.getMaxReadPause());
        assertEquals(Duration.ofMillis(750), properties.getPendingContentTimeout());
        assertEquals(Duration.ofSeconds(30), properties.getPendingContentMaxDuration());
        properties.validate();
    }

    @Test
    void invalidWatermarksAndIntervalsFailFast() {
        AmqpServerProperties negative = new AmqpServerProperties();
        negative.setMemoryHighWatermarkBytes(0);
        assertThrows(IllegalArgumentException.class, negative::validate);

        AmqpServerProperties equalMemory = new AmqpServerProperties();
        equalMemory.setMemoryHighWatermarkBytes(4096);
        equalMemory.setMemoryLowWatermarkBytes(4096);
        assertThrows(IllegalArgumentException.class, equalMemory::validate);

        AmqpServerProperties overLow = new AmqpServerProperties();
        overLow.setStorageHighWatermarkBytes(4096);
        overLow.setStorageLowWatermarkBytes(4096);
        assertThrows(IllegalArgumentException.class, overLow::validate);

        AmqpServerProperties negativeLow = new AmqpServerProperties();
        negativeLow.setMemoryLowWatermarkBytes(-1);
        assertThrows(IllegalArgumentException.class, negativeLow::validate);

        AmqpServerProperties negativeStorageLow = new AmqpServerProperties();
        negativeStorageLow.setStorageLowWatermarkBytes(-1);
        assertThrows(IllegalArgumentException.class, negativeStorageLow::validate);

        AmqpServerProperties negativeInterval = new AmqpServerProperties();
        negativeInterval.setMemoryMonitorInterval(Duration.ofMillis(-1));
        assertThrows(IllegalArgumentException.class, negativeInterval::validate);

        AmqpServerProperties hotLoop = new AmqpServerProperties();
        hotLoop.setMemoryMonitorInterval(Duration.ofNanos(1));
        assertThrows(IllegalArgumentException.class, hotLoop::validate,
                "a positive monitor interval must not turn the logger into a busy loop");

        AmqpServerProperties zeroPause = new AmqpServerProperties();
        zeroPause.setMaxReadPause(Duration.ZERO);
        assertThrows(IllegalArgumentException.class, zeroPause::validate);

        AmqpServerProperties negativePause = new AmqpServerProperties();
        negativePause.setMaxReadPause(Duration.ofSeconds(-1));
        assertThrows(IllegalArgumentException.class, negativePause::validate);

        AmqpServerProperties zeroContentTimeout = new AmqpServerProperties();
        zeroContentTimeout.setPendingContentTimeout(Duration.ZERO);
        assertThrows(IllegalArgumentException.class, zeroContentTimeout::validate);

        AmqpServerProperties negativeContentTimeout = new AmqpServerProperties();
        negativeContentTimeout.setPendingContentTimeout(Duration.ofSeconds(-1));
        assertThrows(IllegalArgumentException.class, negativeContentTimeout::validate);

        AmqpServerProperties oversizedContentTimeout = new AmqpServerProperties();
        oversizedContentTimeout.setPendingContentTimeout(Duration.ofSeconds(Long.MAX_VALUE));
        assertThrows(IllegalArgumentException.class, oversizedContentTimeout::validate);

        AmqpServerProperties zeroContentMaxDuration = new AmqpServerProperties();
        zeroContentMaxDuration.setPendingContentMaxDuration(Duration.ZERO);
        assertThrows(IllegalArgumentException.class, zeroContentMaxDuration::validate);

        AmqpServerProperties negativeContentMaxDuration = new AmqpServerProperties();
        negativeContentMaxDuration.setPendingContentMaxDuration(Duration.ofSeconds(-1));
        assertThrows(IllegalArgumentException.class, negativeContentMaxDuration::validate);

        AmqpServerProperties oversizedContentMaxDuration = new AmqpServerProperties();
        oversizedContentMaxDuration.setPendingContentMaxDuration(Duration.ofSeconds(Long.MAX_VALUE));
        assertThrows(IllegalArgumentException.class, oversizedContentMaxDuration::validate);
    }
}
