package com.project.mq.protocol;

/**
 * AMQP 0-9-1 wire constants used by the frame prototype.
 *
 * <p>Frame and reply-code values come from the bundled
 * {@code amqp-rabbitmq-0.9.1.json}; {@code AmqpMethodCatalogTest} checks the Java constants
 * against that file. {@link #DEFAULT_FRAME_MAX} is the RabbitMQ tune default recorded in
 * {@code doc/amqp.md}; the effective value is negotiated during connection.tune.</p>
 */
public final class AmqpConstants {

    public static final int FRAME_METHOD = 1;
    public static final int FRAME_HEADER = 2;
    public static final int FRAME_BODY = 3;
    public static final int FRAME_HEARTBEAT = 8;

    public static final int FRAME_MIN_SIZE = 8192;
    public static final int FRAME_END = 0xCE;

    public static final int REPLY_FRAME_ERROR = 501;
    public static final String REPLY_FRAME_ERROR_NAME = "FRAME-ERROR";

    /** type(1) + channel(2) + size(4). */
    public static final int FRAME_HEADER_SIZE = 7;
    /** frame header(7) + frame-end(1). */
    public static final int FRAME_OVERHEAD = 8;

    /** Largest channel number representable by the unsigned short channel field. */
    public static final int MAX_CHANNEL_ID = 0xFFFF;

    /** RabbitMQ's documented initial frame-max; a later tune negotiation supplies the real limit. */
    public static final int DEFAULT_FRAME_MAX = 131_072;

    private AmqpConstants() {
    }
}
