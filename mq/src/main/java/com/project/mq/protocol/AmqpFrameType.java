package com.project.mq.protocol;

import java.util.Optional;

/** The four AMQP 0-9-1 frame types represented by the one-octet type field. */
public enum AmqpFrameType {
    METHOD(AmqpConstants.FRAME_METHOD),
    HEADER(AmqpConstants.FRAME_HEADER),
    BODY(AmqpConstants.FRAME_BODY),
    HEARTBEAT(AmqpConstants.FRAME_HEARTBEAT);

    private final int wireValue;

    AmqpFrameType(int wireValue) {
        this.wireValue = wireValue;
    }

    public int wireValue() {
        return wireValue;
    }

    public static Optional<AmqpFrameType> find(int wireValue) {
        for (AmqpFrameType type : values()) {
            if (type.wireValue == wireValue) {
                return Optional.of(type);
            }
        }
        return Optional.empty();
    }
}
