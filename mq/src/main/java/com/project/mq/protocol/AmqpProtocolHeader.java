package com.project.mq.protocol;

import java.util.Arrays;
import java.util.HexFormat;
import java.util.Objects;

/**
 * The eight-byte, unframed greeting exchanged before AMQP frames begin.
 *
 * <p>AMQP 0-9-1 uses {@code 41 4D 51 50 00 00 09 01}: ASCII {@code "AMQP"} followed by
 * {@code 00 00 09 01}. Other eight-byte greetings are preserved so the server can
 * advertise its supported version and close, as required by protocol version
 * negotiation.</p>
 */
public final class AmqpProtocolHeader {

    public static final int SIZE = 8;

    private static final byte[] SUPPORTED_WIRE_BYTES = {
            'A', 'M', 'Q', 'P', 0x00, 0x00, 0x09, 0x01
    };

    /** The only greeting this server accepts. */
    public static final AmqpProtocolHeader AMQP_0_9_1 =
            new AmqpProtocolHeader(SUPPORTED_WIRE_BYTES.clone());

    private final byte[] wireBytes;

    public AmqpProtocolHeader(byte[] wireBytes) {
        Objects.requireNonNull(wireBytes, "wireBytes");
        if (wireBytes.length != SIZE) {
            throw new IllegalArgumentException(
                    "an AMQP protocol header must be exactly " + SIZE + " bytes, got " + wireBytes.length);
        }
        this.wireBytes = wireBytes.clone();
    }

    public byte[] wireBytes() {
        return wireBytes.clone();
    }

    public boolean isSupported() {
        return Arrays.equals(wireBytes, SUPPORTED_WIRE_BYTES);
    }

    @Override
    public String toString() {
        String wire = HexFormat.of().withUpperCase().formatHex(wireBytes);
        return isSupported()
                ? "AMQP 0-9-1 protocol header (" + wire + ")"
                : "unsupported AMQP protocol header (" + wire + ")";
    }
}
