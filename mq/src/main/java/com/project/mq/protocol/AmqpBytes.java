package com.project.mq.protocol;

import java.util.Arrays;

/**
 * Immutable value of an AMQP field-table {@code 'x'} byte-string. Decoded tables expose
 * this type instead of a raw {@code byte[]} so record/map equality and hashing compare
 * content rather than array identity.
 */
public final class AmqpBytes {

    private final byte[] value;

    public AmqpBytes(byte[] value) {
        this.value = Arrays.copyOf(value, value.length);
    }

    public byte[] bytes() {
        return value.clone();
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof AmqpBytes bytes && Arrays.equals(value, bytes.value);
    }

    @Override
    public int hashCode() {
        return Arrays.hashCode(value);
    }

    @Override
    public String toString() {
        return "AmqpBytes[" + value.length + " bytes]";
    }
}
