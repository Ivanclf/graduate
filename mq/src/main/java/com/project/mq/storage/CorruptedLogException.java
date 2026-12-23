package com.project.mq.storage;

import java.io.IOException;

/** A non-tail (sealed) segment is corrupt; it is not silently truncated during T05 recovery. */
public final class CorruptedLogException extends IOException {

    public CorruptedLogException(String message) {
        super(message);
    }

    public CorruptedLogException(String message, Throwable cause) {
        super(message, cause);
    }
}
