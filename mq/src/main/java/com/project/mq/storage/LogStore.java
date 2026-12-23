package com.project.mq.storage;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Root directory for per-queue logs. AMQP queue names are arbitrary shortstr values, so
 * they never become path components: a stable SHA-256 name is the only directory key.
 */
public final class LogStore implements AutoCloseable {

    private final Path root;
    private final LogConfig config;
    private final Map<String, QueueLog> queues = new LinkedHashMap<>();
    private boolean closed;

    public LogStore(Path root, LogConfig config) throws IOException {
        this.root = Objects.requireNonNull(root, "root").toAbsolutePath().normalize();
        this.config = Objects.requireNonNull(config, "config");
        Files.createDirectories(this.root);
    }

    public LogConfig config() {
        return config;
    }

    /** A deterministic, collision-resistant direct child of the store root. */
    public synchronized Path queueDirectory(String queueName) {
        Objects.requireNonNull(queueName, "queueName");
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256")
                    .digest(queueName.getBytes(StandardCharsets.UTF_8));
            return root.resolve("q-" + HexFormat.of().formatHex(digest));
        } catch (NoSuchAlgorithmException impossible) {
            throw new AssertionError("SHA-256 is required by every Java runtime", impossible);
        }
    }

    public synchronized QueueLog openQueue(String queueName) throws IOException {
        ensureOpen();
        QueueLog existing = queues.get(queueName);
        if (existing != null) {
            return existing;
        }
        Path directory = queueDirectory(queueName);
        Files.createDirectories(directory);
        QueueLog log = new QueueLog(directory, config);
        queues.put(queueName, log);
        return log;
    }

    @Override
    public synchronized void close() throws IOException {
        if (closed) {
            return;
        }
        closed = true;
        IOException first = null;
        for (QueueLog log : queues.values()) {
            try {
                log.close();
            } catch (IOException failure) {
                if (first == null) {
                    first = failure;
                } else {
                    first.addSuppressed(failure);
                }
            }
        }
        if (first != null) {
            throw first;
        }
    }

    private void ensureOpen() {
        if (closed) {
            throw new IllegalStateException("log store is closed");
        }
    }
}
