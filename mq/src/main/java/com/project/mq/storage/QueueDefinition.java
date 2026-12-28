package com.project.mq.storage;

import com.project.mq.protocol.AmqpCommand.QueueDeclare;
import com.project.mq.protocol.AmqpCommandCodec;

import java.util.Map;
import java.util.Objects;

/**
 * Durable queue declaration retained in {@code queue.meta}. Only durable queues have
 * this metadata; a durable declaration is assumed, while exclusivity, auto-delete and
 * validated AMQP arguments are stored verbatim so recovery reconstructs the same queue.
 */
public record QueueDefinition(String name, boolean exclusive, boolean autoDelete,
                              Map<String, Object> arguments) {

    public QueueDefinition {
        // Reuse the public AMQP constructor's shortstr and field-table validation and its
        // recursively immutable copy instead of maintaining a second argument schema.
        QueueDeclare validated = new QueueDeclare(1, 0, name, false, true, exclusive, autoDelete,
                false, arguments);
        name = validated.queue();
        arguments = validated.arguments();
        if (name.isEmpty()) {
            throw new IllegalArgumentException("a persisted queue name must not be empty");
        }
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof QueueDefinition definition)) {
            return false;
        }
        return name.equals(definition.name) && exclusive == definition.exclusive
                && autoDelete == definition.autoDelete
                && AmqpCommandCodec.fieldTableEquals(arguments, definition.arguments);
    }

    @Override
    public int hashCode() {
        return Objects.hash(name, exclusive, autoDelete) * 31
                + AmqpCommandCodec.fieldTableHash(arguments);
    }
}
