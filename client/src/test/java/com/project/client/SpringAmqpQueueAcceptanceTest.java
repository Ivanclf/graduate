package com.project.client;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.ShutdownSignalException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.amqp.AmqpException;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.rabbit.connection.CachingConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.rabbit.listener.SimpleMessageListenerContainer;

import java.nio.charset.StandardCharsets;
import java.util.Date;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * T03 acceptance against a separately started {@code mq} process. It uses only the real
 * Spring AMQP RabbitTemplate/RabbitAdmin/SimpleMessageListenerContainer and the bundled
 * RabbitMQ Java client; no test synthesizes frames for the interoperability path.
 */
@EnabledIfSystemProperty(named = "mq.acceptance.port", matches = "[0-9]+")
class SpringAmqpQueueAcceptanceTest {

    @Test
    void rabbitTemplateSendsAndPullsAMessagePreservingBodyAndBasicProperties() throws Exception {
        CachingConnectionFactory factory = factory();
        RabbitAdmin admin = new RabbitAdmin(factory);
        String queueName = unique("t03.pull");
        Queue queue = QueueBuilder.nonDurable(queueName).build();
        try {
            assertEquals(queueName, admin.declareQueue(queue));
            RabbitTemplate template = new RabbitTemplate(factory);
            byte[] payload = "hello from spring rabbit".getBytes(StandardCharsets.UTF_8);
            Date timestamp = new Date(1_700_000_000_000L);
            Message outbound = MessageBuilder.withBody(payload)
                    .setContentType("text/plain")
                    .setContentEncoding("UTF-8")
                    .setCorrelationId("corr-1")
                    .setReplyTo("reply.queue")
                    .setExpiration("60000")
                    .setMessageId("message-1")
                    .setTimestamp(timestamp)
                    .setType("event")
                    .setAppId("t03-client")
                    .setHeader("x-number", 42)
                    .setHeader("x-text", "header-value")
                    .setDeliveryMode(MessageDeliveryMode.NON_PERSISTENT)
                    .setPriority(3)
                    .build();
            System.out.println("ACCEPTANCE outbound_delivery_mode="
                    + outbound.getMessageProperties().getDeliveryMode()
                    + " outbound_priority=" + outbound.getMessageProperties().getPriority());

            template.send("", queueName, outbound);
            Message received = template.receive(queueName, 3_000);
            assertNotNull(received, "RabbitTemplate.receive must get the published message");
            assertArrayEquals(payload, received.getBody());
            MessageProperties actual = received.getMessageProperties();
            System.out.println("ACCEPTANCE received_delivery_mode=" + actual.getReceivedDeliveryMode()
                    + " received_priority=" + actual.getPriority()
                    + " received_timestamp=" + actual.getTimestamp());
            assertEquals("text/plain", actual.getContentType());
            assertEquals("UTF-8", actual.getContentEncoding());
            assertEquals("corr-1", actual.getCorrelationId());
            assertEquals("reply.queue", actual.getReplyTo());
            assertEquals("60000", actual.getExpiration());
            assertEquals("message-1", actual.getMessageId());
            assertEquals(timestamp, actual.getTimestamp());
            assertEquals("event", actual.getType());
            assertEquals("t03-client", actual.getAppId());
            assertEquals(42, ((Number) actual.getHeader("x-number")).intValue());
            assertEquals("header-value", actual.getHeader("x-text"));
            assertEquals(MessageDeliveryMode.NON_PERSISTENT, actual.getReceivedDeliveryMode());
            assertEquals(3, actual.getPriority());
            assertEquals("", actual.getReceivedExchange());
            assertEquals(queueName, actual.getReceivedRoutingKey());
            assertFalse(actual.getRedelivered());
            System.out.println("ACCEPTANCE pull_mode=true body_bytes=" + received.getBody().length
                    + " content_type=" + actual.getContentType()
                    + " headers_preserved=true delivery_mode=" + actual.getReceivedDeliveryMode());

            template.convertAndSend("", queueName, "converted string");
            Object converted = template.receiveAndConvert(queueName);
            assertInstanceOf(String.class, converted);
            assertEquals("converted string", converted);
            assertNull(template.receive(queueName), "basic.get-empty after the queue is drained");
            System.out.println("ACCEPTANCE rabbit_template_convert_send_receive=true get_empty=true");
        } finally {
            try {
                admin.deleteQueue(queueName);
            } finally {
                factory.destroy();
            }
        }
    }

    @Test
    void pushListenerReceivesMultipleMessagesWithPrefetchOneAndStopsCleanly() throws Exception {
        CachingConnectionFactory factory = factory();
        RabbitAdmin admin = new RabbitAdmin(factory);
        String queueName = unique("t03.push");
        Queue queue = QueueBuilder.nonDurable(queueName).build();
        RabbitTemplate template = new RabbitTemplate(factory);
        SimpleMessageListenerContainer container = new SimpleMessageListenerContainer(factory);
        BlockingQueue<Message> received = new LinkedBlockingQueue<>();
        try {
            assertEquals(queueName, admin.declareQueue(queue));
            container.setQueueNames(queueName);
            container.setPrefetchCount(1);
            container.setMessageListener(received::add);
            container.afterPropertiesSet();
            container.start();

            for (int index = 1; index <= 3; index++) {
                String body = "push-message-" + index;
                template.convertAndSend("", queueName, body);
                Message message = received.poll(8, TimeUnit.SECONDS);
                assertNotNull(message, "push consumer did not deliver " + body);
                assertEquals(body, new String(message.getBody(), StandardCharsets.UTF_8));
                assertEquals("text/plain", message.getMessageProperties().getContentType());
                assertEquals(queueName, message.getMessageProperties().getConsumerQueue());
                assertEquals("", message.getMessageProperties().getReceivedExchange());
                assertEquals(queueName, message.getMessageProperties().getReceivedRoutingKey());
                System.out.println("ACCEPTANCE push_message=" + body + " delivered=true");
            }
            assertNull(received.poll(500, TimeUnit.MILLISECONDS),
                    "prefetch=1 and three acknowledged deliveries must not duplicate messages");

            Properties during = admin.getQueueProperties(queueName);
            assertNotNull(during);
            assertEquals(0, ((Number) during.get("QUEUE_MESSAGE_COUNT")).intValue());
            assertEquals(1, ((Number) during.get("QUEUE_CONSUMER_COUNT")).intValue());
            System.out.println("ACCEPTANCE push_mode=true deliveries=3 duplicates=0 consumers=1 queued=0");
        } finally {
            container.stop();
            try {
                Properties afterStop = admin.getQueueProperties(queueName);
                if (afterStop != null) {
                    assertEquals(0, ((Number) afterStop.get("QUEUE_CONSUMER_COUNT")).intValue(),
                            "basic.cancel must remove the push consumer");
                    System.out.println("ACCEPTANCE push_cancelled=true consumers_after_stop=0");
                }
                admin.deleteQueue(queueName);
            } finally {
                container.destroy();
                factory.destroy();
            }
        }
    }

    @Test
    void nonemptyExchangePublishFails404AndRabbitAdminReportsThenRethrows540() throws Exception {
        CachingConnectionFactory factory = factory();
        RabbitAdmin admin = new RabbitAdmin(factory);
        RabbitTemplate template = new RabbitTemplate(factory);
        String queueName = unique("t03.error");
        String exchangeName = unique("t03.unsupported.exchange");
        Queue queue = QueueBuilder.nonDurable(queueName).build();
        try {
            assertEquals(queueName, admin.declareQueue(queue));
            Message message = MessageBuilder.withBody("not-routable-here".getBytes(StandardCharsets.UTF_8))
                    .setContentType("text/plain").build();

            // basic.publish has no reply. The server's asynchronous channel.close(404) is
            // observed either by send() itself or by the next synchronous RPC on that channel.
            RuntimeException publishError = null;
            try {
                template.send(exchangeName, "ignored", message);
                template.execute(channel -> {
                    channel.queueDeclarePassive(queueName);
                    return null;
                });
            } catch (RuntimeException expected) {
                publishError = expected;
            }
            assertNotNull(publishError,
                    "the asynchronous 404 must surface on the next synchronous channel operation");
            assertInstanceOf(AmqpException.class, publishError);
            AMQP.Channel.Close channelClose = amqpReason(publishError, AMQP.Channel.Close.class);
            assertNotNull(channelClose, exceptionChain(publishError));
            assertEquals(404, channelClose.getReplyCode());
            assertTrue(channelClose.getReplyText().contains("no exchange"), channelClose.getReplyText());
            System.out.println("ACCEPTANCE nonempty_exchange=true reply_code=404 reason="
                    + channelClose.getReplyText());

            // 404 is soft: RabbitTemplate obtains a fresh channel and the connection/queue remain usable.
            template.convertAndSend("", queueName, "after-channel-error");
            Object recovered = template.receiveAndConvert(queueName);
            assertEquals("after-channel-error", recovered,
                    "a channel-level 404 must not destroy the connection or queue");

            DirectExchange unsupported = new DirectExchange(exchangeName, false, false);
            AmqpException adminError = assertThrows(AmqpException.class,
                    () -> admin.declareExchange(unsupported),
                    "RabbitAdmin default ignoreDeclarationExceptions=false rethrows");
            System.out.println("ACCEPTANCE rabbit_admin_exception=" + adminError.getClass().getName()
                    + " chain=" + exceptionChain(adminError));
            AMQP.Connection.Close connectionClose = amqpReason(adminError, AMQP.Connection.Close.class);
            assertNotNull(connectionClose, exceptionChain(adminError));
            assertEquals(540, connectionClose.getReplyCode());
            assertTrue(connectionClose.getReplyText().contains("exchange.declare"),
                    connectionClose.getReplyText());
            assertNotNull(admin.getLastDeclarationExceptionEvent(),
                    "RabbitAdmin publishes an exception event before rethrowing");
            assertTrue(admin.getLastDeclarationExceptionEvent().getThrowable() instanceof AmqpException);
            System.out.println("ACCEPTANCE rabbit_admin_reported=true reply_code=540 rethrew=true"
                    + " exception_event=true");

            // The admin request killed its connection, but a new template operation reconnects.
            template.convertAndSend("", queueName, "after-connection-error");
            assertEquals("after-connection-error", template.receiveAndConvert(queueName));
            System.out.println("ACCEPTANCE recover_after_admin_540=true");
        } finally {
            try {
                admin.deleteQueue(queueName);
            } catch (RuntimeException ignoredCleanupFailure) {
                // A failed assertion above is the primary result; still destroy the pool below.
            } finally {
                factory.destroy();
            }
        }
    }

    @Test
    void queuesAreSharedByIndependentPublisherAndConsumerConnections() throws Exception {
        CachingConnectionFactory publisherFactory = factory();
        CachingConnectionFactory consumerFactory = factory();
        RabbitAdmin admin = new RabbitAdmin(publisherFactory);
        String queueName = unique("t03.shared");
        Queue queue = QueueBuilder.nonDurable(queueName).build();
        try {
            assertEquals(queueName, admin.declareQueue(queue));
            RabbitTemplate publisher = new RabbitTemplate(publisherFactory);
            RabbitTemplate consumer = new RabbitTemplate(consumerFactory);

            publisher.convertAndSend("", queueName, "published on connection A");
            assertEquals("published on connection A", consumer.receiveAndConvert(queueName, 3_000));

            consumer.convertAndSend("", queueName, "published on connection B");
            assertEquals("published on connection B", publisher.receiveAndConvert(queueName, 3_000));
            assertNull(publisher.receive(queueName));
            System.out.println("ACCEPTANCE shared_queue_across_connections=true");
        } finally {
            try {
                admin.deleteQueue(queueName);
            } finally {
                publisherFactory.destroy();
                consumerFactory.destroy();
            }
        }
    }

    private static CachingConnectionFactory factory() {
        int port = Integer.parseInt(System.getProperty("mq.acceptance.port"));
        CachingConnectionFactory factory = new CachingConnectionFactory("127.0.0.1", port);
        factory.setUsername("guest");
        factory.setPassword("guest");
        factory.setVirtualHost("/");
        return factory;
    }

    private static String unique(String prefix) {
        return prefix + "." + UUID.randomUUID().toString().replace("-", "");
    }

    private static ShutdownSignalException shutdown(Throwable failure) {
        return find(failure, ShutdownSignalException.class);
    }

    private static <T> T amqpReason(Throwable failure, Class<T> type) {
        ShutdownSignalException shutdown = shutdown(failure);
        if (shutdown == null) {
            return null;
        }
        Object reason = shutdown.getReason();
        return type.isInstance(reason) ? type.cast(reason) : null;
    }

    private static <T> T find(Throwable failure, Class<T> type) {
        for (Throwable current = failure; current != null; current = current.getCause()) {
            if (type.isInstance(current)) {
                return type.cast(current);
            }
            if (current.getCause() == current) {
                break;
            }
        }
        return null;
    }

    private static String exceptionChain(Throwable failure) {
        StringBuilder result = new StringBuilder();
        for (Throwable current = failure; current != null; current = current.getCause()) {
            if (!result.isEmpty()) {
                result.append(" <- ");
            }
            result.append(current.getClass().getName()).append(": ").append(current.getMessage());
            if (current.getCause() == current) {
                break;
            }
        }
        return result.toString();
    }
}
