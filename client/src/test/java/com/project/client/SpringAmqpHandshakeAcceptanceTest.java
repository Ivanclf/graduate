package com.project.client;

import com.rabbitmq.client.Channel;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.amqp.rabbit.connection.CachingConnectionFactory;
import org.springframework.amqp.rabbit.connection.Connection;
import org.springframework.amqp.rabbit.connection.RabbitUtils;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * T02 acceptance: a real Spring AMQP {@link CachingConnectionFactory}, using its
 * RabbitMQ Java client transport, must finish the AMQP handshake with the local
 * {@code mq} server, open a channel, keep it alive through negotiated heartbeats,
 * and close both channel and connection cleanly.
 *
 * <p>With the default CHANNEL cache mode Spring's {@code Channel.close()} is a logical
 * close that returns the proxy to the cache; physical {@code channel.close} and
 * {@code connection.close} frames are produced when the factory is destroyed. The
 * explicit physical-close test uses Spring AMQP's public
 * {@link RabbitUtils#setPhysicalCloseRequired(Channel, boolean)} hook to exercise the
 * channel close handshake immediately.</p>
 *
 * <p>This test is disabled in ordinary builds because it needs a running broker.
 * The acceptance command passes {@code -Dmq.acceptance.port=<port>} and points at
 * a server started by this repository.</p>
 */
@EnabledIfSystemProperty(named = "mq.acceptance.port", matches = "[0-9]+")
class SpringAmqpHandshakeAcceptanceTest {

    private static final long HEARTBEAT_IDLE_WINDOW_MILLIS = 5_200L;

    @Test
    void defaultFactoryConnectsOpensChannelAndReleasesBothNormally() throws Exception {
        int port = Integer.parseInt(System.getProperty("mq.acceptance.port"));
        CachingConnectionFactory factory = new CachingConnectionFactory("127.0.0.1", port);
        factory.setUsername("guest");
        factory.setPassword("guest");
        factory.setVirtualHost("/");
        Connection connection = null;
        try {
            connection = factory.createConnection();
            assertTrue(connection.isOpen());
            Channel channel = connection.createChannel(false);
            assertTrue(channel.isOpen());
            assertEquals(1, channel.getChannelNumber());

            Map<String, Object> serverProperties = connection.getDelegate().getServerProperties();
            String springAmqpVersion = CachingConnectionFactory.class.getPackage().getImplementationVersion();
            String rabbitClientVersion =
                    com.rabbitmq.client.ConnectionFactory.class.getPackage().getImplementationVersion();
            assertEquals("4.2.0", springAmqpVersion);
            assertEquals("5.37.1", rabbitClientVersion);
            assertEquals("mq", String.valueOf(serverProperties.get("product")));
            assertEquals(60, connection.getDelegate().getHeartbeat());
            System.out.println("ACCEPTANCE spring_amqp_version=" + springAmqpVersion);
            System.out.println("ACCEPTANCE rabbitmq_client_version=" + rabbitClientVersion);
            System.out.println("ACCEPTANCE server_product=" + serverProperties.get("product"));
            System.out.println("ACCEPTANCE negotiated_heartbeat=" + connection.getDelegate().getHeartbeat());
            System.out.println("ACCEPTANCE channel_open=true channel=" + channel.getChannelNumber()
                    + " negotiation=default");

            // Default CacheMode.CHANNEL: these are logical Spring closes (return to cache).
            channel.close();
            connection.close();
            System.out.println("ACCEPTANCE logical_close_requested=true");
        } finally {
            // Factory shutdown physically closes cached channels and connections, which is
            // the wire channel.close / channel.close-ok / connection.close / close-ok sequence.
            factory.destroy();
        }
        assertFalse(connection.isOpen(), "Spring proxy must be closed after factory shutdown");
        System.out.println("ACCEPTANCE factory_destroyed=true connection_closed=true");
    }

    @Test
    void springPhysicalChannelCloseCompletesTheChannelCloseHandshake() throws Exception {
        int port = Integer.parseInt(System.getProperty("mq.acceptance.port"));
        CachingConnectionFactory factory = new CachingConnectionFactory("127.0.0.1", port);
        factory.setUsername("guest");
        factory.setPassword("guest");
        factory.setVirtualHost("/");
        try {
            Connection connection = factory.createConnection();
            Channel channel = connection.createChannel(false);
            assertTrue(channel.isOpen());
            try {
                RabbitUtils.setPhysicalCloseRequired(channel, true);
                channel.close();
            } finally {
                RabbitUtils.clearPhysicalCloseRequired();
            }
            assertFalse(channel.isOpen(), "physically closed Spring channel proxy is no longer open");
            System.out.println("ACCEPTANCE physical_channel_closed=true channel=" + channel.getChannelNumber());
            connection.close();
            System.out.println("ACCEPTANCE connection_logical_close_requested=true");
        } finally {
            factory.destroy();
        }
        System.out.println("ACCEPTANCE physical_channel_close_connection_destroyed=true");
    }

    @Test
    void idleConnectionUsesShortNegotiatedHeartbeatAndStaysOpen() throws Exception {
        int port = Integer.parseInt(System.getProperty("mq.acceptance.port"));
        CachingConnectionFactory factory = new CachingConnectionFactory("127.0.0.1", port);
        factory.setUsername("guest");
        factory.setPassword("guest");
        factory.setVirtualHost("/");
        factory.setRequestedHeartBeat(2);
        try {
            Connection connection = factory.createConnection();
            Channel channel = connection.createChannel(false);
            assertEquals(2, connection.getDelegate().getHeartbeat());
            System.out.println("ACCEPTANCE negotiated_heartbeat=" + connection.getDelegate().getHeartbeat());

            // Both peers send a heartbeat every heartbeat/2 = 1 s and expire at 2*heartbeat = 4 s.
            // Staying idle beyond the expiry window proves the heartbeat traffic kept it alive.
            Thread.sleep(HEARTBEAT_IDLE_WINDOW_MILLIS);

            assertTrue(channel.isOpen(), "channel must survive an idle heartbeat period");
            assertTrue(connection.isOpen(), "connection must survive an idle heartbeat period");
            System.out.println("ACCEPTANCE idle_ms=" + HEARTBEAT_IDLE_WINDOW_MILLIS
                    + " channel_still_open=true connection_still_open=true");

            channel.close();
            connection.close();
            System.out.println("ACCEPTANCE heartbeat_logical_close_requested=true");
        } finally {
            factory.destroy();
        }
        System.out.println("ACCEPTANCE heartbeat_connection_released_normally=true");
    }
}
