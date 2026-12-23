package com.project.mq.protocol;

import org.junit.jupiter.api.Test;
import org.springframework.boot.json.JsonParserFactory;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

class AmqpMethodCatalogTest {

    @Test
    void methodCatalogMatchesEveryMethodInTheBundledAmqp091Json() throws IOException {
        Map<String, Object> spec = loadSpec();

        assertEquals(0, number(spec.get("major-version")));
        assertEquals(9, number(spec.get("minor-version")));
        assertEquals(1, number(spec.get("revision")));

        Map<String, int[]> expected = new LinkedHashMap<>();
        for (Object classValue : list(spec.get("classes"))) {
            Map<String, Object> amqpClass = map(classValue);
            String className = (String) amqpClass.get("name");
            int classId = number(amqpClass.get("id"));
            for (Object methodValue : list(amqpClass.get("methods"))) {
                Map<String, Object> method = map(methodValue);
                expected.put(className + "." + method.get("name"),
                        new int[]{classId, number(method.get("id"))});
            }
        }

        Map<String, AmqpMethod> actual = java.util.Arrays.stream(AmqpMethod.values())
                .collect(Collectors.toMap(AmqpMethod::amqpName, method -> method));

        assertEquals(66, expected.size());
        assertEquals(expected.keySet(), actual.keySet());
        for (Map.Entry<String, int[]> entry : expected.entrySet()) {
            AmqpMethod method = actual.get(entry.getKey());
            assertEquals(entry.getValue()[0], method.classId(), entry.getKey() + " class-id");
            assertEquals(entry.getValue()[1], method.methodId(), entry.getKey() + " method-id");
            assertEquals(Optional.of(method), AmqpMethod.findById(method.classId(), method.methodId()));
        }
        assertFalse(AmqpMethod.findById(-1, -1).isPresent());
    }

    @Test
    void frameAndReplyConstantsMatchTheBundledAmqp091Json() throws IOException {
        Map<String, Object> spec = loadSpec();
        Map<String, Integer> constants = new LinkedHashMap<>();
        for (Object value : list(spec.get("constants"))) {
            Map<String, Object> constant = map(value);
            constants.put((String) constant.get("name"), number(constant.get("value")));
            if ("FRAME-ERROR".equals(constant.get("name"))) {
                assertEquals("hard-error", constant.get("class"));
            }
        }

        assertEquals(constants.get("FRAME-METHOD"), AmqpConstants.FRAME_METHOD);
        assertEquals(constants.get("FRAME-HEADER"), AmqpConstants.FRAME_HEADER);
        assertEquals(constants.get("FRAME-BODY"), AmqpConstants.FRAME_BODY);
        assertEquals(constants.get("FRAME-HEARTBEAT"), AmqpConstants.FRAME_HEARTBEAT);
        assertEquals(constants.get("FRAME-MIN-SIZE"), AmqpConstants.FRAME_MIN_SIZE);
        assertEquals(constants.get("FRAME-END"), AmqpConstants.FRAME_END);
        assertEquals(constants.get("FRAME-ERROR"), AmqpConstants.REPLY_FRAME_ERROR);
        assertEquals(206, AmqpConstants.FRAME_END);
        assertEquals(501, AmqpConstants.REPLY_FRAME_ERROR);
    }

    @Test
    void keyMethodIdentifiersHaveExpectedSpecValues() {
        assertIds(AmqpMethod.CONNECTION_START, 10, 10);
        assertIds(AmqpMethod.CONNECTION_START_OK, 10, 11);
        assertIds(AmqpMethod.CONNECTION_TUNE, 10, 30);
        assertIds(AmqpMethod.CONNECTION_TUNE_OK, 10, 31);
        assertIds(AmqpMethod.CONNECTION_OPEN, 10, 40);
        assertIds(AmqpMethod.CONNECTION_OPEN_OK, 10, 41);
        assertIds(AmqpMethod.CONNECTION_CLOSE, 10, 50);
        assertIds(AmqpMethod.CONNECTION_CLOSE_OK, 10, 51);
        assertIds(AmqpMethod.CHANNEL_OPEN, 20, 10);
        assertIds(AmqpMethod.CHANNEL_OPEN_OK, 20, 11);
        assertIds(AmqpMethod.CHANNEL_CLOSE, 20, 40);
        assertIds(AmqpMethod.CHANNEL_CLOSE_OK, 20, 41);
        assertIds(AmqpMethod.EXCHANGE_UNBIND_OK, 40, 51);
        assertIds(AmqpMethod.BASIC_PUBLISH, 60, 40);
        assertIds(AmqpMethod.CONFIRM_SELECT, 85, 10);
        assertIds(AmqpMethod.TX_SELECT_OK, 90, 11);
    }

    private static void assertIds(AmqpMethod method, int classId, int methodId) {
        assertEquals(classId, method.classId(), method.amqpName());
        assertEquals(methodId, method.methodId(), method.amqpName());
    }

    private static Map<String, Object> loadSpec() throws IOException {
        try (InputStream input = AmqpMethodCatalogTest.class
                .getResourceAsStream("/amqp-rabbitmq-0.9.1.json")) {
            if (input == null) {
                throw new IllegalStateException("amqp-rabbitmq-0.9.1.json is missing from the classpath");
            }
            String json = new String(input.readAllBytes(), StandardCharsets.UTF_8);
            return JsonParserFactory.getJsonParser().parseMap(json);
        }
    }

    private static int number(Object value) {
        return ((Number) value).intValue();
    }

    @SuppressWarnings("unchecked")
    private static List<Object> list(Object value) {
        return (List<Object>) value;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> map(Object value) {
        return (Map<String, Object>) value;
    }
}
