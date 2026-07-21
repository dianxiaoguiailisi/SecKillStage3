package com.xydp.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

class ReliableRabbitPublisherTest {

    private RabbitTemplate rabbitTemplate;
    private ReliableRabbitPublisher publisher;

    @BeforeEach
    void setUp() {
        rabbitTemplate = mock(RabbitTemplate.class);
        publisher = new ReliableRabbitPublisher();
        ReflectionTestUtils.setField(publisher, "rabbitTemplate", rabbitTemplate);
    }

    @Test
    void succeedsOnlyWhenBrokerAcksAndMessageWasNotReturned() {
        completePublish(new CorrelationData.Confirm(true, null), null);

        assertDoesNotThrow(() -> publisher.publish("exchange", "routing", "payload", "cid-1", 1000));
    }

    @Test
    void rejectsBrokerNack() {
        completePublish(new CorrelationData.Confirm(false, "broker rejected"), null);

        assertThrows(IllegalStateException.class,
                () -> publisher.publish("exchange", "routing", "payload", "cid-2", 1000));
    }

    @Test
    void rejectsMandatoryReturnEvenWhenBrokerAcked() {
        Message returned = new Message(new byte[0], new MessageProperties());
        completePublish(new CorrelationData.Confirm(true, null), returned);

        assertThrows(IllegalStateException.class,
                () -> publisher.publish("exchange", "bad-routing", "payload", "cid-3", 1000));
    }

    @Test
    void publishesWholeBatchBeforeWaitingForConfirms() {
        List<CorrelationData> correlations = new ArrayList<>();
        doAnswer(invocation -> {
            CorrelationData correlationData = invocation.getArgument(3);
            correlations.add(correlationData);
            if (correlations.size() == 2) {
                correlations.forEach(item -> item.getFuture().set(new CorrelationData.Confirm(true, null)));
            }
            return null;
        }).when(rabbitTemplate).convertAndSend(
                anyString(), anyString(), any(Object.class), any(CorrelationData.class));

        List<ReliableRabbitPublisher.PublishResult> results = publisher.publishBatch(Arrays.asList(
                new ReliableRabbitPublisher.PublishRequest("exchange", "routing", "a", "batch-1"),
                new ReliableRabbitPublisher.PublishRequest("exchange", "routing", "b", "batch-2")
        ), 1000);

        assertEquals(2, correlations.size());
        assertTrue(results.stream().allMatch(ReliableRabbitPublisher.PublishResult::isSuccess));
    }

    private void completePublish(CorrelationData.Confirm confirm, Message returned) {
        doAnswer(invocation -> {
            CorrelationData correlationData = invocation.getArgument(3);
            if (returned != null) {
                correlationData.setReturnedMessage(returned);
            }
            correlationData.getFuture().set(confirm);
            return null;
        }).when(rabbitTemplate).convertAndSend(anyString(), anyString(), any(Object.class), any(CorrelationData.class));
    }
}
