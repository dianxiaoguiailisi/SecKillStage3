package com.xydp.mq;

import com.rabbitmq.client.Channel;
import com.xydp.config.SeckillShardingProperties;
import com.xydp.dto.SeckillStage3OrderMessage;
import com.xydp.service.ReliableRabbitPublisher;
import com.xydp.service.SeckillStage3OrderMqConsumerService;
import com.xydp.utils.MQConstants;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class SeckillStage3OrderMqReceiverTest {

    private SeckillStage3OrderMqConsumerService consumerService;
    private ReliableRabbitPublisher publisher;
    private SeckillStage3OrderMqReceiver receiver;

    @BeforeEach
    void setUp() {
        consumerService = mock(SeckillStage3OrderMqConsumerService.class);
        publisher = mock(ReliableRabbitPublisher.class);
        SeckillShardingProperties properties = new SeckillShardingProperties();
        properties.setOrderConsumerMaxRetryTimes(5);
        properties.setOrderOutboxRabbitConfirmTimeoutMillis(1000);

        receiver = new SeckillStage3OrderMqReceiver();
        ReflectionTestUtils.setField(receiver, "consumerService", consumerService);
        ReflectionTestUtils.setField(receiver, "reliableRabbitPublisher", publisher);
        ReflectionTestUtils.setField(receiver, "properties", properties);
    }

    @Test
    void acksOriginalOnlyAfterDeadLetterWasReliablyPublished() throws Exception {
        Channel channel = mock(Channel.class);
        SeckillStage3OrderMessage order = order();
        Message message = exhaustedMessage(9L);
        doThrow(new IllegalStateException("create failed")).when(consumerService).createOrder(order);
        doNothing().when(publisher).publish(anyString(), anyString(), any(), anyString(), anyLong());

        receiver.receive(order, channel, message);

        verify(publisher).publish(anyString(), anyString(), any(), anyString(), anyLong());
        verify(consumerService).markConsumerDead(any(), any(Exception.class));
        verify(channel).basicAck(9L, false);
    }

    @Test
    void keepsOriginalMessageWhenDeadLetterPublishFails() throws Exception {
        Channel channel = mock(Channel.class);
        SeckillStage3OrderMessage order = order();
        Message message = exhaustedMessage(10L);
        doThrow(new IllegalStateException("create failed")).when(consumerService).createOrder(order);
        doThrow(new IllegalStateException("dead exchange unavailable"))
                .when(publisher).publish(anyString(), anyString(), any(), anyString(), anyLong());

        receiver.receive(order, channel, message);

        verify(consumerService).markConsumerRetry(any(), any(Exception.class));
        verify(channel).basicNack(10L, false, false);
    }

    private SeckillStage3OrderMessage order() {
        SeckillStage3OrderMessage message = new SeckillStage3OrderMessage();
        message.setFlowId(1L);
        message.setOrderId(2L);
        message.setUserId(3L);
        message.setVoucherId(4L);
        message.setStockShardNo(0);
        message.setBucketNo(1);
        return message;
    }

    private Message exhaustedMessage(long deliveryTag) {
        MessageProperties properties = new MessageProperties();
        properties.setDeliveryTag(deliveryTag);
        Map<String, Object> death = new HashMap<>();
        death.put("queue", MQConstants.SECKILL_STAGE3_ORDER_RETRY_QUEUE);
        death.put("count", 5L);
        properties.setHeader("x-death", Collections.singletonList(death));
        return new Message(new byte[0], properties);
    }
}
