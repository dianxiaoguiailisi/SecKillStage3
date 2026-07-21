package com.xydp.mq;

import com.rabbitmq.client.Channel;
import com.xydp.config.SeckillShardingProperties;
import com.xydp.dto.SeckillStage3OrderMessage;
import com.xydp.service.ReliableRabbitPublisher;
import com.xydp.service.SeckillStage3OrderMqConsumerService;
import com.xydp.utils.MQConstants;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitHandler;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import javax.annotation.Resource;
import java.io.IOException;
import java.util.List;
import java.util.Map;

/**
 * 阶段三 RabbitMQ 异步建单消费者。
 */
@Slf4j
@Component
@RabbitListener(queues = MQConstants.SECKILL_STAGE3_ORDER_QUEUE, ackMode = "MANUAL")
public class SeckillStage3OrderMqReceiver {

    @Resource
    private SeckillStage3OrderMqConsumerService consumerService;

    @Resource
    private SeckillShardingProperties properties;

    @Resource
    private ReliableRabbitPublisher reliableRabbitPublisher;

    @RabbitHandler
    public void receive(@Payload SeckillStage3OrderMessage orderMessage, Channel channel, Message message)
            throws IOException {
        long deliveryTag = message.getMessageProperties().getDeliveryTag();
        try {
            // 只有幂等建单和流水状态更新都完成后才手动ACK，避免“先ACK后落库”造成订单丢失。
            consumerService.createOrder(orderMessage);
            channel.basicAck(deliveryTag, false);
        } catch (Exception e) {
            int retryCount = retryCount(message);
            int maxRetryTimes = Math.max(0, properties.getOrderConsumerMaxRetryTimes());
            if (retryCount >= maxRetryTimes) {
                // 只有最终死信也被Broker确认且成功路由后，才允许ACK原消息。
                log.warn("阶段三 MQ 建单超过最大重试次数，投递死信队列，flowId={}, orderId={}, retryCount={}, cause={}",
                        orderMessage == null ? null : orderMessage.getFlowId(),
                        orderMessage == null ? null : orderMessage.getOrderId(),
                        retryCount,
                        e.getMessage());
                try {
                    reliableRabbitPublisher.publish(
                            MQConstants.SECKILL_STAGE3_ORDER_DEAD_EXCHANGE,
                            MQConstants.SECKILL_STAGE3_ORDER_DEAD_ROUTING_KEY,
                            orderMessage,
                            "dead:" + (orderMessage == null ? "unknown" : orderMessage.getFlowId()) + ":" + deliveryTag,
                            properties.getOrderOutboxRabbitConfirmTimeoutMillis()
                    );
                    consumerService.markConsumerDead(orderMessage, e);
                    channel.basicAck(deliveryTag, false);
                } catch (Exception deadPublishException) {
                    log.error("阶段三最终死信发布失败，保留原消息继续延迟重试，flowId={}, cause={}",
                            orderMessage == null ? null : orderMessage.getFlowId(),
                            deadPublishException.getMessage());
                    try {
                        consumerService.markConsumerRetry(orderMessage, deadPublishException);
                    } catch (Exception markException) {
                        log.error("阶段三死信发布失败后状态回写失败，flowId={}, cause={}",
                                orderMessage == null ? null : orderMessage.getFlowId(), markException.getMessage());
                    }
                    // 进入延迟重试队列，避免死信交换机故障时立即requeue形成CPU空转。
                    channel.basicNack(deliveryTag, false, false);
                }
                return;
            }

            log.warn("阶段三 MQ 建单失败，进入延迟重试，flowId={}, orderId={}, retryCount={}, cause={}",
                    orderMessage == null ? null : orderMessage.getFlowId(),
                    orderMessage == null ? null : orderMessage.getOrderId(),
                    retryCount + 1,
                    e.getMessage());
            consumerService.markConsumerRetry(orderMessage, e);
            // requeue=false 让正常队列的DLX把消息送入带TTL的重试队列，延迟后再回到正常队列。
            channel.basicNack(deliveryTag, false, false);
        }
    }

    private int retryCount(Message message) {
        // RabbitMQ每次经过死信队列都会累计x-death，作为跨进程、跨重启的可靠重试计数。
        Object deaths = message.getMessageProperties().getHeaders().get("x-death");
        if (!(deaths instanceof List)) {
            return 0;
        }
        int count = 0;
        for (Object death : (List<?>) deaths) {
            if (!(death instanceof Map)) {
                continue;
            }
            Map<?, ?> deathMap = (Map<?, ?>) death;
            Object queue = deathMap.get("queue");
            Object deathCount = deathMap.get("count");
            if (MQConstants.SECKILL_STAGE3_ORDER_RETRY_QUEUE.equals(queue) && deathCount instanceof Number) {
                count += ((Number) deathCount).intValue();
            }
        }
        return count;
    }
}
