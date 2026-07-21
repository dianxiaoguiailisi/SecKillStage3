package com.xydp.config;

import com.xydp.utils.MQConstants;
import org.springframework.amqp.core.*;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import javax.annotation.Resource;

/**
 * 消息队列配置类：
 * <p>
 * 实际上，RabbitMQ 支持两种模式：
 *     <ol>
 *         <li>工作队列模式：即只有 Provider、Consumer 和 Queue，此时绑定的是默认的 Exchange </li>
 *         <li>
 *             Pub/Sub模式：即有 Provider、Consumer、Queue 和 Exchange，其中又分为：
 *             <ul>
 *                 <li>Fanout模式：将消息队列与交换机进行绑定（RoutingKey设为默认），Provider 将消息发送到 Exchange，然后 Exchange 会将消息发送到所有绑定的消息队列中。</li>
 *                 <li>Direct模式：将消息队列与交换机进行绑定并指定 RoutingKey，Provider 将消息发送到 Exchange，然后 Exchange 会将消息发送到所有指定 RoutingKey 的消息队列中。</li>
 *                 <li>Topic模式：将消息队列与交换机进行绑定并指定 RoutingKey（可以使用通配符），Provider 将消息发送到 Exchange，然后 Exchange 会将消息发送到所有符合 RoutingKey 规则的消息队列中。</li>
 *             </ul>
 *         </li>
 *     </ol>
 *     本质上都一样，主要角色都有 Provider、Consumer、Queue、Exchange、RoutingKey。
 * </p>
 *
 * @author Wuxy
 * @version 1.0
 * @ClassName MQConfig
 * @since 2023/1/13 23:42
 */
@Configuration
public class MQConfig {

    @Resource
    private SeckillShardingProperties seckillShardingProperties;

    @Bean
    public MessageConverter messageConverter() {
        return new Jackson2JsonMessageConverter();
    }

    @Bean
    public Queue seckillStage3OrderQueue() {
        // 主队列消费失败后通过 dead-letter 投递到带 TTL 的重试队列。
        return QueueBuilder.durable(MQConstants.SECKILL_STAGE3_ORDER_QUEUE)
                .deadLetterExchange(MQConstants.SECKILL_STAGE3_ORDER_RETRY_EXCHANGE)
                .deadLetterRoutingKey(MQConstants.SECKILL_STAGE3_ORDER_RETRY_ROUTING_KEY)
                .build();
    }

    @Bean
    public Queue seckillStage3OrderRetryQueue() {
        // 消息在此等待 TTL 到期，然后再死信回主交换机，形成延时重试闭环。
        return QueueBuilder.durable(MQConstants.SECKILL_STAGE3_ORDER_RETRY_QUEUE)
                .ttl((int) Math.max(100L, seckillShardingProperties.getOrderConsumerRetryDelayMillis()))
                .deadLetterExchange(MQConstants.SECKILL_STAGE3_ORDER_EXCHANGE)
                .deadLetterRoutingKey(MQConstants.SECKILL_STAGE3_ORDER_ROUTING_KEY)
                .build();
    }

    @Bean
    public Queue seckillStage3OrderDeadQueue() {
        // 超过最大重试次数后由消费者显式投递到死信队列，供人工排查/补偿。
        return QueueBuilder.durable(MQConstants.SECKILL_STAGE3_ORDER_DEAD_QUEUE).build();
    }

    @Bean
    public Exchange seckillStage3OrderExchange() {
        return ExchangeBuilder.directExchange(MQConstants.SECKILL_STAGE3_ORDER_EXCHANGE).durable(true).build();
    }

    @Bean
    public Exchange seckillStage3OrderRetryExchange() {
        return ExchangeBuilder.directExchange(MQConstants.SECKILL_STAGE3_ORDER_RETRY_EXCHANGE).durable(true).build();
    }

    @Bean
    public Exchange seckillStage3OrderDeadExchange() {
        return ExchangeBuilder.directExchange(MQConstants.SECKILL_STAGE3_ORDER_DEAD_EXCHANGE).durable(true).build();
    }

    @Bean
    public Binding bindingSeckillStage3Order(Queue seckillStage3OrderQueue, Exchange seckillStage3OrderExchange) {
        return BindingBuilder.bind(seckillStage3OrderQueue)
                .to(seckillStage3OrderExchange)
                .with(MQConstants.SECKILL_STAGE3_ORDER_ROUTING_KEY)
                .noargs();
    }

    @Bean
    public Binding bindingSeckillStage3OrderRetry(Queue seckillStage3OrderRetryQueue,
                                                  Exchange seckillStage3OrderRetryExchange) {
        return BindingBuilder.bind(seckillStage3OrderRetryQueue)
                .to(seckillStage3OrderRetryExchange)
                .with(MQConstants.SECKILL_STAGE3_ORDER_RETRY_ROUTING_KEY)
                .noargs();
    }

    @Bean
    public Binding bindingSeckillStage3OrderDead(Queue seckillStage3OrderDeadQueue,
                                                 Exchange seckillStage3OrderDeadExchange) {
        return BindingBuilder.bind(seckillStage3OrderDeadQueue)
                .to(seckillStage3OrderDeadExchange)
                .with(MQConstants.SECKILL_STAGE3_ORDER_DEAD_ROUTING_KEY)
                .noargs();
    }

}
