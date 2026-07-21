package com.xydp.utils;

/**
 * MQ 常量类
 *
 * @author Wuxy
 * @version 1.0
 * @ClassName MQConstants
 * @since 2023/1/13 23:42
 */
public class MQConstants {

    public static final String SECKILL_STAGE3_ORDER_QUEUE = "seckill.stage3.order.queue";

    public static final String SECKILL_STAGE3_ORDER_RETRY_QUEUE = "seckill.stage3.order.retry.queue";

    public static final String SECKILL_STAGE3_ORDER_DEAD_QUEUE = "seckill.stage3.order.dead.queue";

    public static final String SECKILL_STAGE3_ORDER_EXCHANGE = "seckill.stage3.order.exchange";

    public static final String SECKILL_STAGE3_ORDER_RETRY_EXCHANGE = "seckill.stage3.order.retry.exchange";

    public static final String SECKILL_STAGE3_ORDER_DEAD_EXCHANGE = "seckill.stage3.order.dead.exchange";

    public static final String SECKILL_STAGE3_ORDER_ROUTING_KEY = "seckill.stage3.order";

    public static final String SECKILL_STAGE3_ORDER_RETRY_ROUTING_KEY = "seckill.stage3.order.retry";

    public static final String SECKILL_STAGE3_ORDER_DEAD_ROUTING_KEY = "seckill.stage3.order.dead";

}
