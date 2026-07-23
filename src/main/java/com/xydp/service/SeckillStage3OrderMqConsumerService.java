package com.xydp.service;

import com.xydp.config.SeckillShardingProperties;
import com.xydp.dto.SeckillStage3OrderMessage;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.EmptyResultDataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import javax.annotation.Resource;

/**
 * 阶段三 RabbitMQ 建单消费逻辑。
 */
@Slf4j
@Service
public class SeckillStage3OrderMqConsumerService {

    @Resource
    private SeckillShardDataSourceManager shardManager;

    @Resource
    private SeckillShardingProperties properties;

    @Resource
    private SeckillOrderDataSourceManager orderDataSourceManager;

    @Resource
    private SeckillBucketSnapshotService snapshotService;

    public void createOrder(SeckillStage3OrderMessage message) {
        if (message == null || message.getFlowId() == null || message.getStockShardNo() == null) {
            throw new IllegalArgumentException("阶段三建单消息缺少必要字段");
        }

        // 独立订单库模式降低库存分片写压力；关闭时则在库存分片内完成建单和事件状态更新。
        if (orderDataSourceManager.enabled()) {
            createOrderInIndependentOrderDb(message);
            return;
        }
        createOrderInStockShard(message);
    }

    private void createOrderInStockShard(SeckillStage3OrderMessage message) {
        SeckillShardDataSourceManager.ShardAccess shard = shardManager.shard(message.getStockShardNo());
        shard.getTransactionTemplate().execute(status -> {
            JdbcTemplate jdbcTemplate = shard.getJdbcTemplate();
            Integer eventStatus;
            try {
                eventStatus = jdbcTemplate.queryForObject(
                        "SELECT event_status FROM tb_seckill_order_outbox WHERE flow_id = ?",
                        Integer.class,
                        message.getFlowId()
                );
            } catch (EmptyResultDataAccessException e) {
                // Outbox 与扣减同事务，正常消息不可能缺少事件，不能静默ACK。
                throw new IllegalStateException("阶段三 MQ 建单失败：Outbox事件不存在, flowId=" + message.getFlowId(), e);
            }

            // MQ至少一次投递：已成功消费的 Outbox 直接返回，外层仍会ACK本次重复消息。
            if (eventStatus != null && eventStatus == SeckillStage3OrderOutboxService.OUTBOX_STATUS_SUCCESS) {
                return null;
            }

            // INSERT IGNORE配合订单主键和(user_id,voucher_id)唯一键实现数据库级消费幂等。
            jdbcTemplate.update(
                    "UPDATE tb_seckill_order_outbox " +
                            "SET event_status = ?, event_lease_token = NULL, " +
                            "next_action_time = DATE_ADD(CURRENT_TIMESTAMP, INTERVAL ? SECOND), " +
                            "update_time = CURRENT_TIMESTAMP WHERE flow_id = ? AND event_status <> ?",
                    SeckillStage3OrderOutboxService.OUTBOX_STATUS_CONSUMING,
                    Math.max(1, properties.getOrderReconcileStaleSeconds()),
                    message.getFlowId(),
                    SeckillStage3OrderOutboxService.OUTBOX_STATUS_SUCCESS
            );

            int insertedRows = jdbcTemplate.update(
                    "INSERT IGNORE INTO tb_voucher_order (id, user_id, voucher_id) VALUES (?, ?, ?)",
                    message.getOrderId(),
                    message.getUserId(),
                    message.getVoucherId()
            );

            // 插入0行既可能是重复消息，也可能是另一张订单已占用同一用户的优惠券。
            // 后者属于数据冲突，不能继续把当前库存事件标记为SUCCESS。
            if (insertedRows == 0 && !sameOrderExists(jdbcTemplate, message)) {
                throw new IllegalStateException("阶段三 MQ 建单失败：PolarDB存在不同订单的一人一单记录");
            }

            // 快照位于独立本地MySQL，用于校验消息确实对应一次合法的购买占位。
            if (!snapshotService.exists(message.getOrderId(), message.getUserId(), message.getVoucherId())) {
                throw new IllegalStateException("阶段三 MQ 建单失败：扣减快照不存在或订单号不匹配");
            }

            int outboxRows = jdbcTemplate.update(
                    "UPDATE tb_seckill_order_outbox " +
                            "SET event_status = ?, last_error = NULL, last_consume_error = NULL, " +
                            "event_lease_token = NULL, next_action_time = NULL, " +
                            "update_time = CURRENT_TIMESTAMP WHERE flow_id = ? AND event_status <> ?",
                    SeckillStage3OrderOutboxService.OUTBOX_STATUS_SUCCESS,
                    message.getFlowId(),
                    SeckillStage3OrderOutboxService.OUTBOX_STATUS_SUCCESS
            );
            if (outboxRows != 1 && !outboxAlreadySuccessful(jdbcTemplate, message.getFlowId())) {
                throw new IllegalStateException("阶段三 MQ 建单失败：Outbox事件状态更新失败");
            }
            return null;
        });
    }

    private void createOrderInIndependentOrderDb(SeckillStage3OrderMessage message) {
        // 该模式跨越库存库与订单库，无法使用一个本地事务；通过幂等写入和可重试状态机最终收敛。
        SeckillShardDataSourceManager.ShardAccess stockShard = shardManager.shard(message.getStockShardNo());
        JdbcTemplate stockJdbcTemplate = stockShard.getJdbcTemplate();
        Integer eventStatus;
        try {
            eventStatus = stockJdbcTemplate.queryForObject(
                    "SELECT event_status FROM tb_seckill_order_outbox WHERE flow_id = ?",
                    Integer.class,
                    message.getFlowId()
            );
        } catch (EmptyResultDataAccessException e) {
            throw new IllegalStateException("阶段三 MQ 建单失败：Outbox事件不存在, flowId=" + message.getFlowId(), e);
        }

        if (eventStatus != null && eventStatus == SeckillStage3OrderOutboxService.OUTBOX_STATUS_SUCCESS) {
            return;
        }

        if (!snapshotService.exists(message.getOrderId(), message.getUserId(), message.getVoucherId())) {
            throw new IllegalStateException("阶段三 MQ 建单失败：扣减快照不存在或订单号不匹配");
        }

        stockJdbcTemplate.update(
                "UPDATE tb_seckill_order_outbox " +
                        "SET event_status = ?, event_lease_token = NULL, " +
                        "next_action_time = DATE_ADD(CURRENT_TIMESTAMP, INTERVAL ? SECOND), " +
                        "update_time = CURRENT_TIMESTAMP WHERE flow_id = ? AND event_status <> ?",
                SeckillStage3OrderOutboxService.OUTBOX_STATUS_CONSUMING,
                Math.max(1, properties.getOrderReconcileStaleSeconds()),
                message.getFlowId(),
                SeckillStage3OrderOutboxService.OUTBOX_STATUS_SUCCESS
        );

        orderDataSourceManager.getTransactionTemplate().execute(status -> {
            JdbcTemplate orderJdbcTemplate = orderDataSourceManager.getJdbcTemplate();
            // insertedRows=0可能是同一消息重复消费，也可能是不同订单占用了“一人一单”，必须进一步核对。
            int insertedRows = orderJdbcTemplate.update(
                    "INSERT IGNORE INTO tb_voucher_order (id, user_id, voucher_id) VALUES (?, ?, ?)",
                    message.getOrderId(),
                    message.getUserId(),
                    message.getVoucherId()
            );
            if (insertedRows == 0 && !sameOrderExists(orderJdbcTemplate, message)) {
                throw new IllegalStateException("阶段三 MQ 建单失败：本地订单库存在不同订单的一人一单记录");
            }
            return null;
        });

        int outboxRows = stockJdbcTemplate.update(
                "UPDATE tb_seckill_order_outbox " +
                        "SET event_status = ?, last_error = NULL, last_consume_error = NULL, " +
                        "event_lease_token = NULL, next_action_time = NULL, " +
                        "update_time = CURRENT_TIMESTAMP WHERE flow_id = ? AND event_status <> ?",
                SeckillStage3OrderOutboxService.OUTBOX_STATUS_SUCCESS,
                message.getFlowId(),
                SeckillStage3OrderOutboxService.OUTBOX_STATUS_SUCCESS
        );
        if (outboxRows != 1 && !outboxAlreadySuccessful(stockJdbcTemplate, message.getFlowId())) {
            throw new IllegalStateException("阶段三 MQ 建单失败：Outbox事件状态更新失败");
        }
    }

    /**
     * 对账任务用强条件查询判断订单是否已经落库。
     */
    public boolean orderExists(SeckillStage3OrderMessage message) {
        if (message == null || message.getStockShardNo() == null) {
            return false;
        }
        JdbcTemplate jdbcTemplate = orderDataSourceManager.enabled()
                ? orderDataSourceManager.getJdbcTemplate()
                : shardManager.shard(message.getStockShardNo()).getJdbcTemplate();
        return sameOrderExists(jdbcTemplate, message);
    }

    private boolean sameOrderExists(JdbcTemplate orderJdbcTemplate, SeckillStage3OrderMessage message) {
        Integer rows = orderJdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM tb_voucher_order WHERE id = ? AND user_id = ? AND voucher_id = ?",
                Integer.class,
                message.getOrderId(),
                message.getUserId(),
                message.getVoucherId()
        );
        return rows != null && rows == 1;
    }

    private boolean outboxAlreadySuccessful(JdbcTemplate jdbcTemplate, long flowId) {
        Integer rows = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM tb_seckill_order_outbox WHERE flow_id = ? AND event_status = ?",
                Integer.class,
                flowId,
                SeckillStage3OrderOutboxService.OUTBOX_STATUS_SUCCESS
        );
        return rows != null && rows == 1;
    }

    public void markConsumerRetry(SeckillStage3OrderMessage message, Exception e) {
        updateConsumerFailure(message, e, false);
    }

    public void markConsumerDead(SeckillStage3OrderMessage message, Exception e) {
        updateConsumerFailure(message, e, true);
    }

    private void updateConsumerFailure(SeckillStage3OrderMessage message, Exception e, boolean dead) {
        if (message == null || message.getFlowId() == null || message.getStockShardNo() == null) {
            return;
        }
        SeckillShardDataSourceManager.ShardAccess shard = shardManager.shard(message.getStockShardNo());
        int status = dead
                ? SeckillStage3OrderOutboxService.OUTBOX_STATUS_DEAD
                : SeckillStage3OrderOutboxService.OUTBOX_STATUS_PUBLISHED;
        if (dead) {
            shard.getJdbcTemplate().update(
                    "UPDATE tb_seckill_order_outbox " +
                            "SET event_status = ?, consume_retry_count = GREATEST(consume_retry_count + 1, ?), " +
                            "last_consume_error = ?, last_error = ?, " +
                            "event_lease_token = NULL, " +
                            "next_action_time = DATE_ADD(CURRENT_TIMESTAMP, INTERVAL ? SECOND), " +
                            "update_time = CURRENT_TIMESTAMP WHERE flow_id = ? AND event_status <> ?",
                    status,
                    Math.max(1, properties.getOrderConsumerMaxRetryTimes()),
                    truncate(e == null ? null : e.getMessage()),
                    truncate(e == null ? null : e.getMessage()),
                    Math.max(1, properties.getOrderReconcileMinAgeSeconds()),
                    message.getFlowId(),
                    SeckillStage3OrderOutboxService.OUTBOX_STATUS_SUCCESS
            );
            return;
        }
        shard.getJdbcTemplate().update(
                "UPDATE tb_seckill_order_outbox " +
                        "SET event_status = ?, consume_retry_count = consume_retry_count + 1, " +
                        "last_consume_error = ?, last_error = ?, " +
                        "event_lease_token = NULL, " +
                        "next_action_time = DATE_ADD(CURRENT_TIMESTAMP, INTERVAL ? SECOND), " +
                        "update_time = CURRENT_TIMESTAMP WHERE flow_id = ? AND event_status <> ?",
                status,
                truncate(e == null ? null : e.getMessage()),
                truncate(e == null ? null : e.getMessage()),
                Math.max(1, properties.getOrderReconcileStaleSeconds()),
                message.getFlowId(),
                SeckillStage3OrderOutboxService.OUTBOX_STATUS_SUCCESS
        );
    }

    private String truncate(String message) {
        if (message == null) {
            return null;
        }
        return message.length() <= 512 ? message : message.substring(0, 512);
    }
}
