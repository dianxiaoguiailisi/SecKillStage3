package com.xydp.service;

import com.xydp.config.SeckillShardingProperties;
import com.xydp.dto.SeckillStage3OrderMessage;
import com.xydp.utils.MQConstants;
import lombok.Data;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import javax.annotation.PostConstruct;
import javax.annotation.PreDestroy;
import javax.annotation.Resource;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * 终态失败订单对账与自动补建。
 *
 * 只处理已经耗尽常规重试次数的扣减流水。若订单已存在则收敛为SUCCESS；
 * 若订单不存在且快照合法，则可靠地重新投递建单消息。
 * 不在订单事实未确定时自动回补库存，避免“订单已创建但库存又加回”导致超卖。
 */
@Slf4j
@Service
public class SeckillStage3OrderReconciliationService {

    @Resource
    private SeckillShardingProperties properties;

    @Resource
    private SeckillOutboxDataSourceManager outboxDataSourceManager;

    @Resource
    private SeckillStage3OrderMqConsumerService consumerService;

    @Resource
    private SeckillBucketSnapshotService snapshotService;

    @Resource
    private ReliableRabbitPublisher reliableRabbitPublisher;

    private ScheduledExecutorService scheduler;

    @PostConstruct
    public void init() {
        if (!enabled()) {
            return;
        }
        long interval = Math.max(1000L, properties.getOrderReconcileIntervalMillis());
        scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread thread = new Thread(r, "seckill-stage3-order-reconciler");
            thread.setDaemon(true);
            return thread;
        });
        scheduler.scheduleWithFixedDelay(this::reconcileSafely, interval, interval, TimeUnit.MILLISECONDS);
    }

    @PreDestroy
    public void shutdown() {
        if (scheduler != null) {
            scheduler.shutdownNow();
        }
    }

    boolean enabled() {
        return properties.isEnabled() && properties.isAsyncOrderEnabled()
                && properties.isOrderReconcileEnabled();
    }

    void reconcileSafely() {
        try {
            reconcile();
        } catch (Exception e) {
            log.error("阶段三订单对账补建扫描异常，cause={}", e.getMessage(), e);
        }
    }

    void reconcile() {
        if (!enabled()) {
            return;
        }
        for (SeckillOutboxDataSourceManager.OutboxShardAccess shard : outboxDataSourceManager.allShards()) {
            reconcileShard(shard);
        }
    }

    void reconcileShard(SeckillOutboxDataSourceManager.OutboxShardAccess shard) {
        JdbcTemplate jdbcTemplate = shard.getJdbcTemplate();
        int maxPublishRetryTimes = Math.max(1, properties.getOrderOutboxMaxRetryTimes());
        int maxAttempts = Math.max(1, properties.getOrderReconcileMaxAttempts());
        int minAgeSeconds = Math.max(1, properties.getOrderReconcileMinAgeSeconds());
        int staleSeconds = Math.max(minAgeSeconds, properties.getOrderReconcileStaleSeconds());
        int batchSize = Math.max(1, properties.getOrderReconcileBatchSize());

        List<ReconcileRow> rows = jdbcTemplate.query(
                "SELECT id, order_id, user_id, voucher_id, shard_no, bucket_no, event_status, " +
                        "publish_retry_count, consume_retry_count, reconcile_count " +
                        "FROM tb_seckill_stock_flow WHERE flow_type = 1 AND reconcile_count < ? " +
                        "AND (event_lease_until IS NULL OR event_lease_until <= CURRENT_TIMESTAMP) " +
                        "AND (((event_status = ? OR (event_status = ? AND publish_retry_count >= ?)) " +
                        "AND TIMESTAMPDIFF(SECOND, update_time, CURRENT_TIMESTAMP) >= ?) OR " +
                        "(event_status IN (?, ?) AND TIMESTAMPDIFF(SECOND, update_time, CURRENT_TIMESTAMP) >= ?)) " +
                        "ORDER BY update_time, id LIMIT ?",
                new Object[]{
                        maxAttempts,
                        SeckillStage3OrderOutboxService.OUTBOX_STATUS_DEAD,
                        SeckillStage3OrderOutboxService.OUTBOX_STATUS_PUBLISH_FAILED,
                        maxPublishRetryTimes,
                        minAgeSeconds,
                        SeckillStage3OrderOutboxService.OUTBOX_STATUS_PUBLISHED,
                        SeckillStage3OrderOutboxService.OUTBOX_STATUS_CONSUMING,
                        staleSeconds,
                        batchSize
                },
                (rs, rowNum) -> {
                    ReconcileRow row = new ReconcileRow();
                    row.setFlowId(rs.getLong("id"));
                    row.setOrderId(rs.getLong("order_id"));
                    row.setUserId(rs.getLong("user_id"));
                    row.setVoucherId(rs.getLong("voucher_id"));
                    row.setShardNo(rs.getInt("shard_no"));
                    row.setBucketNo(rs.getInt("bucket_no"));
                    row.setExpectedStatus(rs.getInt("event_status"));
                    row.setPublishRetryCount(rs.getInt("publish_retry_count"));
                    row.setConsumeRetryCount(rs.getInt("consume_retry_count"));
                    row.setReconcileCount(rs.getInt("reconcile_count"));
                    return row;
                }
        );

        for (ReconcileRow row : rows) {
            int requiredAge = row.getExpectedStatus() == SeckillStage3OrderOutboxService.OUTBOX_STATUS_PUBLISHED
                    || row.getExpectedStatus() == SeckillStage3OrderOutboxService.OUTBOX_STATUS_CONSUMING
                    ? staleSeconds : minAgeSeconds;
            if (!claim(jdbcTemplate, row, maxPublishRetryTimes, maxAttempts, requiredAge)) {
                continue;
            }
            reconcileClaimed(jdbcTemplate, row);
        }
    }

    boolean claim(JdbcTemplate jdbcTemplate, ReconcileRow row, int maxPublishRetryTimes,
                  int maxAttempts, int minAgeSeconds) {
        String leaseToken = UUID.randomUUID().toString();
        int leaseSeconds = Math.max(5, properties.getOrderReconcileLeaseSeconds());
        int rows = jdbcTemplate.update(
                "UPDATE tb_seckill_stock_flow SET event_lease_token = ?, " +
                        "event_lease_until = DATE_ADD(CURRENT_TIMESTAMP, INTERVAL ? SECOND), " +
                        "reconcile_count = reconcile_count + 1, update_time = CURRENT_TIMESTAMP " +
                        "WHERE id = ? AND flow_type = 1 AND event_status = ? " +
                        "AND reconcile_count < ? AND TIMESTAMPDIFF(SECOND, update_time, CURRENT_TIMESTAMP) >= ? " +
                        "AND (? <> ? OR publish_retry_count >= ?) " +
                        "AND (event_lease_until IS NULL OR event_lease_until <= CURRENT_TIMESTAMP)",
                leaseToken,
                leaseSeconds,
                row.getFlowId(),
                row.getExpectedStatus(),
                maxAttempts,
                minAgeSeconds,
                row.getExpectedStatus(),
                SeckillStage3OrderOutboxService.OUTBOX_STATUS_PUBLISH_FAILED,
                maxPublishRetryTimes
        );
        if (rows == 1) {
            row.setLeaseToken(leaseToken);
            row.setReconcileCount(row.getReconcileCount() + 1);
        }
        return rows == 1;
    }

    void reconcileClaimed(JdbcTemplate jdbcTemplate, ReconcileRow row) {
        SeckillStage3OrderMessage message = toMessage(row);
        try {
            if (consumerService.orderExists(message)) {
                markSuccess(jdbcTemplate, row);
                log.info("阶段三对账发现订单已存在，流水收敛为SUCCESS，flowId={}, orderId={}",
                        row.getFlowId(), row.getOrderId());
                return;
            }

            if (!snapshotService.exists(row.getOrderId(), row.getUserId(), row.getVoucherId())) {
                throw new IllegalStateException("扣减快照不存在或与订单信息不匹配");
            }

            reliableRabbitPublisher.publish(
                    MQConstants.SECKILL_STAGE3_ORDER_EXCHANGE,
                    MQConstants.SECKILL_STAGE3_ORDER_ROUTING_KEY,
                    message,
                    "reconcile:" + row.getFlowId() + ":" + row.getLeaseToken(),
                    properties.getOrderOutboxRabbitConfirmTimeoutMillis()
            );
            markRequeued(jdbcTemplate, row);
            log.warn("阶段三终态失败订单已重新投递，flowId={}, orderId={}, attempt={}",
                    row.getFlowId(), row.getOrderId(), row.getReconcileCount());
        } catch (Exception e) {
            releaseFailed(jdbcTemplate, row, e);
            log.error("阶段三终态失败订单补建失败，flowId={}, orderId={}, attempt={}, cause={}",
                    row.getFlowId(), row.getOrderId(), row.getReconcileCount(), e.getMessage());
        }
    }

    private void markSuccess(JdbcTemplate jdbcTemplate, ReconcileRow row) {
        jdbcTemplate.update(
                "UPDATE tb_seckill_stock_flow SET event_status = ?, last_error = NULL, " +
                        "last_publish_error = NULL, last_consume_error = NULL, " +
                        "event_lease_token = NULL, event_lease_until = NULL, update_time = CURRENT_TIMESTAMP " +
                        "WHERE id = ? AND event_status = ? AND event_lease_token = ?",
                SeckillStage3OrderOutboxService.OUTBOX_STATUS_SUCCESS,
                row.getFlowId(),
                row.getExpectedStatus(),
                row.getLeaseToken()
        );
    }

    private void markRequeued(JdbcTemplate jdbcTemplate, ReconcileRow row) {
        jdbcTemplate.update(
                "UPDATE tb_seckill_stock_flow SET event_status = ?, publish_retry_count = 0, " +
                        "consume_retry_count = 0, next_publish_time = NULL, last_publish_error = NULL, " +
                        "last_consume_error = NULL, last_error = NULL, " +
                        "event_lease_token = NULL, event_lease_until = NULL, update_time = CURRENT_TIMESTAMP " +
                        "WHERE id = ? AND event_status = ? AND event_lease_token = ?",
                SeckillStage3OrderOutboxService.OUTBOX_STATUS_SENT,
                row.getFlowId(),
                row.getExpectedStatus(),
                row.getLeaseToken()
        );
    }

    private void releaseFailed(JdbcTemplate jdbcTemplate, ReconcileRow row, Exception e) {
        jdbcTemplate.update(
                "UPDATE tb_seckill_stock_flow SET last_error = ?, event_lease_token = NULL, " +
                        "event_lease_until = NULL, update_time = CURRENT_TIMESTAMP " +
                        "WHERE id = ? AND event_status = ? AND event_lease_token = ?",
                truncate(e.getMessage()),
                row.getFlowId(),
                row.getExpectedStatus(),
                row.getLeaseToken()
        );
    }

    private SeckillStage3OrderMessage toMessage(ReconcileRow row) {
        SeckillStage3OrderMessage message = new SeckillStage3OrderMessage();
        message.setFlowId(row.getFlowId());
        message.setOrderId(row.getOrderId());
        message.setUserId(row.getUserId());
        message.setVoucherId(row.getVoucherId());
        message.setStockShardNo(row.getShardNo());
        message.setBucketNo(row.getBucketNo());
        return message;
    }

    private String truncate(String message) {
        if (message == null) {
            return null;
        }
        return message.length() <= 512 ? message : message.substring(0, 512);
    }

    @Data
    static class ReconcileRow {
        private Long flowId;
        private Long orderId;
        private Long userId;
        private Long voucherId;
        private Integer shardNo;
        private Integer bucketNo;
        private Integer expectedStatus;
        private Integer publishRetryCount;
        private Integer consumeRetryCount;
        private Integer reconcileCount;
        private String leaseToken;
    }
}
