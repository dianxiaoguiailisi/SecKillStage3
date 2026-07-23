package com.xydp.service;

import com.xydp.config.SeckillShardingProperties;
import com.xydp.dto.SeckillStage3OrderMessage;
import com.xydp.utils.MQConstants;
import lombok.Data;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.stereotype.Service;

import javax.annotation.PostConstruct;
import javax.annotation.PreDestroy;
import javax.annotation.Resource;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/**
 * 阶段三独立建单 Outbox sender
 */
@Slf4j
@Service
public class SeckillStage3OrderOutboxService {

    /**
     * PolarDB Returning 在批量 UPDATE 认领消息的同时直接返回被更新的行，
     * 避免传统 MySQL 方案再按 event_lease_token 执行一次 SELECT。
     */
    static final String CLAIM_BATCH_RETURNING_SQL =
            "CALL DBMS_TRANS.RETURNING(" +
                    "'flow_id, order_id, user_id, voucher_id, stock_shard_no, bucket_no, publish_retry_count', " +
                    "CONCAT(" +
                    "'UPDATE tb_seckill_order_outbox SET event_status = ', ?, " +
                    "', last_publish_error = NULL, last_error = NULL, event_lease_token = ', QUOTE(?), " +
                    "', next_action_time = DATE_ADD(CURRENT_TIMESTAMP, INTERVAL ', ?, " +
                    "' SECOND), publish_retry_count = publish_retry_count + 1, update_time = CURRENT_TIMESTAMP ', " +
                    "'WHERE publish_retry_count < ', ?, " +
                    "' AND event_status = ', ?, " +
                    "' AND next_action_time <= CURRENT_TIMESTAMP ', " +
                    "'ORDER BY next_action_time, flow_id LIMIT ', ?" +
                    "))";

    /** 事件已经和库存扣减一起提交，等待发布到 RabbitMQ。 */
    public static final int OUTBOX_STATUS_PENDING = 0;

    /** 当前 worker 已经认领事件，正在等待或执行 RabbitMQ 发布。 */
    public static final int OUTBOX_STATUS_SENDING = 1;

    /** RabbitMQ 已返回 Confirm ACK 且没有 Mandatory Return，消息进入消费阶段。 */
    public static final int OUTBOX_STATUS_PUBLISHED = 2;
    public static final int OUTBOX_STATUS_SENT = OUTBOX_STATUS_PUBLISHED;

    /** 消费者已经开始校验并创建订单。 */
    public static final int OUTBOX_STATUS_CONSUMING = 3;

    /** 订单已经幂等写入，库存事件完成收敛。 */
    public static final int OUTBOX_STATUS_SUCCESS = 4;

    /** MQ 发布失败，等待 next_action_time 到期后重试。 */
    public static final int OUTBOX_STATUS_PUBLISH_FAILED = 5;
    /** @deprecated 保留编译兼容，5现在仅表示发布失败。 */
    @Deprecated
    public static final int OUTBOX_STATUS_FAILED = OUTBOX_STATUS_PUBLISH_FAILED;
    public static final int OUTBOX_STATUS_DEAD = 6;

    @Resource
    private SeckillShardingProperties properties;

    @Resource
    private SeckillOutboxDataSourceManager outboxDataSourceManager;

    @Resource
    private ReliableRabbitPublisher reliableRabbitPublisher;

    /** 当前应用实例的唯一 worker 标识，用于租约和状态回写。 */
    private final String workerId = UUID.randomUUID().toString();
    private volatile boolean running;

    /** 扫描线程与发送线程之间的有界缓冲，避免 Outbox 积压拖垮数据库连接池。 */
    private BlockingQueue<OutboxRow> sendQueue;
    private ExecutorService scannerExecutor;
    private ExecutorService senderExecutor;

    /**
     * 初始化 Outbox 消息发布组件，启动“扫描线程”和“发送线程”，
     * 把数据库中的待发送消息扫描到内存队列，再由发送线程发布出去。
     */
    @PostConstruct
    public void init() {
        //1. 读取配置文件，判断OutBox是否开启
        if (!enabled()) {
            return;
        }
        //2. 创建内存阻塞队列，连接扫描线程和发送线程
        sendQueue = new ArrayBlockingQueue<>(Math.max(1, properties.getOrderOutboxQueueCapacity()));
        //3.设置运行状态
        running = true;
        //4.获取发送线程数量
        int sendThreads = Math.max(1, properties.getOrderOutboxSendThreads());
        //5. 创建发送线程池：这里使用的是固定线程池
        senderExecutor = Executors.newFixedThreadPool(sendThreads, r -> {
            Thread thread = new Thread(r, "seckill-stage3-outbox-publisher");
            thread.setDaemon(true);//设置为守护线程
            return thread;
        });
        //6. 启动多个发送循环
        for (int i = 0; i < sendThreads; i++) {
            senderExecutor.execute(this::senderLoop);
        }
        //7.创建扫描线程池，创建单线程线程池，负责执行数据库扫描任务
        scannerExecutor = Executors.newSingleThreadExecutor(r -> {
            Thread thread = new Thread(r, "seckill-stage3-outbox-scanner");
            thread.setDaemon(true);
            return thread;
        });
        //8. 启动扫描循环
        scannerExecutor.execute(this::scannerLoop);
    }

    @PreDestroy
    public void shutdown() {
        running = false;
        if (scannerExecutor != null) {
            scannerExecutor.shutdownNow();
        }
        if (senderExecutor != null) {
            senderExecutor.shutdownNow();
        }
        releaseShardLeases();
    }

    public boolean enabled() {
        return properties.isEnabled() && properties.isAsyncOrderEnabled();
    }

    /**
     * 扫描循环：有事件时保持低延迟，没有事件时逐步退避，减少空轮询对 PolarDB 的压力。
     */
    private void scannerLoop() {
        //计算基础扫描间隔
        long baseDelay = Math.max(10L, properties.getOrderOutboxIntervalMillis());
        //计算最大退避时间
        long maxDelay = Math.max(baseDelay, properties.getOrderOutboxEmptyBackoffMaxMillis());
        //初始化当前扫描间隔
        long delay = baseDelay;
        //循环运行条件
        while (running && !Thread.currentThread().isInterrupted()) {
            int claimed = 0;//初始化本轮抢占数量
            try {
                claimed = drainOnce();
            } catch (Exception e) {
                log.warn("Outbox扫描异常，workerId={}, cause={}", workerId, e.getMessage());
            }
            delay = claimed > 0 ? baseDelay : Math.min(maxDelay, Math.max(baseDelay, delay * 2));
            try {
                TimeUnit.MILLISECONDS.sleep(delay);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    private void senderLoop() {
        while (running && !Thread.currentThread().isInterrupted()) {
            try {
                OutboxRow row = sendQueue.poll(1, TimeUnit.SECONDS);//等待获取第一条消息
                if (row == null) {
                    continue;
                }
                //创建一个批次
                List<OutboxRow> batch = new ArrayList<>();
                batch.add(row);//取到第一条消息后，创建一个批次集合
                //从队列中继续批量取消息
                sendQueue.drainTo(batch, Math.max(0, properties.getOrderOutboxPublishBatchSize() - 1));
                //批量发送消息并确定
                publishClaimedBatch(batch);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (Exception e) {
                log.error("Outbox发送worker异常，cause={}", e.getMessage(), e);
            }
        }
    }

    int drainOnce() {
        if (!enabled() || outboxDataSourceManager.shardCount() == 0 ||
         sendQueue.remainingCapacity() == 0) {//发送队列已经满了
            return 0;
        }
        //初始化本轮抢占数量
        int claimed = 0;
        //遍历所有数据库分片
        for (SeckillOutboxDataSourceManager.OutboxShardAccess shard : outboxDataSourceManager.allShards()) {
            if (sendQueue.remainingCapacity() == 0) {
                break;
            }
            //尝试获取分片租约
            try {
                if (!acquireShardLease(shard.getJdbcTemplate(), shard.getShardNo())) {
                    continue;
                }
                claimed += drainShard(shard);
            } catch (Exception e) {
                log.warn("Outbox分片扫描异常，shardNo={}, cause={}", shard.getShardNo(), e.getMessage());
            }
        }
        return claimed;
    }
    /**
     * 从一个数据库分片中按配额批量抢占“发送失败、发送超时、新待发送”三类事件。
     * 每类事件通过 PolarDB Returning 一次完成批量 UPDATE 和被认领行返回。
     */
    private int drainShard(SeckillOutboxDataSourceManager.OutboxShardAccess shard) {
        //获取当前分片的数据库操作对象
        JdbcTemplate jdbcTemplate = shard.getJdbcTemplate();
        //计算本轮最大处理数量
        int batchSize = Math.min(
                Math.max(1, properties.getOrderOutboxBatchSize()),//配置的数据库扫描批次大小
                Math.max(0, sendQueue.remainingCapacity())//发送队列的剩余容量
        );
        if (batchSize == 0) {//队列没有空间则直接返回
            return 0;
        }
        //获取最大重试次数
        int maxRetryTimes = Math.max(1, properties.getOrderOutboxMaxRetryTimes());
        int timeoutSeconds = Math.max(1, properties.getOrderOutboxProcessingTimeoutSeconds());
        // 创建本轮已经成功抢占的消息集合。
        List<OutboxRow> rows = new ArrayList<>(batchSize);
        //为不同状态分配查询配额
        int failedQuota = Math.max(1, batchSize / 3);
        int sendingQuota = Math.max(0,
                Math.min(batchSize - failedQuota, Math.max(1, batchSize / 3)));

        rows.addAll(claimBatch(jdbcTemplate, ClaimType.PUBLISH_FAILED,
                failedQuota, timeoutSeconds, maxRetryTimes));
        if (sendingQuota > 0) {
            rows.addAll(claimBatch(jdbcTemplate, ClaimType.EXPIRED_SENDING,
                    sendingQuota, timeoutSeconds, maxRetryTimes));
        }

        int pendingLimit = Math.max(0, batchSize - rows.size());
        if (pendingLimit > 0) {
            rows.addAll(claimBatch(jdbcTemplate, ClaimType.PENDING,
                    pendingLimit, timeoutSeconds, maxRetryTimes));
        }
        int enqueued = 0;
        for (OutboxRow row : rows) {
            if (sendQueue.offer(row)) {
                enqueued++;
            } else {
                // 理论上抢占数量不会超过抢占前的队列容量；若并发配置变化导致入队失败，
                // 必须释放每一条已抢占事件，不能让批次剩余记录一直停在 SENDING。
                markFailed(jdbcTemplate, row, new IllegalStateException("Outbox有界发送队列已满"));
            }
        }
        return enqueued;
    }

    /**
     * 使用一个批次租约令牌原子更新最多 limit 条事件，并由 PolarDB Returning 直接返回被更新的行。
     * token 不再用于二次回查，但仍作为 fencing token 防止超时旧 sender 覆盖新 sender 的状态。
     * 批次 UPDATE 是一个短自动提交事务；进程宕机时记录会在 next_action_time 到期后被回收。
     */
    List<OutboxRow> claimBatch(JdbcTemplate jdbcTemplate, ClaimType type, int limit,
                               int timeoutSeconds, int maxRetryTimes) {
        if (limit <= 0) {
            return java.util.Collections.emptyList();
        }
        int expectedStatus;
        switch (type) {
            case PUBLISH_FAILED:
                expectedStatus = OUTBOX_STATUS_PUBLISH_FAILED;
                break;
            case EXPIRED_SENDING:
                expectedStatus = OUTBOX_STATUS_SENDING;
                break;
            case PENDING:
                expectedStatus = OUTBOX_STATUS_PENDING;
                break;
            default:
                throw new IllegalArgumentException("未知Outbox批量抢占类型: " + type);
        }

        String leaseToken = UUID.randomUUID().toString();
        return jdbcTemplate.execute((ConnectionCallback<List<OutboxRow>>) connection -> {
            try (PreparedStatement statement = connection.prepareStatement(CLAIM_BATCH_RETURNING_SQL)) {
                statement.setInt(1, OUTBOX_STATUS_SENDING);
                statement.setString(2, leaseToken);
                statement.setInt(3, timeoutSeconds);
                statement.setInt(4, maxRetryTimes);
                statement.setInt(5, expectedStatus);
                statement.setInt(6, limit);

                boolean hasResult = statement.execute();
                while (!hasResult && statement.getUpdateCount() != -1) {
                    hasResult = statement.getMoreResults();
                }
                if (!hasResult) {
                    return java.util.Collections.emptyList();
                }

                List<OutboxRow> rows = new ArrayList<>(limit);
                try (ResultSet rs = statement.getResultSet()) {
                    while (rs.next()) {
                        OutboxRow row = new OutboxRow();
                        row.setFlowId(rs.getLong("flow_id"));
                        row.setOrderId(rs.getLong("order_id"));
                        row.setUserId(rs.getLong("user_id"));
                        row.setVoucherId(rs.getLong("voucher_id"));
                        row.setStockShardNo(rs.getInt("stock_shard_no"));
                        row.setBucketNo(rs.getInt("bucket_no"));
                        row.setPublishRetryCount(rs.getInt("publish_retry_count"));
                        row.setLeaseToken(leaseToken);
                        rows.add(row);
                    }
                }
                return rows;
            }
        });
    }
/**
 * 这个方法完成两件事：把这批 Outbox 消息发送到 RabbitMQ；根据 RabbitMQ 的 Confirm 结果更新数据库中的消息状态。
 * @param rows
 */
    private void publishClaimedBatch(List<OutboxRow> rows) {
        // 创建一个用于保存 RabbitMQ 发送请求的集合
        List<ReliableRabbitPublisher.PublishRequest> requests = new ArrayList<>(rows.size());
        //把数据库对象转换成发送请求
        for (OutboxRow row : rows) {
            requests.add(toPublishRequest(row));
        }
        //批量发布并等待 Confirm
        List<ReliableRabbitPublisher.PublishResult> results = reliableRabbitPublisher.publishBatch(
                requests,
                properties.getOrderOutboxRabbitConfirmTimeoutMillis()
        );
        //逐条处理发送结果
        for (int i = 0; i < rows.size(); i++) {
            OutboxRow row = rows.get(i);//获取当前 Outbox 消息
            //找到消息所在分片的数据源
            JdbcTemplate jdbcTemplate = outboxDataSourceManager.shard(row.getStockShardNo()).getJdbcTemplate();
            //获取对应的发送结果
            ReliableRabbitPublisher.PublishResult result = results.get(i);
            //发送成功后标记为已发送
            if (result.isSuccess()) {
                markSent(jdbcTemplate, row);
            } else {
                markFailed(jdbcTemplate, row, result.getError());//发送失败后标记失败
            }
        }
    }

    void sendToRabbit(OutboxRow row) {
        ReliableRabbitPublisher.PublishRequest request = toPublishRequest(row);
        reliableRabbitPublisher.publish(
                request.getExchange(),
                request.getRoutingKey(),
                request.getPayload(),
                request.getCorrelationId(),
                properties.getOrderOutboxRabbitConfirmTimeoutMillis()
        );
    }

    private ReliableRabbitPublisher.PublishRequest toPublishRequest(OutboxRow row) {
        SeckillStage3OrderMessage message = new SeckillStage3OrderMessage();
        message.setFlowId(row.getFlowId());
        message.setOrderId(row.getOrderId());
        message.setUserId(row.getUserId());
        message.setVoucherId(row.getVoucherId());
        message.setStockShardNo(row.getStockShardNo());
        message.setBucketNo(row.getBucketNo());

        return new ReliableRabbitPublisher.PublishRequest(
                MQConstants.SECKILL_STAGE3_ORDER_EXCHANGE,
                MQConstants.SECKILL_STAGE3_ORDER_ROUTING_KEY,
                message,
                "order:" + row.getFlowId() + ":" + row.getLeaseToken()
        );
    }

    boolean markSent(JdbcTemplate jdbcTemplate, OutboxRow row) {
        // 必须同时匹配 SENDING 和 lease token，防止超时旧 worker 覆盖新 worker 的状态。
        int rows = jdbcTemplate.update(
                "UPDATE tb_seckill_order_outbox SET event_status = ?, " +
                        "next_action_time = DATE_ADD(CURRENT_TIMESTAMP, INTERVAL ? SECOND), " +
                        "last_publish_error = NULL, last_error = NULL, event_lease_token = NULL, " +
                        "update_time = CURRENT_TIMESTAMP " +
                        "WHERE flow_id = ? AND event_status = ? AND event_lease_token = ?",
                OUTBOX_STATUS_PUBLISHED,
                Math.max(1, properties.getOrderReconcileStaleSeconds()),
                row.getFlowId(),
                OUTBOX_STATUS_SENDING,
                row.getLeaseToken()
        );
        return rows == 1;
    }

    boolean markFailed(JdbcTemplate jdbcTemplate, OutboxRow row, Exception e) {
        try {
            // 发布失败不立即重试，使用指数退避和抖动分散故障恢复时的请求峰值。
            long delayMillis = publishRetryDelayMillis(row.getPublishRetryCount());
            Timestamp nextPublishTime = new Timestamp(System.currentTimeMillis() + delayMillis);
            int rows = jdbcTemplate.update(
                    "UPDATE tb_seckill_order_outbox SET event_status = ?, next_action_time = ?, " +
                            "last_publish_error = ?, last_error = ?, event_lease_token = NULL, " +
                            "update_time = CURRENT_TIMESTAMP " +
                            "WHERE flow_id = ? AND event_status = ? AND event_lease_token = ?",
                    OUTBOX_STATUS_PUBLISH_FAILED,
                    nextPublishTime,
                    truncate(e.getMessage()),
                    truncate(e.getMessage()),
                    row.getFlowId(),
                    OUTBOX_STATUS_SENDING,
                    row.getLeaseToken()
            );
            if (rows == 1) {
                log.warn("Outbox发布失败，flowId={}, publishAttempt={}, nextDelayMs={}, cause={}",
                        row.getFlowId(), row.getPublishRetryCount(), delayMillis, e.getMessage());
                return true;
            }
            log.info("忽略过期Outbox发送者的失败回写，flowId={}, leaseToken={}",
                    row.getFlowId(), row.getLeaseToken());
            return false;
        } catch (Exception updateException) {
            log.warn("Outbox失败状态回写异常，flowId={}, cause={}",
                    row.getFlowId(), updateException.getMessage());
            return false;
        }
    }

    long publishRetryDelayMillis(int attempt) {
        long base = Math.max(1L, properties.getOrderOutboxPublishRetryBaseMillis());
        long max = Math.max(base, properties.getOrderOutboxPublishRetryMaxMillis());
        int shift = Math.min(20, Math.max(0, attempt - 1));
        long exponential = base > (Long.MAX_VALUE >> shift) ? max : base << shift;
        long capped = Math.min(max, exponential);
        long jitterBound = Math.max(1L, Math.min(base, Math.max(1L, capped / 4)));
        return Math.min(max, capped + ThreadLocalRandom.current().nextLong(jitterBound));
    }

    boolean acquireShardLease(JdbcTemplate jdbcTemplate, int shardNo) {
        // 同一库存分片同一时刻只允许一个应用实例执行扫描，发送 worker 仍可并行工作。
        jdbcTemplate.update(
                "INSERT IGNORE INTO tb_seckill_outbox_worker_lease (shard_no, owner_id, lease_until) " +
                        "VALUES (?, '', CURRENT_TIMESTAMP)",
                shardNo
        );
        int rows = jdbcTemplate.update(
                "UPDATE tb_seckill_outbox_worker_lease SET owner_id = ?, " +
                        "lease_until = DATE_ADD(CURRENT_TIMESTAMP, INTERVAL ? SECOND), " +
                        "update_time = CURRENT_TIMESTAMP WHERE shard_no = ? " +
                        "AND (owner_id = ? OR lease_until <= CURRENT_TIMESTAMP)",
                workerId,
                Math.max(2, properties.getOrderOutboxShardLeaseSeconds()),
                shardNo,
                workerId
        );
        return rows == 1;
    }

    private void releaseShardLeases() {
        if (outboxDataSourceManager == null) {
            return;
        }
        for (SeckillOutboxDataSourceManager.OutboxShardAccess shard : outboxDataSourceManager.allShards()) {
            try {
                shard.getJdbcTemplate().update(
                        "UPDATE tb_seckill_outbox_worker_lease SET lease_until = CURRENT_TIMESTAMP, " +
                                "update_time = CURRENT_TIMESTAMP WHERE shard_no = ? AND owner_id = ?",
                        shard.getShardNo(),
                        workerId
                );
            } catch (Exception e) {
                log.debug("Outbox分片租约释放失败，shardNo={}, cause={}",
                        shard.getShardNo(), e.getMessage());
            }
        }
    }

    private String truncate(String message) {
        if (message == null) {
            return null;
        }
        return message.length() <= 512 ? message : message.substring(0, 512);
    }

    enum ClaimType {
        PUBLISH_FAILED,
        EXPIRED_SENDING,
        PENDING
    }

    @Data
    static class OutboxRow {
        private Long flowId;
        private Long orderId;
        private Long userId;
        private Long voucherId;
        private Integer stockShardNo;
        private Integer bucketNo;
        private Integer publishRetryCount;
        private String leaseToken;
    }
}
