package com.xydp.config;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;

/**
 * 阶段三秒杀分片与分桶配置。
 */
@Data
@Component
@ConfigurationProperties(prefix = "seckill.sharding")
public class SeckillShardingProperties {

    /**
     * 是否启用阶段三分片分桶链路。
     */
    private boolean enabled = false;

    /**
     * 每个数据库分片内的库存桶数量。
     */
    private int bucketCountPerShard = 64;

    /**
     * 单次下单最多重试几个库存桶。
     */
    private int maxRetryTimes = 32;

    /**
     * 单次下单最多允许几次明确库存不足后的同分片换桶。
     */
    private int maxBucketRouteAttempts = 8;

    /**
     * 单次下单最多容忍几次连接池/JDBC 连接类异常。
     */
    private int maxConnectionRetryTimes = 2;

    /**
     * 可恢复 DB 重试日志 WARN 采样间隔。小于等于 0 表示不输出采样 WARN。
     */
    private int retryableLogSampleRate = 1000;

    /**
     * 全局允许进入阶段三 DB 扣减链路的并发数。
     */
    private int globalPermits = 384;

    /**
     * 全局并发计数 key 的兜底 TTL，防止应用异常退出造成许可泄漏。
     */
    private long globalLimitTtlMillis = 30000L;

    /**
     * 同 shard 异步调拨开关。
     */
    private boolean transferEnabled = true;

    /**
     * source bucket 库存小于等于该值时不再调拨。
     */
    private int transferThreshold = 32;

    /**
     * 单次最多调拨数量。
     */
    private int transferBatchSize = 128;

    /**
     * 调拨任务队列容量。
     */
    private int transferQueueCapacity = 4096;

    /**
     * 调拨 worker 数。
     */
    private int transferThreads = 2;

    /**
     * 调拨目标 bucket 分布式锁持有时间。
     */
    private long transferLockLeaseMillis = 3000L;

    /**
     * 同一个目标 bucket 调拨任务入队防抖时间。
     */
    private long transferDebounceMillis = 1000L;

    /**
     * 是否启用阶段三异步建单 outbox。
     */
    private boolean asyncOrderEnabled = true;

    /**
     * 单次扫描最多处理多少条待建单消息。
     */
    private int orderOutboxBatchSize = 512;

    /**
     * 旧Outbox扫描线程配置，P2后单实例固定一个扫描线程，字段仅保留配置兼容。
     */
    @Deprecated
    private int orderOutboxThreads = 1;

    /**
     * Outbox 可靠发送 worker 数；扫描与等待Confirm解耦。
     */
    private int orderOutboxSendThreads = 8;

    /**
     * 每个发送worker一次批量发布并等待Confirm的消息数。
     */
    private int orderOutboxPublishBatchSize = 64;

    /**
     * 已认领待发送事件的有界内存队列容量。
     */
    private int orderOutboxQueueCapacity = 4096;

    /**
     * outbox 扫描间隔。
     */
    private long orderOutboxIntervalMillis = 50L;

    /**
     * 连续空扫描时的最大自适应退避时间。
     */
    private long orderOutboxEmptyBackoffMaxMillis = 1000L;

    /**
     * outbox 单条消息最大重试次数。
     */
    private int orderOutboxMaxRetryTimes = 100;

    /**
     * 处理中消息超过该秒数会被重新认领。
     */
    private int orderOutboxProcessingTimeoutSeconds = 10;

    /**
     * RabbitMQ publisher confirm 等待时间。
     */
    private long orderOutboxRabbitConfirmTimeoutMillis = 3000L;

    /**
     * MQ发布失败指数退避的基础与最大延迟。
     */
    private long orderOutboxPublishRetryBaseMillis = 500L;

    private long orderOutboxPublishRetryMaxMillis = 60000L;

    /**
     * 多实例之间的库存分片扫描权租约时间。
     */
    private int orderOutboxShardLeaseSeconds = 5;

    /**
     * Outbox独立小连接池，防止消息积压耗尽库存扣减连接。
     */
    private int orderOutboxDataSourceMinimumIdle = 1;

    private int orderOutboxDataSourceMaximumPoolSize = 8;

    private long orderOutboxDataSourceConnectionTimeoutMillis = 1000L;

    /**
     * MQ 建单消费失败最大重试次数。
     */
    private int orderConsumerMaxRetryTimes = 5;

    /**
     * MQ 建单消费失败进入重试队列后的延迟时间。
     */
    private long orderConsumerRetryDelayMillis = 2000L;

    /**
     * 是否启用“库存已扣、订单未创建”的终态失败对账补建。
     */
    private boolean orderReconcileEnabled = true;

    /**
     * 对账任务扫描间隔。
     */
    private long orderReconcileIntervalMillis = 30000L;

    /**
     * 单分片每次最多对账的终态失败事件数。
     */
    private int orderReconcileBatchSize = 128;

    /**
     * FAILED 持续多少秒后才允许自动补建，避免与消费线程竞争。
     */
    private int orderReconcileMinAgeSeconds = 30;

    /**
     * 单个扣减事件最多自动补建次数，超过后保留FAILED等待告警/人工处理。
     */
    private int orderReconcileMaxAttempts = 20;

    /**
     * 对账抢占租约时间。
     */
    private int orderReconcileLeaseSeconds = 30;

    /**
     * PUBLISHED/CONSUMING 超过该时间才进入低频对账恢复，不由Outbox普通扫描重发。
     */
    private int orderReconcileStaleSeconds = 300;

    /**
     * 中心桶从库存流水补偿汇总的扫描批次大小。
     */
    private int centerSyncBatchSize = 512;

    /**
     * 中心桶从库存流水补偿汇总的扫描间隔。
     */
    private long centerSyncIntervalMillis = 200L;

    /**
     * 是否启用独立扣减快照库。阶段三两段式扣减链路要求开启。
     */
    private boolean snapshotDataSourceEnabled = true;

    /**
     * 扣减快照库数据源。默认指向本地 Docker MySQL 的 hmdp_snapshot 库。
     */
    private SnapshotDataSource snapshotDataSource = new SnapshotDataSource();

    /**
     * 是否把阶段三订单表写入独立订单库。
     */
    private boolean orderDataSourceEnabled = false;

    /**
     * 阶段三订单库数据源配置。开启后 tb_voucher_order 会写入这里。
     */
    private OrderDataSource orderDataSource = new OrderDataSource();

    /**
     * 是否启用阶段三中心桶库存调整后台任务。
     */
    private boolean stockAdjustmentEnabled = true;

    /**
     * 单次扫描最多处理多少条库存调整明细。
     */
    private int stockAdjustmentBatchSize = 128;

    /**
     * 库存调整扫描间隔。
     */
    private long stockAdjustmentIntervalMillis = 200L;

    /**
     * 库存调整明细最大重试次数。
     */
    private int stockAdjustmentMaxRetryTimes = 100;

    /**
     * 处理中库存调整明细超过该秒数会被重新认领。
     */
    private int stockAdjustmentProcessingTimeoutSeconds = 10;

    /**
     * 分片数据源列表。第一个分片通常也是中心桶所在分片。
     */
    private List<Shard> shards = new ArrayList<>();

    @Data
    public static class Shard {
        private String name;
        private String jdbcUrl;
        private String username;
        private String password;
    }

    @Data
    public static class OrderDataSource {
        private String driverClassName = "com.mysql.jdbc.Driver";
        private String jdbcUrl = "jdbc:mysql://127.0.0.1:3306/hmdp?useSSL=false&serverTimezone=Asia/Shanghai&allowPublicKeyRetrieval=true&useUnicode=true&characterEncoding=utf8";
        private String username = "root";
        private String password = "123456";
        private int minimumIdle = 8;
        private int maximumPoolSize = 128;
        private long connectionTimeout = 3000L;
        private long idleTimeout = 600000L;
        private long maxLifetime = 1800000L;
    }

    @Data
    public static class SnapshotDataSource {
        private String driverClassName = "com.mysql.jdbc.Driver";
        private String jdbcUrl = "jdbc:mysql://127.0.0.1:3306/hmdp_snapshot?useSSL=false&serverTimezone=Asia/Shanghai&allowPublicKeyRetrieval=true&useUnicode=true&characterEncoding=utf8";
        private String username = "root";
        private String password = "123456";
        private int minimumIdle = 8;
        private int maximumPoolSize = 128;
        private long connectionTimeout = 3000L;
        private long idleTimeout = 600000L;
        private long maxLifetime = 1800000L;
    }
}
