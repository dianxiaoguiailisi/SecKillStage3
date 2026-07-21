package com.xydp.service;

import com.xydp.config.SeckillShardingProperties;
import lombok.Data;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import javax.annotation.PostConstruct;
import javax.annotation.PreDestroy;
import javax.annotation.Resource;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * 阶段三中心桶异步汇总。
 *
 * 下单主链路只扣 bucket，不同步更新中心桶；这里从库存流水可恢复地汇总到中心展示库存，
 * 避免进程内存聚合在应用重启时丢失。
 */
@Slf4j
@Service
public class SeckillStage3CenterSyncService {

    private static final int FLOW_TYPE_DEDUCT = 1;
    private static final int FLOW_TYPE_ADMIN_DECREASE = 4;

    @Resource
    private SeckillShardingProperties properties;

    @Resource
    private SeckillShardDataSourceManager shardManager;

    private ScheduledExecutorService scheduler;

    @PostConstruct
    public void init() {
        if (!properties.isEnabled()) {
            return;
        }
        scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread thread = new Thread(r, "seckill-stage3-center-sync");
            thread.setDaemon(true);
            return thread;
        });
        initializeBaselineSafely();
        long interval = Math.max(50L, properties.getCenterSyncIntervalMillis());
        scheduler.scheduleWithFixedDelay(this::flushSafely, interval, interval, TimeUnit.MILLISECONDS);
    }

    @PreDestroy
    public void shutdown() {
        flushSafely();
        if (scheduler != null) {
            scheduler.shutdownNow();
        }
    }

    public void recordDeduct(Long voucherId) {
        recordDeduct(voucherId, 1L);
    }

    public void recordDeduct(Long voucherId, long quantity) {
        // 兼容旧调用点。中心桶展示库存现在由 tb_seckill_stock_flow 可恢复汇总。
    }

    private void flushSafely() {
        try {
            flush();
        } catch (Exception e) {
            log.warn("阶段三中心桶异步汇总异常，cause={}", e.getMessage());
        }
    }

    private void initializeBaselineSafely() {
        try {
            initializeBaseline();
        } catch (Exception e) {
            log.warn("阶段三中心桶汇总基线初始化失败，cause={}", e.getMessage());
        }
    }

    private void initializeBaseline() {
        if (!properties.isEnabled() || shardManager.shardCount() == 0) {
            return;
        }
        JdbcTemplate centerJdbcTemplate = shardManager.shard(0).getJdbcTemplate();
        for (SeckillShardDataSourceManager.ShardAccess sourceShard : shardManager.allShards()) {
            Long markerCount = centerJdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM tb_seckill_center_sync_flow WHERE source_shard_no = ?",
                    Long.class,
                    sourceShard.getShardNo()
            );
            if (markerCount != null && markerCount > 0) {
                continue;
            }
            // 首次上线时以现有最大流水为基线，防止已经体现在中心表的历史库存再被扣一次。
            Long maxFlowId = sourceShard.getJdbcTemplate().queryForObject(
                    "SELECT COALESCE(MAX(id), 0) FROM tb_seckill_stock_flow WHERE flow_type IN (?, ?)",
                    Long.class,
                    FLOW_TYPE_DEDUCT,
                    FLOW_TYPE_ADMIN_DECREASE
            );
            if (maxFlowId == null || maxFlowId <= 0) {
                continue;
            }
            centerJdbcTemplate.update(
                    "INSERT IGNORE INTO tb_seckill_center_sync_flow " +
                            "(source_shard_no, flow_id, voucher_id, change_quantity, flow_type) VALUES (?, ?, 0, 0, 0)",
                    sourceShard.getShardNo(),
                    maxFlowId
            );
        }
    }

    private void flush() {
        if (!properties.isEnabled() || shardManager.shardCount() == 0) {
            return;
        }
        for (SeckillShardDataSourceManager.ShardAccess shard : shardManager.allShards()) {
            syncShard(shard);
        }
    }

    private void syncShard(SeckillShardDataSourceManager.ShardAccess sourceShard) {
        SeckillShardDataSourceManager.ShardAccess centerShard = shardManager.shard(0);
        // 按每个来源 shard 的 flow_id 增量拉取，无需在 C 端扣减请求中跨库更新中心表。
        long lastFlowId = queryLastSyncedFlowId(centerShard.getJdbcTemplate(), sourceShard.getShardNo());
        List<FlowRow> rows = sourceShard.getJdbcTemplate().query(
                "SELECT id, voucher_id, change_quantity, flow_type FROM tb_seckill_stock_flow " +
                        "WHERE id > ? AND flow_type IN (?, ?) ORDER BY id LIMIT ?",
                (rs, rowNum) -> {
                    FlowRow row = new FlowRow();
                    row.setFlowId(rs.getLong("id"));
                    row.setVoucherId(rs.getLong("voucher_id"));
                    row.setChangeQuantity(rs.getInt("change_quantity"));
                    row.setFlowType(rs.getInt("flow_type"));
                    return row;
                },
                lastFlowId,
                FLOW_TYPE_DEDUCT,
                FLOW_TYPE_ADMIN_DECREASE,
                Math.max(1, properties.getCenterSyncBatchSize())
        );
        for (FlowRow row : rows) {
            applyCenterDelta(centerShard, sourceShard.getShardNo(), row);
        }
    }

    private long queryLastSyncedFlowId(JdbcTemplate centerJdbcTemplate, int sourceShardNo) {
        Long lastFlowId = centerJdbcTemplate.queryForObject(
                "SELECT COALESCE(MAX(flow_id), 0) FROM tb_seckill_center_sync_flow WHERE source_shard_no = ?",
                Long.class,
                sourceShardNo
        );
        return lastFlowId == null ? 0L : lastFlowId;
    }

    private void applyCenterDelta(SeckillShardDataSourceManager.ShardAccess centerShard, int sourceShardNo, FlowRow row) {
        centerShard.getTransactionTemplate().execute(status -> {
            JdbcTemplate jdbcTemplate = centerShard.getJdbcTemplate();
            // 先写「来源 shard + flow_id」唯一标记，再更新中心表，二者处于同一本地事务。
            // 后台任务即使重启或重复扫描，同一条流水也只会生效一次。
            int markerRows = jdbcTemplate.update(
                    "INSERT IGNORE INTO tb_seckill_center_sync_flow " +
                            "(source_shard_no, flow_id, voucher_id, change_quantity, flow_type) VALUES (?, ?, ?, ?, ?)",
                    sourceShardNo,
                    row.getFlowId(),
                    row.getVoucherId(),
                    row.getChangeQuantity(),
                    row.getFlowType()
            );
            if (markerRows != 1) {
                return null;
            }
            // 中心表是异步汇总/展示口径；是否能继续售卖仍以物理桶的条件更新为准。
            int rows = jdbcTemplate.update(
                    "UPDATE tb_seckill_voucher " +
                            "SET saleable_quantity = GREATEST(saleable_quantity + ?, 0), " +
                            "stock = GREATEST(stock + ?, 0), " +
                            "version = version + ?, " +
                            "update_time = CURRENT_TIMESTAMP " +
                            "WHERE voucher_id = ?",
                    row.getChangeQuantity(),
                    row.getChangeQuantity(),
                    Math.abs(row.getChangeQuantity()),
                    row.getVoucherId()
            );
            if (rows != 1) {
                throw new IllegalStateException("中心桶不存在：" + row.getVoucherId());
            }
            return null;
        });
    }

    @Data
    private static class FlowRow {
        private Long flowId;
        private Long voucherId;
        private Integer changeQuantity;
        private Integer flowType;
    }
}
