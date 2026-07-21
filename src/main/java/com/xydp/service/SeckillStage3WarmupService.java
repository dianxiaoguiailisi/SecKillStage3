package com.xydp.service;

import com.xydp.config.SeckillShardingProperties;
import com.xydp.dto.SeckillStage3WarmupResult;
import com.xydp.entity.SeckillVoucher;
import lombok.Data;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.EmptyResultDataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.BatchPreparedStatementSetter;
import org.springframework.stereotype.Service;

import javax.annotation.Resource;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.ZoneId;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 阶段三分片分桶预热与初始化。
 */
@Slf4j
@Service
public class SeckillStage3WarmupService {

    @Resource
    private SeckillShardingProperties properties;

    @Resource
    private SeckillShardDataSourceManager shardManager;

    @Resource
    private StringRedisTemplate stringRedisTemplate;

    @Resource
    private SeckillStage3SurvivorBucketService survivorBucketService;

    public boolean enabled() {
        return properties.isEnabled();
    }

    public SeckillStage3WarmupResult warmup(Long voucherId) {
        if (!properties.isEnabled()) {
            throw new IllegalStateException("阶段三未启用");
        }
        SeckillVoucher center = queryCenterVoucher(voucherId);
        if (center == null) {
            throw new IllegalArgumentException("秒杀中心桶不存在：" + voucherId);
        }
        // 固定“物理分片数 × 每分片桶数”，活动期间不动态扩桶，优先保证路由稳定。
        int shardCount = shardManager.shardCount();
        int bucketCount = Math.max(1, properties.getBucketCountPerShard());
        int totalStock = resolveSaleableStock(center);

        SeckillStage3WarmupResult result = new SeckillStage3WarmupResult();
        result.setVoucherId(voucherId);
        result.setTotalStock(totalStock);
        result.setVersion(center.getVersion() == null ? 0L : center.getVersion());
        result.setShardCount(shardCount);
        result.setBucketCountPerShard(bucketCount);

        // 先确保数据库桶存在，再用数据库真实桶库存构建 Redis 路由缓存。
        boolean initialized = initializeMissingBuckets(voucherId, shardCount, bucketCount, totalStock);
        result.setInitialized(initialized);
        result.setRedisWarmed(warmupRedis(voucherId, center, result));
        result.setDatabaseWarmed(warmupDatabase(voucherId));
        return result;
    }

    private SeckillVoucher queryCenterVoucher(Long voucherId) {
        try {
            return shardManager.shard(0).getJdbcTemplate().queryForObject(
                    "SELECT voucher_id, stock, saleable_quantity, occupy_quantity, setting_quantity, " +
                            "survivor_bucket, version, create_time, begin_time, end_time, update_time " +
                            "FROM tb_seckill_voucher WHERE voucher_id = ?",
                    (rs, rowNum) -> {
                        SeckillVoucher voucher = new SeckillVoucher();
                        voucher.setVoucherId(rs.getLong("voucher_id"));
                        voucher.setStock(rs.getInt("stock"));
                        voucher.setSaleableQuantity(rs.getInt("saleable_quantity"));
                        voucher.setOccupyQuantity(rs.getInt("occupy_quantity"));
                        voucher.setSettingQuantity(rs.getInt("setting_quantity"));
                        voucher.setSurvivorBucket(rs.getString("survivor_bucket"));
                        voucher.setVersion(rs.getLong("version"));
                        voucher.setCreateTime(rs.getTimestamp("create_time").toLocalDateTime());
                        voucher.setBeginTime(rs.getTimestamp("begin_time").toLocalDateTime());
                        voucher.setEndTime(rs.getTimestamp("end_time").toLocalDateTime());
                        voucher.setUpdateTime(rs.getTimestamp("update_time").toLocalDateTime());
                        return voucher;
                    },
                    voucherId
            );
        } catch (EmptyResultDataAccessException e) {
            return null;
        }
    }

    private int resolveSaleableStock(SeckillVoucher center) {
        if (center.getSaleableQuantity() != null) {
            return Math.max(0, center.getSaleableQuantity());
        }
        return Math.max(0, center.getStock() == null ? 0 : center.getStock());
    }

    private boolean initializeMissingBuckets(Long voucherId, int shardCount, int bucketCount, int totalStock) {
        boolean initialized = false;
        for (SeckillShardDataSourceManager.ShardAccess shard : shardManager.allShards()) {
            Integer count = shard.getJdbcTemplate().queryForObject(
                    "SELECT COUNT(*) FROM tb_seckill_voucher_bucket WHERE voucher_id = ?",
                    Integer.class,
                    voucherId
            );
            if (count != null && count > 0) {
                continue;
            }
            // 第一层把中心总库存均分到物理分片，第二层 insertBuckets 再均分到分片内各桶。
            int shardStock = allocate(totalStock, shardCount, shard.getShardNo());
            insertBuckets(shard, voucherId, shardStock, bucketCount);
            initialized = true;
        }
        return initialized;
    }

    private int allocate(int total, int parts, int index) {
        int base = total / parts;
        int remainder = total % parts;
        return base + (index < remainder ? 1 : 0);
    }

    private void insertBuckets(SeckillShardDataSourceManager.ShardAccess shard, Long voucherId,
                               int shardStock, int bucketCount) {
        String sql = "INSERT INTO tb_seckill_voucher_bucket " +
                "(voucher_id, shard_no, bucket_no, stock, version, status) VALUES (?, ?, ?, ?, 0, ?)";
        shard.getJdbcTemplate().batchUpdate(sql, new BatchPreparedStatementSetter() {
            @Override
            public void setValues(PreparedStatement ps, int i) throws SQLException {
                int stock = allocate(shardStock, bucketCount, i);
                ps.setLong(1, voucherId);
                ps.setInt(2, shard.getShardNo());
                ps.setInt(3, i);
                ps.setInt(4, stock);
                ps.setInt(5, stock > 0 ? 1 : 0);
            }

            @Override
            public int getBatchSize() {
                return bucketCount;
            }
        });
        log.info("阶段三库存桶初始化完成，voucherId={}, shardNo={}, shardStock={}, bucketCount={}",
                voucherId, shard.getShardNo(), shardStock, bucketCount);
    }

    private boolean warmupRedis(Long voucherId, SeckillVoucher center, SeckillStage3WarmupResult result) {
        try {
            int actualTotalStock = 0;
            // 先清空存活索引，随后完全以各库存主库查询结果重建，避免残留旧桶。
            stringRedisTemplate.delete(RedisKeys.aliveShards(voucherId));
            stringRedisTemplate.delete(RedisKeys.survivorBuckets(voucherId));

            for (SeckillShardDataSourceManager.ShardAccess shard : shardManager.allShards()) {
                String aliveBucketKey = RedisKeys.aliveBuckets(voucherId, shard.getShardNo());
                stringRedisTemplate.delete(aliveBucketKey);

                List<BucketRow> rows = shard.getJdbcTemplate().query(
                        "SELECT bucket_no, stock, version FROM tb_seckill_voucher_bucket " +
                                "WHERE voucher_id = ? ORDER BY bucket_no",
                        (rs, rowNum) -> {
                            BucketRow row = new BucketRow();
                            row.setBucketNo(rs.getInt("bucket_no"));
                            row.setStock(rs.getInt("stock"));
                            row.setVersion(rs.getLong("version"));
                            return row;
                        },
                        voucherId
                );

                int shardStock = 0;
                for (BucketRow row : rows) {
                    shardStock += row.getStock();
                    String bucketKey = RedisKeys.bucket(voucherId, shard.getShardNo(), row.getBucketNo());
                    Map<String, String> bucket = new HashMap<>();
                    bucket.put("stock", Integer.toString(row.getStock()));
                    bucket.put("version", Long.toString(row.getVersion()));
                    stringRedisTemplate.opsForHash().putAll(bucketKey, bucket);
                    if (row.getStock() > 0) {
                        // survivor_buckets 是C端选桶主入口；alive_shards/alive_buckets保留给调拨与兼容逻辑。
                        stringRedisTemplate.opsForSet().add(aliveBucketKey, Integer.toString(row.getBucketNo()));
                        stringRedisTemplate.opsForSet().add(
                                RedisKeys.survivorBuckets(voucherId),
                                RedisKeys.survivorBucketMember(shard.getShardNo(), row.getBucketNo())
                        );
                    }
                }
                if (shardStock > 0) {
                    stringRedisTemplate.opsForSet().add(RedisKeys.aliveShards(voucherId),
                            Integer.toString(shard.getShardNo()));
                }

                SeckillStage3WarmupResult.ShardBucketSummary summary =
                        new SeckillStage3WarmupResult.ShardBucketSummary();
                summary.setShardNo(shard.getShardNo());
                summary.setShardName(shard.getName());
                summary.setBucketCount(rows.size());
                summary.setStock(shardStock);
                result.getShards().add(summary);
                actualTotalStock += shardStock;
            }

            // Meta 只用于入口快速失败；真实可扣库存始终以数据库所有 bucket.stock 为准。
            Map<String, String> meta = new HashMap<>();
            meta.put("stock", Integer.toString(actualTotalStock));
            meta.put("version", Long.toString(center.getVersion() == null ? 0L : center.getVersion()));
            meta.put("begin", Long.toString(center.getBeginTime().atZone(ZoneId.systemDefault()).toInstant().toEpochMilli()));
            meta.put("end", Long.toString(center.getEndTime().atZone(ZoneId.systemDefault()).toInstant().toEpochMilli()));
            meta.put("shardCount", Integer.toString(shardManager.shardCount()));
            meta.put("bucketCountPerShard", Integer.toString(Math.max(1, properties.getBucketCountPerShard())));
            stringRedisTemplate.opsForHash().putAll(RedisKeys.meta(voucherId), meta);
            result.setTotalStock(actualTotalStock);
            refreshCenterBucketAfterWarmup(voucherId, center, actualTotalStock);
            survivorBucketService.sync(voucherId);
            return true;
        } catch (Exception e) {
            log.warn("阶段三 Redis 预热失败，voucherId={}, cause={}", voucherId, e.getMessage());
            return false;
        }
    }

    private void refreshCenterBucketAfterWarmup(Long voucherId, SeckillVoucher center, int actualTotalStock) {
        int occupyQuantity = Math.max(0, center.getOccupyQuantity() == null ? 0 : center.getOccupyQuantity());
        int settingQuantity = center.getSettingQuantity() == null
                ? actualTotalStock + occupyQuantity
                : Math.max(center.getSettingQuantity(), actualTotalStock + occupyQuantity);
        shardManager.shard(0).getJdbcTemplate().update(
                "UPDATE tb_seckill_voucher " +
                        "SET saleable_quantity = ?, " +
                        "occupy_quantity = ?, " +
                        "setting_quantity = ?, " +
                        "stock = ?, " +
                        "update_time = CURRENT_TIMESTAMP " +
                        "WHERE voucher_id = ?",
                actualTotalStock,
                occupyQuantity,
                settingQuantity,
                actualTotalStock + occupyQuantity,
                voucherId
        );
    }

    private boolean warmupDatabase(Long voucherId) {
        try {
            for (SeckillShardDataSourceManager.ShardAccess shard : shardManager.allShards()) {
                shard.getJdbcTemplate().queryForObject("SELECT 1", Integer.class);
                shard.getJdbcTemplate().queryForList("SHOW VARIABLES LIKE 'hotspot%'");
                shard.getJdbcTemplate().queryForList(
                        "SELECT stock FROM tb_seckill_voucher_bucket WHERE voucher_id = ? LIMIT 1",
                        voucherId
                );
            }
            return true;
        } catch (Exception e) {
            log.warn("阶段三数据库预热失败，voucherId={}, cause={}", voucherId, e.getMessage());
            return false;
        }
    }

    @Data
    private static class BucketRow {
        private int bucketNo;
        private int stock;
        private long version;
    }
}
