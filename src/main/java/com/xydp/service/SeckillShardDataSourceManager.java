package com.xydp.service;

import com.xydp.config.SeckillShardingProperties;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import javax.annotation.PostConstruct;
import javax.annotation.PreDestroy;
import javax.annotation.Resource;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * 阶段三分片数据源管理。
 *
 * 不替换 Spring Boot 默认数据源，避免影响阶段一/二链路；阶段三通过这里显式路由到目标 PolarDB 集群。
 */
@Slf4j
@Service
public class SeckillShardDataSourceManager {

    @Resource
    private SeckillShardingProperties properties;

    private final List<ShardAccess> shards = new ArrayList<>();

    @PostConstruct
    public void init() {
        if (!properties.isEnabled()) {
            return;
        }
        if (properties.getShards() == null || properties.getShards().isEmpty()) {
            throw new IllegalStateException("阶段三已启用，但 seckill.sharding.shards 未配置");
        }
        int index = 0;
        for (SeckillShardingProperties.Shard shard : properties.getShards()) {
            HikariConfig hikariConfig = new HikariConfig();
            hikariConfig.setDriverClassName("com.mysql.jdbc.Driver");
            hikariConfig.setJdbcUrl(shard.getJdbcUrl());
            hikariConfig.setUsername(shard.getUsername());
            hikariConfig.setPassword(shard.getPassword());
            hikariConfig.setPoolName("seckill-shard-" + index + "-" + shard.getName());
            hikariConfig.setMinimumIdle(16);
            hikariConfig.setMaximumPoolSize(256);
            hikariConfig.setConnectionTimeout(3000);
            hikariConfig.setIdleTimeout(600000);
            hikariConfig.setMaxLifetime(1800000);
            hikariConfig.setInitializationFailTimeout(-1);

            HikariDataSource dataSource = new HikariDataSource(hikariConfig);
            JdbcTemplate jdbcTemplate = new JdbcTemplate(dataSource);
            TransactionTemplate transactionTemplate =
                    new TransactionTemplate(new DataSourceTransactionManager(dataSource));
            shards.add(new ShardAccess(index, shard.getName(), dataSource, jdbcTemplate, transactionTemplate));
            log.info("阶段三秒杀分片数据源初始化完成，shardNo={}, name={}, url={}",
                    index, shard.getName(), shard.getJdbcUrl());
            index++;
        }
    }

    @PreDestroy
    public void shutdown() {
        for (ShardAccess shard : shards) {
            shard.getDataSource().close();
        }
    }

    public boolean enabled() {
        return properties.isEnabled();
    }

    public int shardCount() {
        return shards.size();
    }

    public List<ShardAccess> allShards() {
        return shards;
    }

    public ShardAccess shard(int shardNo) {
        if (shards.isEmpty()) {
            throw new IllegalStateException("阶段三分片数据源未初始化");
        }
        // 所有上层业务都通过 ShardAccess 取得 JDBC 和对应的本地事务模板，
        // 避免把一个事务误用到另一个物理库。
        return shards.get(Math.floorMod(shardNo, shards.size()));
    }

    /**
     * 保留的确定性 hash 路由能力。
     *
     * 当前无快照的秒杀请求不使用此方法，而是从 Redis 全局 survivor_buckets
     * 随机选择「shard:bucket」，否则某个 hash 分片空了会造成有库存却卖不出。
     */
    public int route(Long voucherId, Long userId) {
        if (shards.isEmpty()) {
            throw new IllegalStateException("阶段三分片数据源未初始化");
        }
        return Math.floorMod(Objects.hash(voucherId, userId), shards.size());
    }

    @Getter
    public static class ShardAccess {
        private final int shardNo;
        private final String name;
        private final HikariDataSource dataSource;
        private final JdbcTemplate jdbcTemplate;
        private final TransactionTemplate transactionTemplate;

        private ShardAccess(int shardNo, String name, HikariDataSource dataSource,
                            JdbcTemplate jdbcTemplate, TransactionTemplate transactionTemplate) {
            this.shardNo = shardNo;
            this.name = name;
            this.dataSource = dataSource;
            this.jdbcTemplate = jdbcTemplate;
            this.transactionTemplate = transactionTemplate;
        }
    }
}
