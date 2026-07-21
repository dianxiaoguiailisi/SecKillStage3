package com.xydp.service;

import com.xydp.config.SeckillShardingProperties;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import javax.annotation.PostConstruct;
import javax.annotation.PreDestroy;
import javax.annotation.Resource;
import java.util.ArrayList;
import java.util.List;

/**
 * Outbox/订单对账专用的小连接池。
 * 数据库仍是原库存分片，但不再与前台条件扣减共用应用侧Hikari连接池，
 * 避免MQ故障/积压时后台任务耗尽扣减连接。
 */
@Slf4j
@Service
public class SeckillOutboxDataSourceManager {

    @Resource
    private SeckillShardingProperties properties;

    private final List<OutboxShardAccess> shards = new ArrayList<>();

    @PostConstruct
    public void init() {
        if (!properties.isEnabled() || !properties.isAsyncOrderEnabled()) {
            return;
        }
        int index = 0;
        for (SeckillShardingProperties.Shard shard : properties.getShards()) {
            HikariConfig config = new HikariConfig();
            config.setDriverClassName("com.mysql.jdbc.Driver");
            config.setJdbcUrl(shard.getJdbcUrl());
            config.setUsername(shard.getUsername());
            config.setPassword(shard.getPassword());
            config.setPoolName("seckill-outbox-" + index + "-" + shard.getName());
            int maxPoolSize = Math.max(1, properties.getOrderOutboxDataSourceMaximumPoolSize());
            config.setMaximumPoolSize(maxPoolSize);
            config.setMinimumIdle(Math.min(maxPoolSize,
                    Math.max(0, properties.getOrderOutboxDataSourceMinimumIdle())));
            config.setConnectionTimeout(Math.max(250L,
                    properties.getOrderOutboxDataSourceConnectionTimeoutMillis()));
            config.setIdleTimeout(600000L);
            config.setMaxLifetime(1800000L);
            config.setInitializationFailTimeout(-1);

            HikariDataSource dataSource = new HikariDataSource(config);
            shards.add(new OutboxShardAccess(index, shard.getName(), dataSource, new JdbcTemplate(dataSource)));
            log.info("Outbox独立数据源初始化完成，shardNo={}, name={}, maxPoolSize={}",
                    index, shard.getName(), maxPoolSize);
            index++;
        }
    }

    @PreDestroy
    public void shutdown() {
        for (OutboxShardAccess shard : shards) {
            shard.getDataSource().close();
        }
    }

    public int shardCount() {
        return shards.size();
    }

    public List<OutboxShardAccess> allShards() {
        return shards;
    }

    public OutboxShardAccess shard(int shardNo) {
        if (shards.isEmpty()) {
            throw new IllegalStateException("Outbox独立数据源未初始化");
        }
        return shards.get(Math.floorMod(shardNo, shards.size()));
    }

    @Getter
    public static class OutboxShardAccess {
        private final int shardNo;
        private final String name;
        private final HikariDataSource dataSource;
        private final JdbcTemplate jdbcTemplate;

        private OutboxShardAccess(int shardNo, String name, HikariDataSource dataSource,
                                  JdbcTemplate jdbcTemplate) {
            this.shardNo = shardNo;
            this.name = name;
            this.dataSource = dataSource;
            this.jdbcTemplate = jdbcTemplate;
        }
    }
}
