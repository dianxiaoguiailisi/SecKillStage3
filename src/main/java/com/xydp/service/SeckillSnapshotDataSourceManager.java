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

/**
 * 阶段三独立扣减快照库数据源。
 *
 * 快照库与库存分片物理隔离：快照先提交，库存分片随后在本地事务中完成
 * stock_flow 与 bucket 条件扣减。
 */
@Slf4j
@Service
public class SeckillSnapshotDataSourceManager {

    @Resource
    private SeckillShardingProperties properties;

    private HikariDataSource dataSource;

    @Getter
    private JdbcTemplate jdbcTemplate;

    @Getter
    private TransactionTemplate transactionTemplate;

    @PostConstruct
    public void init() {
        if (!properties.isEnabled()) {
            return;
        }
        if (!properties.isSnapshotDataSourceEnabled()) {
            throw new IllegalStateException("阶段三已启用，但独立扣减快照库未启用");
        }

        // 单独创建连接池和事务管理器，确保快照提交不依赖任何库存 shard。
        SeckillShardingProperties.SnapshotDataSource snapshot = properties.getSnapshotDataSource();
        HikariConfig config = new HikariConfig();
        config.setDriverClassName(snapshot.getDriverClassName());
        config.setJdbcUrl(snapshot.getJdbcUrl());
        config.setUsername(snapshot.getUsername());
        config.setPassword(snapshot.getPassword());
        config.setPoolName("seckill-snapshot-local");
        config.setMinimumIdle(Math.max(1, snapshot.getMinimumIdle()));
        config.setMaximumPoolSize(Math.max(1, snapshot.getMaximumPoolSize()));
        config.setConnectionTimeout(Math.max(1000L, snapshot.getConnectionTimeout()));
        config.setIdleTimeout(Math.max(10000L, snapshot.getIdleTimeout()));
        config.setMaxLifetime(Math.max(30000L, snapshot.getMaxLifetime()));
        config.setInitializationFailTimeout(-1);

        dataSource = new HikariDataSource(config);
        jdbcTemplate = new JdbcTemplate(dataSource);
        transactionTemplate = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
        log.info("阶段三独立快照库数据源初始化完成，url={}", snapshot.getJdbcUrl());
    }

    @PreDestroy
    public void shutdown() {
        if (dataSource != null) {
            dataSource.close();
        }
    }

    public boolean enabled() {
        return properties.isEnabled() && properties.isSnapshotDataSourceEnabled()
                && jdbcTemplate != null && transactionTemplate != null;
    }
}
