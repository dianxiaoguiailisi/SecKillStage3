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
 * 阶段三独立订单库数据源。
 *
 * 开启后，MQ 建单写入本地/独立 MySQL 的 tb_voucher_order；库存库只保留
 * 扣减流水和分桶库存，扣减快照由独立快照库保存。
 */
@Slf4j
@Service
public class SeckillOrderDataSourceManager {

    @Resource
    private SeckillShardingProperties properties;

    private HikariDataSource dataSource;

    @Getter
    private JdbcTemplate jdbcTemplate;

    @Getter
    private TransactionTemplate transactionTemplate;

    @PostConstruct
    public void init() {
        if (!properties.isEnabled() || !properties.isOrderDataSourceEnabled()) {
            return;
        }
        // 订单库是 MQ 消费端的落库目标，与前置库存扣减不组成分布式事务。
        SeckillShardingProperties.OrderDataSource orderDataSource = properties.getOrderDataSource();
        HikariConfig hikariConfig = new HikariConfig();
        hikariConfig.setDriverClassName(orderDataSource.getDriverClassName());
        hikariConfig.setJdbcUrl(orderDataSource.getJdbcUrl());
        hikariConfig.setUsername(orderDataSource.getUsername());
        hikariConfig.setPassword(orderDataSource.getPassword());
        hikariConfig.setPoolName("seckill-order-local");
        hikariConfig.setMinimumIdle(Math.max(1, orderDataSource.getMinimumIdle()));
        hikariConfig.setMaximumPoolSize(Math.max(1, orderDataSource.getMaximumPoolSize()));
        hikariConfig.setConnectionTimeout(Math.max(1000L, orderDataSource.getConnectionTimeout()));
        hikariConfig.setIdleTimeout(Math.max(10000L, orderDataSource.getIdleTimeout()));
        hikariConfig.setMaxLifetime(Math.max(30000L, orderDataSource.getMaxLifetime()));
        hikariConfig.setInitializationFailTimeout(-1);

        dataSource = new HikariDataSource(hikariConfig);
        jdbcTemplate = new JdbcTemplate(dataSource);
        transactionTemplate = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
        log.info("阶段三独立订单库数据源初始化完成，url={}", orderDataSource.getJdbcUrl());
    }

    @PreDestroy
    public void shutdown() {
        if (dataSource != null) {
            dataSource.close();
        }
    }

    public boolean enabled() {
        return properties.isEnabled() && properties.isOrderDataSourceEnabled()
                && jdbcTemplate != null && transactionTemplate != null;
    }
}
