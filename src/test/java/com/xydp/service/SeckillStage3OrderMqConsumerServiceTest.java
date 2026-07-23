package com.xydp.service;

import com.xydp.config.SeckillShardingProperties;
import com.xydp.dto.SeckillStage3OrderMessage;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.test.util.ReflectionTestUtils;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class SeckillStage3OrderMqConsumerServiceTest {

    @Test
    void consumerRetryOnlyIncrementsConsumeCounter() {
        SeckillShardDataSourceManager shardManager = mock(SeckillShardDataSourceManager.class);
        SeckillShardDataSourceManager.ShardAccess shard =
                mock(SeckillShardDataSourceManager.ShardAccess.class);
        JdbcTemplate jdbcTemplate = mock(JdbcTemplate.class);
        when(shardManager.shard(0)).thenReturn(shard);
        when(shard.getJdbcTemplate()).thenReturn(jdbcTemplate);

        SeckillStage3OrderMqConsumerService service = new SeckillStage3OrderMqConsumerService();
        ReflectionTestUtils.setField(service, "shardManager", shardManager);
        ReflectionTestUtils.setField(service, "properties", new SeckillShardingProperties());

        SeckillStage3OrderMessage message = new SeckillStage3OrderMessage();
        message.setFlowId(1L);
        message.setStockShardNo(0);
        service.markConsumerRetry(message, new IllegalStateException("order db unavailable"));

        ArgumentCaptor<String> sql = ArgumentCaptor.forClass(String.class);
        verify(jdbcTemplate).update(sql.capture(), any(), any(), any(), any(), any(), any());
        assertTrue(sql.getValue().contains("UPDATE tb_seckill_order_outbox"));
        assertTrue(sql.getValue().contains("consume_retry_count = consume_retry_count + 1"));
        assertFalse(sql.getValue().contains("publish_retry_count"));
    }

    @Test
    void sameShardRejectsDifferentExistingOrderInsteadOfMarkingSuccess() {
        SeckillShardDataSourceManager shardManager = mock(SeckillShardDataSourceManager.class);
        SeckillShardDataSourceManager.ShardAccess shard =
                mock(SeckillShardDataSourceManager.ShardAccess.class);
        JdbcTemplate jdbcTemplate = mock(JdbcTemplate.class);
        TransactionTemplate transactionTemplate = mock(TransactionTemplate.class);
        SeckillOrderDataSourceManager orderDataSourceManager = mock(SeckillOrderDataSourceManager.class);
        SeckillBucketSnapshotService snapshotService = mock(SeckillBucketSnapshotService.class);

        when(orderDataSourceManager.enabled()).thenReturn(false);
        when(shardManager.shard(0)).thenReturn(shard);
        when(shard.getJdbcTemplate()).thenReturn(jdbcTemplate);
        when(shard.getTransactionTemplate()).thenReturn(transactionTemplate);
        when(jdbcTemplate.queryForObject(
                eq("SELECT event_status FROM tb_seckill_order_outbox WHERE flow_id = ?"),
                eq(Integer.class),
                eq(1L)
        )).thenReturn(SeckillStage3OrderOutboxService.OUTBOX_STATUS_PUBLISHED);
        when(jdbcTemplate.update(contains("INSERT IGNORE INTO tb_voucher_order"), any(), any(), any()))
                .thenReturn(0);
        when(jdbcTemplate.queryForObject(
                contains("SELECT COUNT(*) FROM tb_voucher_order"),
                eq(Integer.class),
                eq(2L),
                eq(3L),
                eq(4L)
        )).thenReturn(0);
        when(transactionTemplate.execute(any())).thenAnswer(invocation -> {
            TransactionCallback<?> callback = invocation.getArgument(0);
            return callback.doInTransaction(mock(org.springframework.transaction.TransactionStatus.class));
        });

        SeckillStage3OrderMqConsumerService service = new SeckillStage3OrderMqConsumerService();
        ReflectionTestUtils.setField(service, "shardManager", shardManager);
        ReflectionTestUtils.setField(service, "properties", new SeckillShardingProperties());
        ReflectionTestUtils.setField(service, "orderDataSourceManager", orderDataSourceManager);
        ReflectionTestUtils.setField(service, "snapshotService", snapshotService);

        SeckillStage3OrderMessage message = new SeckillStage3OrderMessage();
        message.setFlowId(1L);
        message.setOrderId(2L);
        message.setUserId(3L);
        message.setVoucherId(4L);
        message.setStockShardNo(0);

        assertThrows(IllegalStateException.class, () -> service.createOrder(message));
    }
}
