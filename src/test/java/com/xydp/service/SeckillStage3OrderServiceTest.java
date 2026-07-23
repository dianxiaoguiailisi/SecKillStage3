package com.xydp.service;

import com.xydp.dto.StockDeductResult;
import com.xydp.utils.RedisIdWorker;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.SQLException;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class SeckillStage3OrderServiceTest {

    private final SeckillStage3OrderService service = new SeckillStage3OrderService();

    @Test
    void recognizesPolarDbConditionalRollbackAsDefiniteInsufficient() {
        SQLException cause = new SQLException("Inventory conditional hints didn't match with result");
        RuntimeException wrapped = new RuntimeException("inventory transaction failed", cause);

        assertTrue(service.isDefiniteBucketStockInsufficient(wrapped));
    }

    @Test
    void doesNotTreatConnectionFailureAsDefiniteInsufficient() {
        SQLException cause = new SQLException("Communications link failure");

        assertFalse(service.isDefiniteBucketStockInsufficient(cause));
    }

    @Test
    void writesFlowThenOutboxAndKeepsInventoryHintAsLastStatement() {
        SeckillShardDataSourceManager.ShardAccess shard =
                mock(SeckillShardDataSourceManager.ShardAccess.class);
        JdbcTemplate jdbcTemplate = mock(JdbcTemplate.class);
        TransactionTemplate transactionTemplate = mock(TransactionTemplate.class);
        RedisIdWorker redisIdWorker = mock(RedisIdWorker.class);

        when(shard.getShardNo()).thenReturn(0);
        when(shard.getJdbcTemplate()).thenReturn(jdbcTemplate);
        when(shard.getTransactionTemplate()).thenReturn(transactionTemplate);
        when(redisIdWorker.nextId("stock_flow")).thenReturn(99L);
        when(transactionTemplate.execute(any())).thenAnswer(invocation -> {
            TransactionCallback<?> callback = invocation.getArgument(0);
            return callback.doInTransaction(mock(org.springframework.transaction.TransactionStatus.class));
        });

        StockDeductResult stock = new StockDeductResult();
        stock.setStock(9);
        stock.setVersion(2L);
        doReturn(stock).when(jdbcTemplate).execute(any(ConnectionCallback.class));

        ReflectionTestUtils.setField(service, "redisIdWorker", redisIdWorker);
        ReflectionTestUtils.invokeMethod(
                service,
                "createOrderAndDeduct",
                shard,
                10L,
                20L,
                30L,
                1
        );

        InOrder order = inOrder(jdbcTemplate);
        order.verify(jdbcTemplate).update(
                contains("INSERT INTO tb_seckill_stock_flow"),
                any(), any(), any(), any(), any(), any(), any());
        order.verify(jdbcTemplate).update(
                contains("INSERT INTO tb_seckill_order_outbox"),
                any(), any(), any(), any(), any(), any(), any());
        order.verify(jdbcTemplate).execute(any(ConnectionCallback.class));
    }
}
