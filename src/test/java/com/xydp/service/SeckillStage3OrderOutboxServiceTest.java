package com.xydp.service;

import com.xydp.config.SeckillShardingProperties;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.util.ReflectionTestUtils;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class SeckillStage3OrderOutboxServiceTest {

    @Test
    void markSentRequiresSendingStateAndCurrentLeaseToken() {
        JdbcTemplate jdbcTemplate = mock(JdbcTemplate.class);
        when(jdbcTemplate.update(anyString(), any(), any(), any(), any(), any())).thenReturn(1);
        SeckillStage3OrderOutboxService service = service();
        SeckillStage3OrderOutboxService.OutboxRow row = row("lease-a");

        assertTrue(service.markSent(jdbcTemplate, row));

        ArgumentCaptor<String> sql = ArgumentCaptor.forClass(String.class);
        verify(jdbcTemplate).update(sql.capture(), any(), any(), any(), any(), any());
        assertTrue(sql.getValue().contains("UPDATE tb_seckill_order_outbox"));
        assertTrue(sql.getValue().contains("WHERE flow_id = ?"));
        assertTrue(sql.getValue().contains("event_status = ? AND event_lease_token = ?"));
    }

    @Test
    void staleSenderCannotOverwriteNewerState() {
        JdbcTemplate jdbcTemplate = mock(JdbcTemplate.class);
        SeckillStage3OrderOutboxService service = service();

        assertFalse(service.markFailed(jdbcTemplate, row("expired-lease"), new RuntimeException("timeout")));
    }

    @Test
    void claimBatchUsesPolarDbReturningAndKeepsLeaseTokenForFencing() throws Exception {
        JdbcTemplate jdbcTemplate = mock(JdbcTemplate.class);
        Connection connection = mock(Connection.class);
        PreparedStatement statement = mock(PreparedStatement.class);
        ResultSet resultSet = mock(ResultSet.class);

        when(connection.prepareStatement(anyString())).thenReturn(statement);
        when(statement.execute()).thenReturn(true);
        when(statement.getResultSet()).thenReturn(resultSet);
        when(resultSet.next()).thenReturn(true, true, false);
        when(resultSet.getLong("flow_id")).thenReturn(101L, 102L);
        when(resultSet.getLong("order_id")).thenReturn(201L, 202L);
        when(resultSet.getLong("user_id")).thenReturn(301L, 302L);
        when(resultSet.getLong("voucher_id")).thenReturn(401L, 402L);
        when(resultSet.getInt("stock_shard_no")).thenReturn(0, 1);
        when(resultSet.getInt("bucket_no")).thenReturn(10, 20);
        when(resultSet.getInt("publish_retry_count")).thenReturn(1, 2);
        when(jdbcTemplate.execute(
                org.mockito.ArgumentMatchers
                        .<ConnectionCallback<List<SeckillStage3OrderOutboxService.OutboxRow>>>any()
        )).thenAnswer(invocation -> {
            ConnectionCallback<List<SeckillStage3OrderOutboxService.OutboxRow>> callback =
                    invocation.getArgument(0);
            return callback.doInConnection(connection);
        });

        SeckillStage3OrderOutboxService service = service();
        List<SeckillStage3OrderOutboxService.OutboxRow> rows = service.claimBatch(
                jdbcTemplate,
                SeckillStage3OrderOutboxService.ClaimType.PENDING,
                64,
                10,
                100
        );

        assertEquals(2, rows.size());
        assertEquals(101L, rows.get(0).getFlowId());
        assertEquals(102L, rows.get(1).getFlowId());
        assertNotNull(rows.get(0).getLeaseToken());
        assertEquals(rows.get(0).getLeaseToken(), rows.get(1).getLeaseToken());

        ArgumentCaptor<String> returningSql = ArgumentCaptor.forClass(String.class);
        verify(connection).prepareStatement(returningSql.capture());
        assertTrue(returningSql.getValue().contains("CALL DBMS_TRANS.RETURNING"));
        assertTrue(returningSql.getValue().contains("UPDATE tb_seckill_order_outbox"));
        assertTrue(returningSql.getValue().contains("ORDER BY next_action_time, flow_id LIMIT"));

        ArgumentCaptor<String> leaseToken = ArgumentCaptor.forClass(String.class);
        verify(statement).setInt(1, SeckillStage3OrderOutboxService.OUTBOX_STATUS_SENDING);
        verify(statement).setString(eq(2), leaseToken.capture());
        verify(statement).setInt(3, 10);
        verify(statement).setInt(4, 100);
        verify(statement).setInt(5, SeckillStage3OrderOutboxService.OUTBOX_STATUS_PENDING);
        verify(statement).setInt(6, 64);
        assertEquals(leaseToken.getValue(), rows.get(0).getLeaseToken());
    }

    private SeckillStage3OrderOutboxService.OutboxRow row(String leaseToken) {
        SeckillStage3OrderOutboxService.OutboxRow row = new SeckillStage3OrderOutboxService.OutboxRow();
        row.setFlowId(1L);
        row.setOrderId(2L);
        row.setVoucherId(3L);
        row.setUserId(4L);
        row.setStockShardNo(0);
        row.setBucketNo(1);
        row.setPublishRetryCount(1);
        row.setLeaseToken(leaseToken);
        return row;
    }

    private SeckillStage3OrderOutboxService service() {
        SeckillStage3OrderOutboxService service = new SeckillStage3OrderOutboxService();
        ReflectionTestUtils.setField(service, "properties", new SeckillShardingProperties());
        return service;
    }
}
