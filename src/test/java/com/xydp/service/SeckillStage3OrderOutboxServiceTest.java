package com.xydp.service;

import com.xydp.config.SeckillShardingProperties;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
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
    void claimBatchUsesOneUpdateAndTheSameLeaseTokenForReadBack() {
        JdbcTemplate jdbcTemplate = mock(JdbcTemplate.class);
        when(jdbcTemplate.update(anyString(), any(), any(), any(), any(), any(), any())).thenReturn(3);
        when(jdbcTemplate.query(anyString(), any(Object[].class), any(RowMapper.class)))
                .thenReturn(Collections.nCopies(3, new SeckillStage3OrderOutboxService.OutboxRow()));

        SeckillStage3OrderOutboxService service = service();
        service.claimBatch(
                jdbcTemplate,
                SeckillStage3OrderOutboxService.ClaimType.PENDING,
                64,
                10,
                100
        );

        ArgumentCaptor<String> updateSql = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<String> updateLeaseToken = ArgumentCaptor.forClass(String.class);
        verify(jdbcTemplate, times(1)).update(
                updateSql.capture(), any(), updateLeaseToken.capture(), any(), any(), any(), any());
        assertTrue(updateSql.getValue().contains("UPDATE tb_seckill_order_outbox"));
        assertTrue(updateSql.getValue().contains("ORDER BY next_action_time, flow_id LIMIT ?"));
        assertTrue(updateSql.getValue().contains("event_lease_token = ?"));

        ArgumentCaptor<String> querySql = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Object[]> queryArgs = ArgumentCaptor.forClass(Object[].class);
        verify(jdbcTemplate, times(1)).query(
                querySql.capture(), queryArgs.capture(), any(RowMapper.class));
        assertTrue(querySql.getValue().contains("FROM tb_seckill_order_outbox"));
        assertTrue(querySql.getValue().contains("event_lease_token = ?"));
        assertTrue(updateLeaseToken.getValue().equals(queryArgs.getValue()[1]));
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
