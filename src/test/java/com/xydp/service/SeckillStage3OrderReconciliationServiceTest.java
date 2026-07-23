package com.xydp.service;

import com.xydp.config.SeckillShardingProperties;
import com.xydp.dto.SeckillStage3OrderMessage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.util.ReflectionTestUtils;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class SeckillStage3OrderReconciliationServiceTest {

    private SeckillStage3OrderMqConsumerService consumerService;
    private SeckillBucketSnapshotService snapshotService;
    private ReliableRabbitPublisher publisher;
    private JdbcTemplate jdbcTemplate;
    private SeckillStage3OrderReconciliationService service;

    @BeforeEach
    void setUp() {
        consumerService = mock(SeckillStage3OrderMqConsumerService.class);
        snapshotService = mock(SeckillBucketSnapshotService.class);
        publisher = mock(ReliableRabbitPublisher.class);
        jdbcTemplate = mock(JdbcTemplate.class);

        SeckillShardingProperties properties = new SeckillShardingProperties();
        properties.setOrderOutboxRabbitConfirmTimeoutMillis(1000);
        service = new SeckillStage3OrderReconciliationService();
        ReflectionTestUtils.setField(service, "properties", properties);
        ReflectionTestUtils.setField(service, "consumerService", consumerService);
        ReflectionTestUtils.setField(service, "snapshotService", snapshotService);
        ReflectionTestUtils.setField(service, "reliableRabbitPublisher", publisher);
    }

    @Test
    void convergesFlowToSuccessWhenOrderAlreadyExists() {
        when(consumerService.orderExists(any(SeckillStage3OrderMessage.class))).thenReturn(true);

        service.reconcileClaimed(jdbcTemplate, row());

        verify(jdbcTemplate).update(anyString(), any(), any(), any(), any());
        verify(publisher, never()).publish(anyString(), anyString(), any(), anyString(), anyLong());
    }

    @Test
    void reliablyRepublishesWhenOrderMissingAndSnapshotIsValid() {
        when(consumerService.orderExists(any(SeckillStage3OrderMessage.class))).thenReturn(false);
        when(snapshotService.exists(2L, 3L, 4L)).thenReturn(true);
        doNothing().when(publisher).publish(anyString(), anyString(), any(), anyString(), anyLong());

        service.reconcileClaimed(jdbcTemplate, row());

        verify(publisher).publish(anyString(), anyString(), any(), anyString(), anyLong());
        verify(jdbcTemplate).update(anyString(), any(), any(), any(), any(), any());
    }

    private SeckillStage3OrderReconciliationService.ReconcileRow row() {
        SeckillStage3OrderReconciliationService.ReconcileRow row =
                new SeckillStage3OrderReconciliationService.ReconcileRow();
        row.setFlowId(1L);
        row.setOrderId(2L);
        row.setUserId(3L);
        row.setVoucherId(4L);
        row.setShardNo(0);
        row.setBucketNo(1);
        row.setExpectedStatus(SeckillStage3OrderOutboxService.OUTBOX_STATUS_DEAD);
        row.setReconcileCount(1);
        row.setLeaseToken("lease-r");
        return row;
    }
}
