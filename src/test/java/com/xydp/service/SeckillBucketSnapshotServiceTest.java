package com.xydp.service;

import com.xydp.utils.RedisIdWorker;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.util.ReflectionTestUtils;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class SeckillBucketSnapshotServiceTest {

    private SeckillBucketSnapshotService service;
    private SeckillSnapshotDataSourceManager dataSourceManager;
    private JdbcTemplate jdbcTemplate;

    @BeforeEach
    void setUp() {
        service = new SeckillBucketSnapshotService();
        dataSourceManager = mock(SeckillSnapshotDataSourceManager.class);
        jdbcTemplate = mock(JdbcTemplate.class);
        when(dataSourceManager.enabled()).thenReturn(true);
        when(dataSourceManager.getJdbcTemplate()).thenReturn(jdbcTemplate);
        ReflectionTestUtils.setField(service, "dataSourceManager", dataSourceManager);
        ReflectionTestUtils.setField(service, "redisIdWorker", mock(RedisIdWorker.class));
    }

    @Test
    void rerouteBucketUsesRouteVersionCompareAndSet() {
        when(jdbcTemplate.update(anyString(), any(), any(), any(), any(), any(), any())).thenReturn(1);

        boolean updated = service.rerouteBucket(100L, 0, 3, 7L, 8);

        assertTrue(updated);
        verify(jdbcTemplate).update(
                org.mockito.ArgumentMatchers.argThat(sql ->
                        sql.contains("route_version = route_version + 1")
                                && sql.contains("route_version = ?")),
                eq(8), eq(100L), eq(0), eq(3), eq(7L),
                eq(SeckillBucketSnapshotService.STATUS_SELECTED)
        );
    }

    @Test
    void markDeductedConvergesSnapshotToWinningRoute() {
        when(jdbcTemplate.update(anyString(), any(), any(), any(), any())).thenReturn(1);

        service.markDeducted(100L, 1, 12);

        verify(jdbcTemplate).update(
                org.mockito.ArgumentMatchers.argThat(sql ->
                        sql.contains("SET shard_no = ?, bucket_no = ?, status = ?")),
                eq(1), eq(12), eq(SeckillBucketSnapshotService.STATUS_DEDUCTED), eq(100L)
        );
    }
}
