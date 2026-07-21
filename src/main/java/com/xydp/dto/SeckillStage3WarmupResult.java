package com.xydp.dto;

import lombok.Data;

import java.util.ArrayList;
import java.util.List;

/**
 * 阶段三分片分桶预热结果。
 */
@Data
public class SeckillStage3WarmupResult {

    private Long voucherId;

    private Integer totalStock;

    private Long version;

    private Integer shardCount;

    private Integer bucketCountPerShard;

    private Boolean initialized;

    private Boolean redisWarmed;

    private Boolean databaseWarmed;

    private List<ShardBucketSummary> shards = new ArrayList<>();

    @Data
    public static class ShardBucketSummary {
        private Integer shardNo;
        private String shardName;
        private Integer bucketCount;
        private Integer stock;
    }
}
