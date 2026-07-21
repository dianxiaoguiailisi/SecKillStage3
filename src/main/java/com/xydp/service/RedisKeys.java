package com.xydp.service;

/**
 * 阶段三 Redis key 统一生成。
 *
 * 使用 hash tag 保证 Redis Cluster 下同一张券相关 key 落在同一个 slot。
 */
final class RedisKeys {

    private RedisKeys() {
    }

    static String prefix(Long voucherId) {
        return "{seckill:" + voucherId + "}";
    }

    static String meta(Long voucherId) {
        return prefix(voucherId) + ":meta";
    }

    static String globalLimit(Long voucherId) {
        return prefix(voucherId) + ":global_limit";
    }

    static String aliveShards(Long voucherId) {
        return prefix(voucherId) + ":alive_shards";
    }

    /**
     * 整张券的全局存活桶列表。成员格式为 shardNo:bucketNo。
     */
    static String survivorBuckets(Long voucherId) {
        return prefix(voucherId) + ":survivor_buckets";
    }

    static String survivorBucketMember(int shardNo, int bucketNo) {
        return shardNo + ":" + bucketNo;
    }

    static String aliveBuckets(Long voucherId, int shardNo) {
        return prefix(voucherId) + ":shard:" + shardNo + ":alive_buckets";
    }

    static String bucket(Long voucherId, int shardNo, int bucketNo) {
        return prefix(voucherId) + ":shard:" + shardNo + ":bucket:" + bucketNo;
    }

    static String transferLock(Long voucherId, int shardNo, int bucketNo) {
        return prefix(voucherId) + ":transfer:shard:" + shardNo + ":bucket:" + bucketNo;
    }

    static String transferDebounce(Long voucherId, int shardNo, int bucketNo) {
        return prefix(voucherId) + ":transfer_debounce:shard:" + shardNo + ":bucket:" + bucketNo;
    }
}
