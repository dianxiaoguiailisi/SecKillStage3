package com.xydp;

import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisFuture;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.async.RedisAsyncCommands;
import io.lettuce.core.api.sync.RedisCommands;

import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;

/**
 * 阶段三两 PolarDB 集群分片 + bucket 完整 HTTP 链路压测工具。
 */
public class Stage3ShardedHttpSeckillPressureMain {

    public static void main(String[] args) throws Exception {
        Config config = Config.parse(args);
        Class.forName("com.mysql.jdbc.Driver");

        setupDatabase(config);
        setupRedis(config);
        warmup(config);

        AtomicInteger cursor = new AtomicInteger();
        LongAdder success = new LongAdder();
        LongAdder limited = new LongAdder();
        LongAdder duplicate = new LongAdder();
        LongAdder failed = new LongAdder();
        LongAdder errors = new LongAdder();
        long[] latencies = new long[config.requests];
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(config.threads);

        long wallStart = System.nanoTime();
        for (int i = 0; i < config.threads; i++) {
            Thread worker = new Thread(() -> {
                try {
                    start.await();
                    while (true) {
                        int index = cursor.getAndIncrement();
                        if (index >= config.requests) {
                            break;
                        }
                        long begin = System.nanoTime();
                        try {
                            String body = post(config.baseUrl + "/voucher-order/seckill/" + config.voucherId,
                                    token(config.voucherId, index), ip(index));
                            if (body.contains("\"success\":true")) {
                                success.increment();
                            } else if (body.contains("当前抢购人数过多")) {
                                limited.increment();
                            } else if (body.contains("不能重复下单")) {
                                duplicate.increment();
                            } else {
                                failed.increment();
                            }
                        } catch (Exception e) {
                            errors.increment();
                        } finally {
                            latencies[index] = System.nanoTime() - begin;
                        }
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    done.countDown();
                }
            }, "stage3-sharded-http-seckill-" + i);
            worker.start();
        }
        start.countDown();
        done.await();
        long wallEnd = System.nanoTime();

        Thread.sleep(config.asyncWaitMs);

        List<ShardResult> shardResults = dbResults(config);
        long localOrderTotal = orderDatabaseCount(config);
        long snapshotTotal = snapshotDatabaseCount(config);
        Map<String, String> meta = redisMeta(config);

        printResult(config, wallEnd - wallStart, success.sum(), limited.sum(), duplicate.sum(), failed.sum(),
                errors.sum(), latencies, shardResults, localOrderTotal, snapshotTotal, meta);

        if (config.cleanup) {
            cleanup(config);
        }
    }

    private static long orderDatabaseCount(Config config) throws SQLException {
        if (empty(config.orderJdbcUrl)) {
            return 0L;
        }
        try (Connection connection = DriverManager.getConnection(config.orderJdbcUrl, config.orderUser, config.orderPassword)) {
            return count(connection, "tb_voucher_order", config.voucherId);
        }
    }

    private static long snapshotDatabaseCount(Config config) throws SQLException {
        try (Connection connection = DriverManager.getConnection(
                config.snapshotJdbcUrl, config.snapshotUser, config.snapshotPassword)) {
            return count(connection, "tb_seckill_bucket_snapshot", config.voucherId);
        }
    }

    private static void setupDatabase(Config config) throws SQLException {
        cleanup(config);
        try (Connection connection = DriverManager.getConnection(config.shardJdbcUrls.get(0), config.user, config.password);
             PreparedStatement voucher = connection.prepareStatement(
                     "INSERT INTO tb_voucher (id, shop_id, title, sub_title, rules, pay_value, actual_value, type, status) " +
                             "VALUES (?, 1, '阶段三分片压测券', '阶段三', '仅用于阶段三分片压测', 1, 100, 1, 1)");
             PreparedStatement seckill = connection.prepareStatement(
                     "INSERT INTO tb_seckill_voucher " +
                             "(voucher_id, stock, saleable_quantity, occupy_quantity, setting_quantity, version, begin_time, end_time) " +
                             "VALUES (?, ?, ?, 0, ?, 0, DATE_SUB(NOW(), INTERVAL 1 HOUR), DATE_ADD(NOW(), INTERVAL 1 HOUR))")) {
            voucher.setLong(1, config.voucherId);
            voucher.executeUpdate();
            seckill.setLong(1, config.voucherId);
            seckill.setInt(2, config.requests);
            seckill.setInt(3, config.requests);
            seckill.setInt(4, config.requests);
            seckill.executeUpdate();
        }
    }

    private static void setupRedis(Config config) {
        RedisClient client = RedisClient.create(config.redisUri);
        try (StatefulRedisConnection<String, String> connection = client.connect()) {
            RedisCommands<String, String> commands = connection.sync();
            deleteSeckillKeys(config, commands);

            RedisAsyncCommands<String, String> async = connection.async();
            List<RedisFuture<?>> futures = new ArrayList<>(10_000);
            connection.setAutoFlushCommands(false);
            for (int i = 0; i < config.requests; i++) {
                long userId = userId(config.voucherId, i);
                Map<String, String> user = new HashMap<>();
                user.put("id", Long.toString(userId));
                user.put("nickName", "stage3_user_" + i);
                user.put("icon", "");
                String key = "login:token:" + token(config.voucherId, i);
                futures.add(async.hset(key, user));
                futures.add(async.expire(key, 36000L));
                if (futures.size() >= 10_000) {
                    flushAndAwait(connection, futures);
                }
            }
            flushAndAwait(connection, futures);
            connection.setAutoFlushCommands(true);
        } finally {
            client.shutdown();
        }
    }

    private static void warmup(Config config) throws Exception {
        String body = post(config.baseUrl + "/voucher/seckill/" + config.voucherId + "/warmup", null, "10.0.0.1");
        if (!body.contains("\"success\":true")) {
            throw new IllegalStateException("warmup failed: " + body);
        }
    }

    private static String post(String url, String token, String ip) throws Exception {
        HttpURLConnection connection = (HttpURLConnection) new URL(url).openConnection();
        connection.setRequestMethod("POST");
        connection.setConnectTimeout(3000);
        connection.setReadTimeout(60000);
        connection.setDoOutput(true);
        connection.setRequestProperty("x-forwarded-for", ip);
        if (token != null) {
            connection.setRequestProperty("authorization", token);
        }
        try (OutputStream outputStream = connection.getOutputStream()) {
            outputStream.write(new byte[0]);
        }
        InputStream inputStream = connection.getResponseCode() >= 400 ? connection.getErrorStream() : connection.getInputStream();
        if (inputStream == null) {
            return "";
        }
        byte[] bytes = readAll(inputStream);
        return new String(bytes, StandardCharsets.UTF_8);
    }

    private static byte[] readAll(InputStream inputStream) throws Exception {
        byte[] buffer = new byte[4096];
        int len;
        java.io.ByteArrayOutputStream outputStream = new java.io.ByteArrayOutputStream();
        while ((len = inputStream.read(buffer)) != -1) {
            outputStream.write(buffer, 0, len);
        }
        return outputStream.toByteArray();
    }

    private static List<ShardResult> dbResults(Config config) throws SQLException {
        List<ShardResult> results = new ArrayList<>();
        for (int i = 0; i < config.shardJdbcUrls.size(); i++) {
            try (Connection connection = DriverManager.getConnection(config.shardJdbcUrls.get(i), config.user, config.password)) {
                ShardResult result = new ShardResult();
                result.shardNo = i;
                try (PreparedStatement ps = connection.prepareStatement(
                        "SELECT COUNT(*) bucket_count, COALESCE(SUM(stock), 0) stock, COALESCE(SUM(version), 0) version_sum " +
                                "FROM tb_seckill_voucher_bucket WHERE voucher_id = ?")) {
                    ps.setLong(1, config.voucherId);
                    try (ResultSet rs = ps.executeQuery()) {
                        if (rs.next()) {
                            result.bucketCount = rs.getInt("bucket_count");
                            result.bucketStock = rs.getLong("stock");
                            result.bucketVersionSum = rs.getLong("version_sum");
                        }
                    }
                }
                result.orderCount = count(connection, "tb_voucher_order", config.voucherId);
                result.flowCount = count(connection, "tb_seckill_stock_flow", config.voucherId);
                result.flowEventCount = count(connection, "tb_seckill_order_outbox", config.voucherId);
                result.flowEventSuccessCount = countWhere(connection, "tb_seckill_order_outbox", config.voucherId, "event_status = 4");
                result.flowEventPendingCount = countWhere(connection, "tb_seckill_order_outbox", config.voucherId, "event_status <> 4");
                result.flowEventFailedCount = countWhere(connection, "tb_seckill_order_outbox", config.voucherId,
                        "event_status IN (5, 6)");
                if (i == 0) {
                    try (PreparedStatement ps = connection.prepareStatement(
                            "SELECT stock, version FROM tb_seckill_voucher WHERE voucher_id = ?")) {
                        ps.setLong(1, config.voucherId);
                        try (ResultSet rs = ps.executeQuery()) {
                            if (rs.next()) {
                                result.centerStock = rs.getLong("stock");
                                result.centerVersion = rs.getLong("version");
                            }
                        }
                    }
                }
                results.add(result);
            }
        }
        return results;
    }

    private static long count(Connection connection, String table, long voucherId) throws SQLException {
        try (PreparedStatement ps = connection.prepareStatement(
                "SELECT COUNT(*) FROM " + table + " WHERE voucher_id = ?")) {
            ps.setLong(1, voucherId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getLong(1) : 0L;
            }
        }
    }

    private static long countWhere(Connection connection, String table, long voucherId, String where) throws SQLException {
        try (PreparedStatement ps = connection.prepareStatement(
                "SELECT COUNT(*) FROM " + table + " WHERE voucher_id = ? AND " + where)) {
            ps.setLong(1, voucherId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getLong(1) : 0L;
            }
        }
    }

    private static Map<String, String> redisMeta(Config config) {
        RedisClient client = RedisClient.create(config.redisUri);
        try (StatefulRedisConnection<String, String> connection = client.connect()) {
            RedisCommands<String, String> commands = connection.sync();
            Map<String, String> result = new HashMap<>(commands.hgetall(prefix(config.voucherId) + ":meta"));
            result.put("survivorBucketCount",
                    Long.toString(commands.scard(prefix(config.voucherId) + ":survivor_buckets")));
            return result;
        } finally {
            client.shutdown();
        }
    }

    private static void cleanup(Config config) throws SQLException {
        for (String jdbcUrl : config.shardJdbcUrls) {
            try (Connection connection = DriverManager.getConnection(jdbcUrl, config.user, config.password)) {
                execute(connection, "DELETE FROM tb_seckill_order_outbox WHERE voucher_id = ?", config.voucherId);
                execute(connection, "DELETE FROM tb_seckill_stock_flow WHERE voucher_id = ?", config.voucherId);
                execute(connection, "DELETE FROM tb_voucher_order WHERE voucher_id = ?", config.voucherId);
                execute(connection, "DELETE FROM tb_seckill_voucher_bucket WHERE voucher_id = ?", config.voucherId);
                execute(connection, "DELETE FROM tb_seckill_stock_adjustment_apply WHERE voucher_id = ?", config.voucherId);
                execute(connection, "DELETE FROM tb_seckill_stock_adjustment_detail WHERE voucher_id = ?", config.voucherId);
                execute(connection, "DELETE FROM tb_seckill_stock_adjustment WHERE voucher_id = ?", config.voucherId);
            }
        }
        try (Connection connection = DriverManager.getConnection(
                config.snapshotJdbcUrl, config.snapshotUser, config.snapshotPassword)) {
            execute(connection, "DELETE FROM tb_seckill_bucket_snapshot WHERE voucher_id = ?", config.voucherId);
        }
        try (Connection connection = DriverManager.getConnection(config.shardJdbcUrls.get(0), config.user, config.password)) {
            execute(connection, "DELETE FROM tb_seckill_voucher WHERE voucher_id = ?", config.voucherId);
            execute(connection, "DELETE FROM tb_voucher WHERE id = ?", config.voucherId);
        }
        cleanupOrderDatabase(config);

        RedisClient client = RedisClient.create(config.redisUri);
        try (StatefulRedisConnection<String, String> connection = client.connect()) {
            RedisCommands<String, String> commands = connection.sync();
            deleteSeckillKeys(config, commands);
            RedisAsyncCommands<String, String> async = connection.async();
            List<RedisFuture<?>> futures = new ArrayList<>(10_000);
            connection.setAutoFlushCommands(false);
            for (int i = 0; i < config.requests; i++) {
                futures.add(async.del("login:token:" + token(config.voucherId, i)));
                if (futures.size() >= 10_000) {
                    flushAndAwait(connection, futures);
                }
            }
            flushAndAwait(connection, futures);
            connection.setAutoFlushCommands(true);
        } finally {
            client.shutdown();
        }
    }

    private static void cleanupOrderDatabase(Config config) throws SQLException {
        if (empty(config.orderJdbcUrl)) {
            return;
        }
        try (Connection connection = DriverManager.getConnection(config.orderJdbcUrl, config.orderUser, config.orderPassword)) {
            execute(connection, "DELETE FROM tb_voucher_order WHERE voucher_id = ?", config.voucherId);
        }
    }

    private static void execute(Connection connection, String sql, long value) throws SQLException {
        try (PreparedStatement ps = connection.prepareStatement(sql)) {
            ps.setLong(1, value);
            ps.executeUpdate();
        }
    }

    private static void deleteSeckillKeys(Config config, RedisCommands<String, String> commands) {
        List<String> keys = new ArrayList<>();
        keys.add(prefix(config.voucherId) + ":meta");
        keys.add(prefix(config.voucherId) + ":global_limit");
        keys.add(prefix(config.voucherId) + ":alive_shards");
        keys.add(prefix(config.voucherId) + ":survivor_buckets");
        keys.add("seckill:" + config.voucherId);
        keys.add("seckill:hotspot:" + config.voucherId);
        for (int shard = 0; shard < config.shardJdbcUrls.size(); shard++) {
            keys.add(prefix(config.voucherId) + ":shard:" + shard + ":alive_buckets");
            for (int bucket = 0; bucket < config.bucketCountPerShard; bucket++) {
                keys.add(prefix(config.voucherId) + ":shard:" + shard + ":bucket:" + bucket);
            }
        }
        commands.del(keys.toArray(new String[0]));
    }

    private static void flushAndAwait(StatefulRedisConnection<String, String> connection,
                                      List<RedisFuture<?>> futures) {
        if (futures.isEmpty()) {
            return;
        }
        connection.flushCommands();
        for (RedisFuture<?> future : futures) {
            try {
                future.get(30, TimeUnit.SECONDS);
            } catch (Exception e) {
                throw new IllegalStateException("Redis pipeline command failed", e);
            }
        }
        futures.clear();
    }

    private static void printResult(Config config, long wallNanos, long success, long limited, long duplicate,
                                    long failed, long errors, long[] latencies, List<ShardResult> shardResults,
                                    long localOrderTotal, long snapshotTotal, Map<String, String> redisMeta) {
        long[] sorted = Arrays.copyOf(latencies, latencies.length);
        Arrays.sort(sorted);
        double seconds = wallNanos / 1_000_000_000.0D;
        System.out.println("requests=" + config.requests);
        System.out.println("threads=" + config.threads);
        System.out.println("shards=" + config.shardJdbcUrls.size());
        System.out.println("bucket_count_per_shard=" + config.bucketCountPerShard);
        System.out.println("success=" + success);
        System.out.println("limited=" + limited);
        System.out.println("duplicate=" + duplicate);
        System.out.println("failed=" + failed);
        System.out.println("errors=" + errors);
        System.out.println("seconds=" + seconds);
        System.out.println("qps=" + (success / seconds));
        System.out.println("total_qps=" + (config.requests / seconds));
        System.out.println("latency_ms_avg=" + averageMillis(latencies));
        System.out.println("latency_ms_p50=" + percentileMillis(sorted, 0.50D));
        System.out.println("latency_ms_p95=" + percentileMillis(sorted, 0.95D));
        System.out.println("latency_ms_p99=" + percentileMillis(sorted, 0.99D));

        long orderTotal = 0;
        long flowEventTotal = 0;
        long flowEventSuccessTotal = 0;
        long flowEventPendingTotal = 0;
        long flowEventFailedTotal = 0;
        long flowTotal = 0;
        long bucketStockTotal = 0;
        long bucketVersionTotal = 0;
        for (ShardResult result : shardResults) {
            System.out.println("shard_" + result.shardNo + "_bucket_count=" + result.bucketCount);
            System.out.println("shard_" + result.shardNo + "_bucket_stock=" + result.bucketStock);
            System.out.println("shard_" + result.shardNo + "_bucket_version_sum=" + result.bucketVersionSum);
            System.out.println("shard_" + result.shardNo + "_order_count=" + result.orderCount);
            System.out.println("shard_" + result.shardNo + "_flow_count=" + result.flowCount);
            System.out.println("shard_" + result.shardNo + "_flow_event_count=" + result.flowEventCount);
            System.out.println("shard_" + result.shardNo + "_flow_event_success_count=" + result.flowEventSuccessCount);
            System.out.println("shard_" + result.shardNo + "_flow_event_pending_count=" + result.flowEventPendingCount);
            System.out.println("shard_" + result.shardNo + "_flow_event_failed_count=" + result.flowEventFailedCount);
            if (result.shardNo == 0) {
                System.out.println("center_stock=" + result.centerStock);
                System.out.println("center_version=" + result.centerVersion);
            }
            orderTotal += result.orderCount;
            flowTotal += result.flowCount;
            flowEventTotal += result.flowEventCount;
            flowEventSuccessTotal += result.flowEventSuccessCount;
            flowEventPendingTotal += result.flowEventPendingCount;
            flowEventFailedTotal += result.flowEventFailedCount;
            bucketStockTotal += result.bucketStock;
            bucketVersionTotal += result.bucketVersionSum;
        }
        if (!empty(config.orderJdbcUrl)) {
            System.out.println("local_order_total=" + localOrderTotal);
            orderTotal += localOrderTotal;
        }
        System.out.println("order_total=" + orderTotal);
        System.out.println("flow_total=" + flowTotal);
        System.out.println("flow_event_total=" + flowEventTotal);
        System.out.println("flow_event_success_total=" + flowEventSuccessTotal);
        System.out.println("flow_event_pending_total=" + flowEventPendingTotal);
        System.out.println("flow_event_failed_total=" + flowEventFailedTotal);
        System.out.println("snapshot_total=" + snapshotTotal);
        System.out.println("bucket_stock_total=" + bucketStockTotal);
        System.out.println("bucket_version_total=" + bucketVersionTotal);
        System.out.println("redis_meta_stock=" + redisMeta.get("stock"));
        System.out.println("redis_meta_version=" + redisMeta.get("version"));
        System.out.println("redis_survivor_bucket_count=" + redisMeta.get("survivorBucketCount"));
    }

    private static double averageMillis(long[] latencies) {
        long total = 0;
        for (long latency : latencies) {
            total += latency;
        }
        return total / 1_000_000.0D / latencies.length;
    }

    private static double percentileMillis(long[] sorted, double percentile) {
        int index = (int) Math.ceil(sorted.length * percentile) - 1;
        if (index < 0) {
            index = 0;
        }
        if (index >= sorted.length) {
            index = sorted.length - 1;
        }
        return sorted[index] / 1_000_000.0D;
    }

    private static String token(long voucherId, int index) {
        return "stage3-token-" + voucherId + "-" + index;
    }

    private static long userId(long voucherId, int index) {
        return voucherId * 1_000_000L + index + 1;
    }

    private static String ip(int index) {
        return "10." + ((index / 65536) % 256) + "." + ((index / 256) % 256) + "." + (index % 256);
    }

    private static String prefix(long voucherId) {
        return "{seckill:" + voucherId + "}";
    }

    private static boolean empty(String value) {
        return value == null || value.trim().isEmpty();
    }

    private static class ShardResult {
        private int shardNo;
        private int bucketCount;
        private long bucketStock;
        private long bucketVersionSum;
        private long orderCount;
        private long flowCount;
        private long flowEventCount;
        private long flowEventSuccessCount;
        private long flowEventPendingCount;
        private long flowEventFailedCount;
        private long centerStock;
        private long centerVersion;
    }

    private static class Config {
        private List<String> shardJdbcUrls;
        private String user;
        private String password;
        private String baseUrl = "http://127.0.0.1:8081";
        private String redisUri = "redis://127.0.0.1:6379";
        private String orderJdbcUrl;
        private String orderUser = "root";
        private String orderPassword = "";
        private String snapshotJdbcUrl = "jdbc:mysql://127.0.0.1:3306/hmdp_snapshot?useSSL=false&serverTimezone=Asia/Shanghai&allowPublicKeyRetrieval=true&useUnicode=true&characterEncoding=utf8";
        private String snapshotUser = "root";
        private String snapshotPassword = "123456";
        private int requests = 1000;
        private int threads = 128;
        private long voucherId = 980001L;
        private int bucketCountPerShard = 64;
        private long asyncWaitMs = 2000L;
        private boolean cleanup = true;

        private static Config parse(String[] args) {
            Config config = new Config();
            for (String arg : args) {
                if (arg.startsWith("--shardJdbcUrls=")) {
                    config.shardJdbcUrls = Arrays.asList(arg.substring("--shardJdbcUrls=".length()).split(","));
                } else if (arg.startsWith("--user=")) {
                    config.user = arg.substring("--user=".length());
                } else if (arg.startsWith("--password=")) {
                    config.password = arg.substring("--password=".length());
                } else if (arg.startsWith("--baseUrl=")) {
                    config.baseUrl = arg.substring("--baseUrl=".length());
                } else if (arg.startsWith("--redisUri=")) {
                    config.redisUri = arg.substring("--redisUri=".length());
                } else if (arg.startsWith("--orderJdbcUrl=")) {
                    config.orderJdbcUrl = arg.substring("--orderJdbcUrl=".length());
                } else if (arg.startsWith("--orderUser=")) {
                    config.orderUser = arg.substring("--orderUser=".length());
                } else if (arg.startsWith("--orderPassword=")) {
                    config.orderPassword = arg.substring("--orderPassword=".length());
                } else if (arg.startsWith("--snapshotJdbcUrl=")) {
                    config.snapshotJdbcUrl = arg.substring("--snapshotJdbcUrl=".length());
                } else if (arg.startsWith("--snapshotUser=")) {
                    config.snapshotUser = arg.substring("--snapshotUser=".length());
                } else if (arg.startsWith("--snapshotPassword=")) {
                    config.snapshotPassword = arg.substring("--snapshotPassword=".length());
                } else if (arg.startsWith("--requests=")) {
                    config.requests = Integer.parseInt(arg.substring("--requests=".length()));
                } else if (arg.startsWith("--threads=")) {
                    config.threads = Integer.parseInt(arg.substring("--threads=".length()));
                } else if (arg.startsWith("--voucherId=")) {
                    config.voucherId = Long.parseLong(arg.substring("--voucherId=".length()));
                } else if (arg.startsWith("--bucketCountPerShard=")) {
                    config.bucketCountPerShard = Integer.parseInt(arg.substring("--bucketCountPerShard=".length()));
                } else if (arg.startsWith("--asyncWaitMs=")) {
                    config.asyncWaitMs = Long.parseLong(arg.substring("--asyncWaitMs=".length()));
                } else if (arg.startsWith("--cleanup=")) {
                    config.cleanup = Boolean.parseBoolean(arg.substring("--cleanup=".length()));
                }
            }
            if (config.shardJdbcUrls == null || config.shardJdbcUrls.isEmpty()
                    || config.user == null || config.password == null) {
                throw new IllegalArgumentException("--shardJdbcUrls, --user and --password are required");
            }
            return config;
        }
    }
}
