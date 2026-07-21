package com.xydp;

import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisFuture;
import io.lettuce.core.api.async.RedisAsyncCommands;
import io.lettuce.core.api.StatefulRedisConnection;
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
 * 阶段二 HTTP 完整链路压测工具。
 *
 * 覆盖：
 * RefreshTokenInterceptor -> PreventAop -> SeckillHotspotLimiter ->
 * DB transaction -> async Redis cache refresh.
 */
public class Stage2HttpSeckillPressureMain {

    public static void main(String[] args) throws Exception {
        Config config = Config.parse(args);
        Class.forName("com.mysql.jdbc.Driver");

        long userBase = config.voucherId * 1_000_000L;
        try (Connection connection = DriverManager.getConnection(config.jdbcUrl, config.user, config.password)) {
            setupDatabase(connection, config, userBase);
        }
        setupRedis(config, userBase);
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
                            String token = token(config.voucherId, index);
                            String ip = ip(index);
                            String body = post(config.baseUrl + "/voucher-order/seckill/" + config.voucherId, token, ip);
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
            }, "stage2-http-seckill-" + i);
            worker.start();
        }
        start.countDown();
        done.await();
        long wallEnd = System.nanoTime();

        Thread.sleep(config.asyncWaitMs);

        DbResult dbResult;
        try (Connection connection = DriverManager.getConnection(config.jdbcUrl, config.user, config.password)) {
            dbResult = dbResult(connection, config.voucherId);
        }
        Map<String, String> redisHash = redisHash(config);

        printResult(config, wallEnd - wallStart, success.sum(), limited.sum(), duplicate.sum(), failed.sum(),
                errors.sum(), latencies, dbResult, redisHash);

        if (config.cleanup) {
            cleanup(config, userBase);
        }
    }

    private static void setupDatabase(Connection connection, Config config, long userBase) throws SQLException {
        cleanupDatabase(connection, config.voucherId, userBase, config.requests);
        try (PreparedStatement voucher = connection.prepareStatement(
                "INSERT INTO tb_voucher (id, shop_id, title, sub_title, rules, pay_value, actual_value, type, status) " +
                        "VALUES (?, 1, '阶段二HTTP压测券', '阶段二', '仅用于阶段二HTTP完整链路压测', 1, 100, 1, 1)");
             PreparedStatement seckill = connection.prepareStatement(
                     "INSERT INTO tb_seckill_voucher (voucher_id, stock, version, begin_time, end_time) " +
                             "VALUES (?, ?, 0, DATE_SUB(NOW(), INTERVAL 1 HOUR), DATE_ADD(NOW(), INTERVAL 1 HOUR))")) {
            voucher.setLong(1, config.voucherId);
            voucher.executeUpdate();
            seckill.setLong(1, config.voucherId);
            seckill.setInt(2, config.requests);
            seckill.executeUpdate();
        }

        if (!config.createUsers) {
            return;
        }
        connection.setAutoCommit(false);
        try (PreparedStatement user = connection.prepareStatement(
                "INSERT INTO tb_user (id, phone, password, nick_name, icon) VALUES (?, ?, '', ?, '')")) {
            for (int i = 0; i < config.requests; i++) {
                long userId = userBase + i + 1;
                user.setLong(1, userId);
                user.setString(2, phone(i));
                user.setString(3, "stage2_user_" + i);
                user.addBatch();
                if ((i + 1) % 1000 == 0) {
                    user.executeBatch();
                    connection.commit();
                }
            }
            user.executeBatch();
            connection.commit();
        } finally {
            connection.setAutoCommit(true);
        }
    }

    private static void setupRedis(Config config, long userBase) {
        RedisClient client = RedisClient.create(config.redisUri);
        try (StatefulRedisConnection<String, String> connection = client.connect()) {
            RedisCommands<String, String> commands = connection.sync();
            commands.del("seckill:" + config.voucherId, "seckill:hotspot:" + config.voucherId);
            RedisAsyncCommands<String, String> async = connection.async();
            List<RedisFuture<?>> futures = new ArrayList<>(10_000);
            connection.setAutoFlushCommands(false);
            for (int i = 0; i < config.requests; i++) {
                long userId = userBase + i + 1;
                Map<String, String> user = new HashMap<>();
                user.put("id", Long.toString(userId));
                user.put("nickName", "stage2_user_" + i);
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
        connection.setReadTimeout(10000);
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

    private static DbResult dbResult(Connection connection, long voucherId) throws SQLException {
        DbResult result = new DbResult();
        try (PreparedStatement stock = connection.prepareStatement(
                "SELECT stock, version FROM tb_seckill_voucher WHERE voucher_id = ?")) {
            stock.setLong(1, voucherId);
            try (ResultSet rs = stock.executeQuery()) {
                if (rs.next()) {
                    result.stock = rs.getInt("stock");
                    result.version = rs.getLong("version");
                }
            }
        }
        try (PreparedStatement order = connection.prepareStatement(
                "SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id = ?")) {
            order.setLong(1, voucherId);
            try (ResultSet rs = order.executeQuery()) {
                if (rs.next()) {
                    result.orderCount = rs.getLong(1);
                }
            }
        }
        try (PreparedStatement flow = connection.prepareStatement(
                "SELECT COUNT(*) FROM tb_seckill_stock_flow WHERE voucher_id = ?")) {
            flow.setLong(1, voucherId);
            try (ResultSet rs = flow.executeQuery()) {
                if (rs.next()) {
                    result.flowCount = rs.getLong(1);
                }
            }
        }
        return result;
    }

    private static Map<String, String> redisHash(Config config) {
        RedisClient client = RedisClient.create(config.redisUri);
        try (StatefulRedisConnection<String, String> connection = client.connect()) {
            return connection.sync().hgetall("seckill:" + config.voucherId);
        } finally {
            client.shutdown();
        }
    }

    private static void cleanup(Config config, long userBase) throws SQLException {
        RedisClient client = RedisClient.create(config.redisUri);
        try (StatefulRedisConnection<String, String> connection = client.connect()) {
            RedisCommands<String, String> commands = connection.sync();
            commands.del("seckill:" + config.voucherId, "seckill:hotspot:" + config.voucherId);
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
        try (Connection connection = DriverManager.getConnection(config.jdbcUrl, config.user, config.password)) {
            cleanupDatabase(connection, config.voucherId, userBase, config.requests);
        }
    }

    private static void cleanupDatabase(Connection connection, long voucherId, long userBase, int requests) throws SQLException {
        try (PreparedStatement flow = connection.prepareStatement("DELETE FROM tb_seckill_stock_flow WHERE voucher_id = ?");
             PreparedStatement order = connection.prepareStatement("DELETE FROM tb_voucher_order WHERE voucher_id = ?");
             PreparedStatement seckill = connection.prepareStatement("DELETE FROM tb_seckill_voucher WHERE voucher_id = ?");
             PreparedStatement voucher = connection.prepareStatement("DELETE FROM tb_voucher WHERE id = ?");
             PreparedStatement users = connection.prepareStatement("DELETE FROM tb_user WHERE id >= ? AND id < ?")) {
            flow.setLong(1, voucherId);
            flow.executeUpdate();
            order.setLong(1, voucherId);
            order.executeUpdate();
            seckill.setLong(1, voucherId);
            seckill.executeUpdate();
            voucher.setLong(1, voucherId);
            voucher.executeUpdate();
            users.setLong(1, userBase + 1);
            users.setLong(2, userBase + requests + 1);
            users.executeUpdate();
        }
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
                                    long failed, long errors, long[] latencies, DbResult dbResult,
                                    Map<String, String> redisHash) {
        long[] sorted = Arrays.copyOf(latencies, latencies.length);
        Arrays.sort(sorted);
        double seconds = wallNanos / 1_000_000_000.0D;
        System.out.println("requests=" + config.requests);
        System.out.println("threads=" + config.threads);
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
        System.out.println("stock=" + dbResult.stock);
        System.out.println("version=" + dbResult.version);
        System.out.println("order_count=" + dbResult.orderCount);
        System.out.println("flow_count=" + dbResult.flowCount);
        System.out.println("redis_stock=" + redisHash.get("stock"));
        System.out.println("redis_version=" + redisHash.get("version"));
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
        return "stage2-token-" + voucherId + "-" + index;
    }

    private static String phone(int index) {
        return "139" + String.format("%08d", index);
    }

    private static String ip(int index) {
        return "10." + ((index / 65536) % 256) + "." + ((index / 256) % 256) + "." + (index % 256);
    }

    private static class DbResult {
        private int stock;
        private long version;
        private long orderCount;
        private long flowCount;
    }

    private static class Config {
        private String jdbcUrl;
        private String user;
        private String password;
        private String baseUrl = "http://127.0.0.1:8081";
        private String redisUri = "redis://127.0.0.1:6379";
        private int requests = 1000;
        private int threads = 128;
        private long voucherId = 960001L;
        private long asyncWaitMs = 2000L;
        private boolean cleanup = true;
        private boolean createUsers = false;

        private static Config parse(String[] args) {
            Config config = new Config();
            for (String arg : args) {
                if (arg.startsWith("--jdbcUrl=")) {
                    config.jdbcUrl = arg.substring("--jdbcUrl=".length());
                } else if (arg.startsWith("--user=")) {
                    config.user = arg.substring("--user=".length());
                } else if (arg.startsWith("--password=")) {
                    config.password = arg.substring("--password=".length());
                } else if (arg.startsWith("--baseUrl=")) {
                    config.baseUrl = arg.substring("--baseUrl=".length());
                } else if (arg.startsWith("--redisUri=")) {
                    config.redisUri = arg.substring("--redisUri=".length());
                } else if (arg.startsWith("--requests=")) {
                    config.requests = Integer.parseInt(arg.substring("--requests=".length()));
                } else if (arg.startsWith("--threads=")) {
                    config.threads = Integer.parseInt(arg.substring("--threads=".length()));
                } else if (arg.startsWith("--voucherId=")) {
                    config.voucherId = Long.parseLong(arg.substring("--voucherId=".length()));
                } else if (arg.startsWith("--asyncWaitMs=")) {
                    config.asyncWaitMs = Long.parseLong(arg.substring("--asyncWaitMs=".length()));
                } else if (arg.startsWith("--cleanup=")) {
                    config.cleanup = Boolean.parseBoolean(arg.substring("--cleanup=".length()));
                } else if (arg.startsWith("--createUsers=")) {
                    config.createUsers = Boolean.parseBoolean(arg.substring("--createUsers=".length()));
                }
            }
            if (config.jdbcUrl == null || config.user == null || config.password == null) {
                throw new IllegalArgumentException("--jdbcUrl, --user and --password are required");
            }
            return config;
        }
    }
}
