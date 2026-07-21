package com.xydp;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;

/**
 * 阶段一 PolarDB 热点行扣减压测工具。
 *
 * 直接压核心数据库链路：
 * insert order -> insert stock flow -> Inventory Hint + RETURNING。
 */
public class Stage1HotspotPressureMain {

    private static final String DEDUCT_SQL =
            "CALL DBMS_TRANS.RETURNING(" +
                    "'stock, version', " +
                    "CONCAT(" +
                    "'UPDATE /*+ COMMIT_ON_SUCCESS ROLLBACK_ON_FAIL TARGET_AFFECT_ROW(1) */ ', " +
                    "'tb_seckill_voucher ', " +
                    "'SET stock = stock - 1, ', " +
                    "'version = version + 1, ', " +
                    "'update_time = CURRENT_TIMESTAMP ', " +
                    "'WHERE voucher_id = ', ?, ' ', " +
                    "'AND stock > 0 ', " +
                    "'AND begin_time <= CURRENT_TIMESTAMP ', " +
                    "'AND end_time >= CURRENT_TIMESTAMP'" +
                    "))";

    public static void main(String[] args) throws Exception {
        Config config = Config.parse(args);
        Class.forName("com.mysql.jdbc.Driver");

        long voucherId = config.voucherId;
        long orderBase = voucherId * 1_000_000L;
        long flowBase = voucherId * 1_000_000L + 500_000L;
        long userBase = voucherId * 1_000_000L;

        try (Connection connection = DriverManager.getConnection(config.url, config.user, config.password)) {
            setup(connection, voucherId, config.requests);
        }

        Map<String, Long> groupBefore;
        try (Connection connection = DriverManager.getConnection(config.url, config.user, config.password)) {
            groupBefore = groupUpdateStatus(connection);
        }

        AtomicInteger cursor = new AtomicInteger();
        LongAdder success = new LongAdder();
        LongAdder failed = new LongAdder();
        LongAdder errors = new LongAdder();
        LongAdder limited = new LongAdder();
        long[] latencies = new long[config.requests];
        Semaphore semaphore = config.permits > 0 ? new Semaphore(config.permits) : null;
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(config.threads);

        long wallStart = System.nanoTime();
        for (int i = 0; i < config.threads; i++) {
            Thread worker = new Thread(() -> {
                try (Connection connection = DriverManager.getConnection(config.url, config.user, config.password);
                     PreparedStatement insertOrder = connection.prepareStatement(
                             "INSERT INTO tb_voucher_order (id, user_id, voucher_id) VALUES (?, ?, ?)");
                     PreparedStatement insertFlow = connection.prepareStatement(
                             "INSERT INTO tb_seckill_stock_flow " +
                                     "(id, order_id, voucher_id, user_id, change_quantity, flow_type) " +
                                     "VALUES (?, ?, ?, ?, -1, 1)");
                     PreparedStatement deduct = connection.prepareStatement(DEDUCT_SQL)) {
                    start.await();
                    while (true) {
                        int index = cursor.getAndIncrement();
                        if (index >= config.requests) {
                            break;
                        }
                        long begin = System.nanoTime();
                        long orderId = orderBase + index + 1;
                        long flowId = flowBase + index + 1;
                        long userId = userBase + index + 1;
                        boolean acquired = false;
                        try {
                            if (semaphore != null) {
                                acquired = semaphore.tryAcquire(config.acquireTimeoutMs, java.util.concurrent.TimeUnit.MILLISECONDS);
                                if (!acquired) {
                                    limited.increment();
                                    continue;
                                }
                            }
                            connection.setAutoCommit(false);

                            insertOrder.setLong(1, orderId);
                            insertOrder.setLong(2, userId);
                            insertOrder.setLong(3, voucherId);
                            insertOrder.executeUpdate();

                            insertFlow.setLong(1, flowId);
                            insertFlow.setLong(2, orderId);
                            insertFlow.setLong(3, voucherId);
                            insertFlow.setLong(4, userId);
                            insertFlow.executeUpdate();

                            deduct.setLong(1, voucherId);
                            boolean hasResult = deduct.execute();
                            if (hasResult) {
                                try (ResultSet rs = deduct.getResultSet()) {
                                    if (rs.next()) {
                                        success.increment();
                                    } else {
                                        failed.increment();
                                    }
                                }
                            } else {
                                success.increment();
                            }
                        } catch (SQLException e) {
                            failed.increment();
                            try {
                                connection.rollback();
                            } catch (SQLException rollbackException) {
                                errors.increment();
                            }
                        } catch (Exception e) {
                            errors.increment();
                            try {
                                connection.rollback();
                            } catch (SQLException rollbackException) {
                                errors.increment();
                            }
                        } finally {
                            if (acquired) {
                                semaphore.release();
                            }
                            latencies[index] = System.nanoTime() - begin;
                        }
                    }
                } catch (Exception e) {
                    errors.increment();
                    e.printStackTrace(System.err);
                } finally {
                    done.countDown();
                }
            }, "stage1-hotspot-pressure-" + i);
            worker.start();
        }
        start.countDown();
        done.await();
        long wallEnd = System.nanoTime();

        DbResult dbResult;
        Map<String, Long> groupAfter;
        try (Connection connection = DriverManager.getConnection(config.url, config.user, config.password)) {
            dbResult = dbResult(connection, voucherId);
            groupAfter = groupUpdateStatus(connection);
            if (config.cleanup) {
                cleanup(connection, voucherId);
            }
        }

        printResult(config, wallEnd - wallStart, success.sum(), failed.sum(), errors.sum(), limited.sum(), latencies, dbResult, groupBefore, groupAfter);
    }

    private static void setup(Connection connection, long voucherId, int stock) throws SQLException {
        cleanup(connection, voucherId);
        try (PreparedStatement voucher = connection.prepareStatement(
                "INSERT INTO tb_voucher (id, shop_id, title, sub_title, rules, pay_value, actual_value, type, status) " +
                        "VALUES (?, 1, '阶段一热点压测券', '阶段一', '仅用于阶段一热点压测', 1, 100, 1, 1)");
             PreparedStatement seckill = connection.prepareStatement(
                     "INSERT INTO tb_seckill_voucher (voucher_id, stock, version, begin_time, end_time) " +
                             "VALUES (?, ?, 0, DATE_SUB(NOW(), INTERVAL 1 HOUR), DATE_ADD(NOW(), INTERVAL 1 HOUR))")) {
            voucher.setLong(1, voucherId);
            voucher.executeUpdate();
            seckill.setLong(1, voucherId);
            seckill.setInt(2, stock);
            seckill.executeUpdate();
        }
    }

    private static void cleanup(Connection connection, long voucherId) throws SQLException {
        try (PreparedStatement flow = connection.prepareStatement("DELETE FROM tb_seckill_stock_flow WHERE voucher_id = ?");
             PreparedStatement order = connection.prepareStatement("DELETE FROM tb_voucher_order WHERE voucher_id = ?");
             PreparedStatement seckill = connection.prepareStatement("DELETE FROM tb_seckill_voucher WHERE voucher_id = ?");
             PreparedStatement voucher = connection.prepareStatement("DELETE FROM tb_voucher WHERE id = ?")) {
            flow.setLong(1, voucherId);
            flow.executeUpdate();
            order.setLong(1, voucherId);
            order.executeUpdate();
            seckill.setLong(1, voucherId);
            seckill.executeUpdate();
            voucher.setLong(1, voucherId);
            voucher.executeUpdate();
        }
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

    private static Map<String, Long> groupUpdateStatus(Connection connection) throws SQLException {
        Map<String, Long> status = new HashMap<>();
        try (Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery("SHOW GLOBAL STATUS LIKE 'Group_update%'")) {
            while (rs.next()) {
                status.put(rs.getString(1), rs.getLong(2));
            }
        }
        return status;
    }

    private static void printResult(Config config, long wallNanos, long success, long failed, long errors, long limited,
                                    long[] latencies, DbResult dbResult,
                                    Map<String, Long> groupBefore, Map<String, Long> groupAfter) {
        long[] sorted = Arrays.copyOf(latencies, latencies.length);
        Arrays.sort(sorted);
        double seconds = wallNanos / 1_000_000_000.0D;
        System.out.println("requests=" + config.requests);
        System.out.println("threads=" + config.threads);
        System.out.println("permits=" + config.permits);
        System.out.println("success=" + success);
        System.out.println("failed=" + failed);
        System.out.println("errors=" + errors);
        System.out.println("limited=" + limited);
        System.out.println("seconds=" + seconds);
        System.out.println("tps=" + (success / seconds));
        System.out.println("latency_ms_avg=" + averageMillis(latencies));
        System.out.println("latency_ms_p50=" + percentileMillis(sorted, 0.50D));
        System.out.println("latency_ms_p95=" + percentileMillis(sorted, 0.95D));
        System.out.println("latency_ms_p99=" + percentileMillis(sorted, 0.99D));
        System.out.println("stock=" + dbResult.stock);
        System.out.println("version=" + dbResult.version);
        System.out.println("order_count=" + dbResult.orderCount);
        System.out.println("flow_count=" + dbResult.flowCount);
        for (String key : groupAfter.keySet()) {
            Long before = groupBefore.get(key);
            Long after = groupAfter.get(key);
            if (before != null && after != null) {
                System.out.println(key + "_delta=" + (after - before));
            }
        }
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

    private static class DbResult {
        private int stock;
        private long version;
        private long orderCount;
        private long flowCount;
    }

    private static class Config {
        private String url;
        private String user;
        private String password;
        private int requests = 1000;
        private int threads = 32;
        private int permits = 0;
        private long acquireTimeoutMs = 20L;
        private long voucherId = 910001L;
        private boolean cleanup = true;

        private static Config parse(String[] args) {
            Config config = new Config();
            for (String arg : args) {
                if (arg.startsWith("--url=")) {
                    config.url = arg.substring("--url=".length());
                } else if (arg.startsWith("--user=")) {
                    config.user = arg.substring("--user=".length());
                } else if (arg.startsWith("--password=")) {
                    config.password = arg.substring("--password=".length());
                } else if (arg.startsWith("--requests=")) {
                    config.requests = Integer.parseInt(arg.substring("--requests=".length()));
                } else if (arg.startsWith("--threads=")) {
                    config.threads = Integer.parseInt(arg.substring("--threads=".length()));
                } else if (arg.startsWith("--permits=")) {
                    config.permits = Integer.parseInt(arg.substring("--permits=".length()));
                } else if (arg.startsWith("--acquireTimeoutMs=")) {
                    config.acquireTimeoutMs = Long.parseLong(arg.substring("--acquireTimeoutMs=".length()));
                } else if (arg.startsWith("--voucherId=")) {
                    config.voucherId = Long.parseLong(arg.substring("--voucherId=".length()));
                } else if (arg.startsWith("--cleanup=")) {
                    config.cleanup = Boolean.parseBoolean(arg.substring("--cleanup=".length()));
                }
            }
            if (config.url == null || config.user == null || config.password == null) {
                throw new IllegalArgumentException("--url, --user and --password are required");
            }
            if (config.requests <= 0 || config.threads <= 0) {
                throw new IllegalArgumentException("--requests and --threads must be positive");
            }
            return config;
        }
    }
}
