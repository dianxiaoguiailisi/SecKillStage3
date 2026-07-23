package com.xydp.service;

import com.xydp.config.SeckillShardingProperties;
import com.xydp.dto.Result;
import com.xydp.dto.SeckillOrderStatusDTO;
import com.xydp.dto.StockDeductResult;
import com.xydp.utils.RedisIdWorker;
import lombok.Data;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.EmptyResultDataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.CannotGetJdbcConnectionException;
import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.stereotype.Service;

import javax.annotation.Resource;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLTransientConnectionException;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 阶段三：两集群物理分片 + 分片内库存桶扣减。
 */
@Slf4j
@Service
public class SeckillStage3OrderService {

    private static final int FLOW_TYPE_DEDUCT = 1;
    private final AtomicLong retryableLogCounter = new AtomicLong();

    private static final String DEDUCT_BUCKET_SQL =
            "CALL DBMS_TRANS.RETURNING(" +
                    "'stock, version', " +
                    "CONCAT(" +
                    "'UPDATE /*+ COMMIT_ON_SUCCESS ROLLBACK_ON_FAIL TARGET_AFFECT_ROW(1) */ ', " +
                    "'tb_seckill_voucher_bucket ', " +
                    "'SET stock = stock - 1, ', " +
                    "'version = version + 1, ', " +
                    "'update_time = CURRENT_TIMESTAMP ', " +
                    "'WHERE voucher_id = ', ?, ' ', " +
                    "'AND shard_no = ', ?, ' ', " +
                    "'AND bucket_no = ', ?, ' ', " +
                    "'AND stock > 0'" +
                    "))";

    @Resource
    private SeckillShardingProperties properties;

    @Resource
    private SeckillShardDataSourceManager shardManager;

    @Resource
    private SeckillGlobalHotspotLimiter globalHotspotLimiter;

    @Resource
    private SeckillStage3CenterSyncService centerSyncService;

    @Resource
    private SeckillBucketTransferService bucketTransferService;

    @Resource
    private SeckillStage3BucketCacheService bucketCacheService;

    @Resource
    private SeckillOrderDataSourceManager orderDataSourceManager;

    @Resource
    private SeckillBucketSnapshotService snapshotService;

    @Resource
    private SeckillStage3SurvivorBucketService survivorBucketService;

    @Resource
    private RedisIdWorker redisIdWorker;

    @Resource
    private StringRedisTemplate stringRedisTemplate;

    public boolean enabled() {
        return properties.isEnabled();
    }

    public Result seckillVoucher(Long voucherId, Long userId) {
        // 第一道防线只读取 Redis：过滤未开始、已结束、未预热和明显售罄的请求。
        // Redis 中的 stock 只是入口缓存，最终是否有库存仍由数据库条件更新决定。
        CacheCheckResult cacheCheck = checkMeta(voucherId);
        if (!cacheCheck.success) {
            return Result.fail(cacheCheck.message);
        }

        // 限制“同时进入数据库扣减区”的全局并发数。try-with-resources 保证所有返回分支释放许可。
        try (SeckillGlobalHotspotLimiter.Permit permit = globalHotspotLimiter.tryAcquire(voucherId)) {
            if (!permit.isAcquired()) {
                return Result.fail("当前抢购人数过多，请稍后重试！");
            }

            SeckillBucketSnapshotService.Snapshot snapshot;
            try {
                //查询本地数据库的快照表（userId+voucherId）
                snapshot = snapshotService.findByUserAndVoucher(userId, voucherId);
                if (snapshot == null) {//快照表为空
                    //从redis中随机选一个分片的桶
                    GlobalBucketSelection selection = chooseGlobalSurvivorBucket(voucherId);
                    if (selection == null) {
                        return Result.fail("库存不足！");
                    }
                    // 快照使用独立本地 MySQL 事务先提交。并发请求由唯一键选出唯一快照。
                    snapshot = snapshotService.getOrCreate(
                            redisIdWorker.nextId("order"),
                            userId,
                            voucherId,
                            selection.getShardNo(),
                            selection.getBucketNo()
                    );
                }
            } catch (Exception e) {
                log.warn("阶段三独立快照创建或查询失败，userId={}, voucherId={}, cause={}",
                        userId, voucherId, rootMessage(e));
                return Result.fail("当前抢购人数过多，请稍后重试！");
            }
            long orderId = snapshot.getOrderId();//订单 ID
            //先从快照中获取库存数据库分片编号；再找到对应分片的数据源访问对象
            SeckillShardDataSourceManager.ShardAccess shard = shardManager.shard(snapshot.getShardNo());
            // 快照存在不代表库存已扣。stock_flow 与桶扣减同事务，查到流水才代表库存事务已提交。
            FlowLookup initialLookup = lookupDeductFlow(shard, orderId);
            if (initialLookup.isFound()) {
                markSnapshotDeductedQuietly(orderId, initialLookup.getRow());
                return Result.ok(orderId);
            }

            int maxRetries = Math.max(1, properties.getMaxRetryTimes());//总的尝试次数
            int maxRouteAttempts = Math.max(0, properties.getMaxBucketRouteAttempts());
            int connectionRetryTimes = 0;
            int routeAttempts = 0;

            for (int i = 0; i < maxRetries; i++) {
                //从快照中获取：物理数据库分片、分片内的库存桶
                int shardNo = snapshot.getShardNo();
                int bucketNo = snapshot.getBucketNo();
                shard = shardManager.shard(shardNo);//根据 shardNo 获取对应数据库
                try {
                    // 库存分片本地事务：先写可靠扣减单据，再执行数据库条件扣减。
                    BucketDeductResult result = createOrderAndDeduct(shard, orderId, userId, voucherId, bucketNo);
                    // 库存事务成功后的操作
                    markSnapshotDeductedQuietly(orderId, shardNo, bucketNo);//更新快照状态
                    centerSyncService.recordDeduct(voucherId);//记录中心库存变化
                    refreshRedisAfterSuccess(voucherId, result);//刷新 Redis
                    submitTransferIfLowStock(voucherId, result);//低库存时提交库存转移任务
                    return Result.ok(orderId);
                } catch (DataIntegrityViolationException e) {//唯一键冲突：判断是否已经扣过库存
                    //查询原扣减流水
                    FlowLookup lookup = lookupDeductFlow(shard, orderId);
                    //如果能查询到：
                    if (lookup.isFound()) {
                        markSnapshotDeductedQuietly(orderId, lookup.getRow());
                        return Result.ok(orderId);
                    }
                    //冲突但没有查询到流水，此时不能盲目认为库存扣减成功，因此返回可重试失败
                    log.warn("阶段三扣减单据唯一键冲突但未查到原流水，orderId={}, userId={}, voucherId={}",
                            orderId, userId, voucherId);
                    return Result.fail("当前抢购人数过多，请稍后重试！");
                } catch (Exception e) {//普通异常
                    //查流水
                    FlowLookup lookup = lookupDeductFlow(shard, orderId);
                    if (lookup.isFound()) {
                        markSnapshotDeductedQuietly(orderId, lookup.getRow());
                        return Result.ok(orderId);
                    }

                    // 如果明确是是因为桶库存不足，换桶
                    if (isDefiniteBucketStockInsufficient(e)) {
                        BucketState bucketState = queryBucketState(shard, voucherId, bucketNo);//去当前库存分片的数据库中，重新查询这个桶的真实状态
                        if (bucketState.isUnknown()) {
                            return Result.fail("当前抢购人数过多，请稍后重试！");
                        }
                        //当前库存桶仍然存在且当前库存数量又大于 0说明刚才条件扣减失败后，桶可能被其他线程并发回补了库存
                        if (bucketState.isPresent() && bucketState.getStock() > 0) {
                            // 条件失败后桶已被并发回补，继续尝试当前快照路由。
                            continue;//条件失败后桶已被并发回补，继续尝试当前快照路由
                        }
                        //说明桶状态不是未知，并且桶没有可用库存
                        offlineEmptyBucket(voucherId, shardNo, bucketNo, bucketState);//下线桶
                        if (routeAttempts >= maxRouteAttempts) {
                            return Result.fail("当前抢购人数过多，请稍后重试！");
                        }
                        //从当前物理数据库分片中选择另一个仍有库存的桶
                        Integer newBucketNo = chooseSameShardSurvivorBucket(voucherId, shard, bucketNo);
                        if (newBucketNo == null) {
                            return Result.fail("当前库存分片库存不足，请稍后重试！");
                        }
                        //读取当前快照的路由版本号。
                        long routeVersion = snapshot.getRouteVersion() == null ? 0L : snapshot.getRouteVersion();
                        //尝试在数据库中把当前订单快照从旧桶修改为新桶
                        boolean rerouted = snapshotService.rerouteBucket(
                                orderId,
                                shardNo,
                                bucketNo,
                                routeVersion,
                                newBucketNo
                        );
                        //换桶尝试次数加一
                        routeAttempts++;
                        //数据库中的桶编号已经更新成功，因此同步修改当前内存中的 snapshot
                        if (rerouted) {
                            snapshot.setBucketNo(newBucketNo);
                            snapshot.setRouteVersion(routeVersion + 1);
                        } else {
                            // 其他并发请求可能已经换桶或完成扣减，必须跟随数据库中的最新快照。
                            snapshot = snapshotService.findByOrder(orderId, userId, voucherId);
                            if (snapshot == null) {
                                return Result.fail("当前抢购人数过多，请稍后重试！");
                            }
                            if (snapshot.getStatus() != null
                                    && snapshot.getStatus() == SeckillBucketSnapshotService.STATUS_DEDUCTED) {
                                return Result.ok(orderId);
                            }
                        }
                        continue;
                    }
                    //
                    if (isRetryableDbException(e)) {
                        if (isConnectionException(e)) {
                            connectionRetryTimes++;
                            if (connectionRetryTimes > maxConnectionRetryTimes()) {
                                log.warn("阶段三秒杀连接资源不足，userId={}, voucherId={}, shardNo={}, bucketNo={}, retries={}, cause={}",
                                        userId, voucherId, shardNo, bucketNo, connectionRetryTimes, rootMessage(e));
                                return Result.fail("当前抢购人数过多，请稍后重试！");
                            }
                        }
                        logRetryableDbException(userId, voucherId, shardNo, bucketNo, i + 1, e);
                        // 结果未知或事务级可恢复异常只重试当前路由，绝不因此换桶。
                        continue;
                    }
                    log.warn("阶段三秒杀扣减失败，userId={}, voucherId={}, shardNo={}, bucketNo={}, cause={}",
                            userId, voucherId, shardNo, bucketNo, e.getMessage());
                    markSnapshotFailedQuietly(orderId, rootMessage(e));
                    return Result.fail("库存不足或活动已结束！");
                }
            }
            return Result.fail("当前抢购人数过多，请稍后重试！");
        }
    }

    public SeckillOrderStatusDTO queryOrderStatus(Long voucherId, Long userId, Long orderId) {
        if (voucherId == null || userId == null || orderId == null) {
            throw new IllegalArgumentException("voucherId、userId、orderId 不能为空");
        }
        SeckillOrderStatusDTO dto = baseOrderStatus(voucherId, userId, orderId);
        // 状态查询按“最终订单 -> 扣减流水 -> 快照”从强结果到弱结果依次判断。
        SeckillBucketSnapshotService.Snapshot snapshot = snapshotService.findByOrder(orderId, userId, voucherId);
        if (snapshot == null) {
            dto.setStatus("NOT_FOUND");
            dto.setMessage("未查询到该用户的秒杀快照");
            return dto;
        }
        SeckillShardDataSourceManager.ShardAccess shard = shardManager.shard(snapshot.getShardNo());
        try {
            // 最终订单存在时，异步链路已经完成。
            Integer orderStatus = orderJdbcTemplate(shard).queryForObject(
                    "SELECT status FROM tb_voucher_order WHERE id = ? AND user_id = ? AND voucher_id = ?",
                    Integer.class,
                    orderId,
                    userId,
                    voucherId
            );
            dto.setStatus("CREATED");
            dto.setMessage("订单已创建");
            dto.setOrderStatus(orderStatus);
            dto.setEventStatus(SeckillStage3OrderOutboxService.OUTBOX_STATUS_SUCCESS);
            return dto;
        } catch (Exception ignored) {
            // 订单异步创建，未查到最终订单时继续查询库存事实与 Outbox 状态。
        }

        // 没有最终订单时，库存事实流水用于确认是否已经扣减。
        FlowRow row = findDeductFlow(shard, orderId);
        if (row == null) {
            dto.setLastError(snapshot.getLastError());
            if (snapshot.getStatus() != null
                    && snapshot.getStatus() == SeckillBucketSnapshotService.STATUS_FAILED) {
                dto.setStatus("FAILED");
                dto.setMessage("库存扣减失败，可稍后使用原订单重试");
            } else {
                dto.setStatus("SELECTED");
                dto.setMessage("已选择库存桶，库存尚未确认扣减");
            }
            return dto;
        }

        // 建单状态已经从不可变库存流水拆到独立 Outbox。
        OutboxState outbox = findOrderOutbox(shard, row.getFlowId(), orderId);
        if (outbox == null) {
            dto.setStatus("FAILED");
            dto.setMessage("库存已扣减但建单事件缺失，请联系客服处理");
            dto.setLastError("tb_seckill_order_outbox 记录缺失");
            return dto;
        }
        dto.setEventStatus(outbox.getEventStatus());
        dto.setLastError(outbox.getLastError());
        if (outbox.getEventStatus() != null
                && outbox.getEventStatus() == SeckillStage3OrderOutboxService.OUTBOX_STATUS_DEAD) {
            dto.setStatus("FAILED");
            dto.setMessage("订单创建失败，请联系客服处理");
        } else if (outbox.getEventStatus() != null
                && outbox.getEventStatus() == SeckillStage3OrderOutboxService.OUTBOX_STATUS_PUBLISH_FAILED) {
            dto.setStatus("CREATING");
            dto.setMessage("库存已扣减，订单消息正在重试发布");
        } else {
            dto.setStatus("CREATING");
            dto.setMessage("库存已扣减，订单创建中，请稍后查看");
        }
        return dto;
    }

    private SeckillOrderStatusDTO baseOrderStatus(Long voucherId, Long userId, Long orderId) {
        SeckillOrderStatusDTO dto = new SeckillOrderStatusDTO();
        dto.setOrderId(orderId);
        dto.setVoucherId(voucherId);
        dto.setUserId(userId);
        return dto;
    }

    private org.springframework.jdbc.core.JdbcTemplate orderJdbcTemplate(SeckillShardDataSourceManager.ShardAccess shard) {
        return orderDataSourceManager.enabled() ? orderDataSourceManager.getJdbcTemplate() : shard.getJdbcTemplate();
    }
/**
 *
 * @param voucherId
 * @return
 */
    private CacheCheckResult checkMeta(Long voucherId) {
        try {
            Map<Object, Object> meta = stringRedisTemplate.opsForHash().entries(RedisKeys.meta(voucherId));
            if (meta == null || meta.isEmpty()) {
                return CacheCheckResult.fail("秒杀券未预热！");
            }
            long now = LocalDateTime.now().atZone(ZoneId.systemDefault()).toInstant().toEpochMilli();
            long begin = Long.parseLong(String.valueOf(meta.get("begin")));
            long end = Long.parseLong(String.valueOf(meta.get("end")));
            int stock = Integer.parseInt(String.valueOf(meta.get("stock")));
            if (begin > now) {
                return CacheCheckResult.fail("秒杀尚未开始！");
            }
            if (end < now) {
                return CacheCheckResult.fail("秒杀已经结束！");
            }
            if (stock <= 0) {
                return CacheCheckResult.fail("库存不足！");
            }
            return CacheCheckResult.ok();
        } catch (Exception e) {
            log.warn("阶段三 Redis meta 快速校验失败，voucherId={}, cause={}", voucherId, e.getMessage());
            return CacheCheckResult.fail("秒杀券未预热！");
        }
    }

    /**
     * 按秒杀.md的中心桶/存活分桶模型，从整张券的全局存活桶集合随机选桶。
     * 只有快照不存在时调用；快照一旦存在，重试必须继续使用原桶。
     */
    private GlobalBucketSelection chooseGlobalSurvivorBucket(Long voucherId) {
        String survivorKey = RedisKeys.survivorBuckets(voucherId);
        for (int i = 0; i < 8; i++) {
            // Redis Set 的成员是 shardNo:bucketNo。SRANDMEMBER 让流量直接分散到所有物理分片。
            String member = stringRedisTemplate.opsForSet().randomMember(survivorKey);
            if (member == null) {
                break;
            }
            GlobalBucketSelection selection = parseGlobalBucket(member);
            if (selection != null) {
                return selection;
            }
            // 清理格式非法或已不符合当前分片配置的历史成员。
            stringRedisTemplate.opsForSet().remove(survivorKey, member);
        }
        return rebuildGlobalSurvivorBucketsFromPrimary(voucherId);
    }

    /**
     * survivor_buckets 丢失或为空时才回源所有库存主库。数据库是最终库存事实；
     * 重建完成后从全部 stock>0 的桶中随机选择，而不是把用户固定到某个分片。
     */
    private GlobalBucketSelection rebuildGlobalSurvivorBucketsFromPrimary(Long voucherId) {
        List<GlobalBucketSelection> survivors = new ArrayList<>();
        RuntimeException firstFailure = null;
        for (SeckillShardDataSourceManager.ShardAccess shard : shardManager.allShards()) {
            try {
                // 仅在全局存活集合缺失/为空的异常路径扫主库，正常请求不会产生跨分片查询。
                List<GlobalBucketSelection> rows = shard.getJdbcTemplate().query(
                        "SELECT bucket_no, stock, version FROM tb_seckill_voucher_bucket " +
                                "WHERE voucher_id = ? AND shard_no = ? AND stock > 0 ORDER BY bucket_no",
                        (rs, rowNum) -> {
                            GlobalBucketSelection selection = new GlobalBucketSelection();
                            selection.setShardNo(shard.getShardNo());
                            selection.setBucketNo(rs.getInt("bucket_no"));
                            selection.setStock(rs.getInt("stock"));
                            selection.setVersion(rs.getLong("version"));
                            return selection;
                        },
                        voucherId,
                        shard.getShardNo()
                );
                survivors.addAll(rows);
            } catch (RuntimeException e) {
                if (firstFailure == null) {
                    firstFailure = e;
                }
                log.warn("阶段三全局存活桶主库回源失败，voucherId={}, shardNo={}, cause={}",
                        voucherId, shard.getShardNo(), rootMessage(e));
            }
        }

        if (survivors.isEmpty()) {
            if (firstFailure != null) {
                throw firstFailure;
            }
            try {
                // 所有库存主库均确认无可售桶，收敛入口缓存，避免售罄尾部反复扫库。
                stringRedisTemplate.opsForHash().put(RedisKeys.meta(voucherId), "stock", "0");
            } catch (Exception e) {
                log.warn("阶段三全局售罄状态回写 Redis 失败，voucherId={}, cause={}",
                        voucherId, rootMessage(e));
            }
            return null;
        }

        repairGlobalSurvivorCache(voucherId, survivors);
        return survivors.get(ThreadLocalRandom.current().nextInt(survivors.size()));
    }

    private void repairGlobalSurvivorCache(Long voucherId, List<GlobalBucketSelection> survivors) {
        try {
            String globalKey = RedisKeys.survivorBuckets(voucherId);
            for (GlobalBucketSelection survivor : survivors) {
                String shardValue = Integer.toString(survivor.getShardNo());
                String bucketValue = Integer.toString(survivor.getBucketNo());
                stringRedisTemplate.opsForSet().add(
                        globalKey,
                        RedisKeys.survivorBucketMember(survivor.getShardNo(), survivor.getBucketNo())
                );
                stringRedisTemplate.opsForSet().add(RedisKeys.aliveShards(voucherId), shardValue);
                stringRedisTemplate.opsForSet().add(
                        RedisKeys.aliveBuckets(voucherId, survivor.getShardNo()),
                        bucketValue
                );
                Map<String, String> bucket = new java.util.HashMap<>();
                bucket.put("stock", Integer.toString(survivor.getStock()));
                bucket.put("version", Long.toString(survivor.getVersion()));
                stringRedisTemplate.opsForHash().putAll(
                        RedisKeys.bucket(voucherId, survivor.getShardNo(), survivor.getBucketNo()),
                        bucket
                );
            }
        } catch (Exception e) {
            // 已从主库确认存在真实库存，本次仍可使用选中的桶；缓存后续可再次修复。
            log.warn("阶段三全局存活桶 Redis 修复失败，voucherId={}, cause={}",
                    voucherId, rootMessage(e));
        }
    }

    private GlobalBucketSelection parseGlobalBucket(String member) {
        if (member == null) {
            return null;
        }
        String[] parts = member.split(":", -1);
        if (parts.length != 2) {
            return null;
        }
        try {
            int shardNo = Integer.parseInt(parts[0]);
            int bucketNo = Integer.parseInt(parts[1]);
            if (shardNo < 0 || shardNo >= shardManager.shardCount()
                    || bucketNo < 0 || bucketNo >= Math.max(1, properties.getBucketCountPerShard())) {
                return null;
            }
            GlobalBucketSelection selection = new GlobalBucketSelection();
            selection.setShardNo(shardNo);
            selection.setBucketNo(bucketNo);
            return selection;
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private BucketDeductResult createOrderAndDeduct(SeckillShardDataSourceManager.ShardAccess shard,
                                                    long orderId,
                                                    long userId,
                                                    long voucherId,
                                                    int bucketNo) {
        // Redis ID 在进入数据库事务前生成，避免把外部网络调用放进事务。
        long flowId = redisIdWorker.nextId("stock_flow");
        //开启当前分片的事务
        return shard.getTransactionTemplate().execute(status -> {
            // 1. 不可变库存流水先充当幂等闸门，重复订单不会先争抢库存桶行锁。
            shard.getJdbcTemplate().update(
                    "INSERT INTO tb_seckill_stock_flow " +
                            "(id, order_id, voucher_id, user_id, shard_no, bucket_no, change_quantity, flow_type) " +
                            "VALUES (?, ?, ?, ?, ?, ?, -1, ?)",
                    flowId, orderId, voucherId, userId,
                    shard.getShardNo(), bucketNo, FLOW_TYPE_DEDUCT
            );

            // 2. 先写待发布事件。该记录在事务提交前对 Outbox 扫描器不可见。
            // PolarDB Inventory Hint 要求带 COMMIT_ON_SUCCESS 的扣减必须是事务最后一条 SQL，
            // 所以不能把 Outbox 插入放到扣减之后。
            shard.getJdbcTemplate().update(
                    "INSERT INTO tb_seckill_order_outbox " +
                            "(flow_id, order_id, user_id, voucher_id, stock_shard_no, bucket_no, " +
                            "event_status, next_action_time) " +
                            "VALUES (?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)",
                    flowId,
                    orderId,
                    userId,
                    voucherId,
                    shard.getShardNo(),
                    bucketNo,
                    SeckillStage3OrderOutboxService.OUTBOX_STATUS_PENDING
            );

            // 3. 条件扣减是事务最后一条 SQL：成功时 COMMIT_ON_SUCCESS 原子提交流水、
            // Outbox 和库存；库存不足或语句失败时 ROLLBACK_ON_FAIL 回滚整个事务。
            StockDeductResult stock = shard.getJdbcTemplate().execute((ConnectionCallback<StockDeductResult>) connection -> {
                try (PreparedStatement ps = connection.prepareStatement(DEDUCT_BUCKET_SQL)) {
                    ps.setLong(1, voucherId);
                    ps.setInt(2, shard.getShardNo());
                    ps.setInt(3, bucketNo);
                    boolean hasResult = ps.execute();
                    if (!hasResult) {
                        // 本地回调抛出后 Spring 事务必然回滚，可按明确库存不足进入同分片换桶。
                        throw new IllegalStateException("阶段三库存桶库存不足：未返回 RETURNING 结果");
                    }
                    try (ResultSet rs = ps.getResultSet()) {
                        if (!rs.next()) {
                            throw new IllegalStateException("阶段三库存桶库存不足");
                        }
                        StockDeductResult result = new StockDeductResult();
                        result.setStock(rs.getInt("stock"));
                        result.setVersion(rs.getLong("version"));
                        return result;
                    }
                }
            });

            BucketDeductResult result = new BucketDeductResult();
            result.setShardNo(shard.getShardNo());
            result.setBucketNo(bucketNo);
            result.setStock(stock == null ? null : stock.getStock());
            result.setVersion(stock == null ? null : stock.getVersion());
            return result;
        });
    }

    private BucketState queryBucketState(SeckillShardDataSourceManager.ShardAccess shard,
                                         Long voucherId, int bucketNo) {
        try {
            return shard.getJdbcTemplate().queryForObject(
                    "SELECT stock, version FROM tb_seckill_voucher_bucket " +
                            "WHERE voucher_id = ? AND shard_no = ? AND bucket_no = ?",
                    (rs, rowNum) -> BucketState.present(rs.getInt("stock"), rs.getLong("version")),
                    voucherId,
                    shard.getShardNo(),
                    bucketNo
            );
        } catch (EmptyResultDataAccessException e) {
            return BucketState.missing();
        } catch (Exception e) {
            log.warn("阶段三库存桶主库状态查询失败，voucherId={}, shardNo={}, bucketNo={}, cause={}",
                    voucherId, shard.getShardNo(), bucketNo, rootMessage(e));
            return BucketState.unknown();
        }
    }

    private boolean isRetryableDbException(Throwable e) {
        String message = rootMessage(e).toLowerCase();
        return containsCause(e, CannotGetJdbcConnectionException.class)
                || containsCause(e, SQLTransientConnectionException.class)
                || message.contains("lock wait timeout")
                || message.contains("deadlock")
                || message.contains("connection is not available")
                || message.contains("could not open jdbc connection")
                || message.contains("communications link failure");
    }

    private boolean isConnectionException(Throwable e) {
        String message = rootMessage(e).toLowerCase();
        return containsCause(e, CannotGetJdbcConnectionException.class)
                || containsCause(e, SQLTransientConnectionException.class)
                || message.contains("connection is not available")
                || message.contains("could not open jdbc connection")
                || message.contains("communications link failure");
    }

    private int maxConnectionRetryTimes() {
        return Math.max(0, properties.getMaxConnectionRetryTimes());
    }

    private void logRetryableDbException(long userId, long voucherId, int shardNo, int bucketNo, int attempt, Exception e) {
        String cause = rootMessage(e);
        if (log.isDebugEnabled()) {
            log.debug("阶段三秒杀可恢复异常，准备按快照原桶重试，userId={}, voucherId={}, shardNo={}, bucketNo={}, attempt={}, cause={}",
                    userId, voucherId, shardNo, bucketNo, attempt, cause);
            return;
        }
        int sampleRate = Math.max(0, properties.getRetryableLogSampleRate());
        if (sampleRate <= 0) {
            return;
        }
        long count = retryableLogCounter.incrementAndGet();
        if (count % sampleRate == 0) {
            log.warn("阶段三秒杀可恢复异常采样，count={}, sampleRate={}, voucherId={}, shardNo={}, bucketNo={}, attempt={}, cause={}",
                    count, sampleRate, voucherId, shardNo, bucketNo, attempt, cause);
        }
    }

    boolean isDefiniteBucketStockInsufficient(Throwable e) {
        return containsMessage(e, "库存桶库存不足")
                || containsMessage(e, "bucket stock insufficient")
                || containsMessage(e, "stock insufficient")
                || containsMessage(e, "inventory conditional hints didn't match with result")
                || containsMessage(e, "target_affect_row");
    }

    private boolean containsMessage(Throwable e, String expected) {
        Throwable current = e;
        String normalized = expected.toLowerCase();
        while (current != null) {
            if (current.getMessage() != null
                    && current.getMessage().toLowerCase().contains(normalized)) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    private boolean containsCause(Throwable e, Class<? extends Throwable> type) {
        Throwable current = e;
        while (current != null) {
            if (type.isInstance(current)) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    private String rootMessage(Throwable e) {
        Throwable current = e;
        String message = null;
        while (current != null) {
            if (current.getMessage() != null) {
                message = current.getMessage();
            }
            current = current.getCause();
        }
        return message == null ? "" : message;
    }

    private FlowLookup lookupDeductFlow(SeckillShardDataSourceManager.ShardAccess shard, long orderId) {
        try {
            // 只要能查询到该流水，就说明“流水插入 + 库存扣减”已经作为一个事务共同提交。
            FlowRow row = shard.getJdbcTemplate().queryForObject(
                    "SELECT id, order_id, shard_no, bucket_no " +
                            "FROM tb_seckill_stock_flow " +
                            "WHERE order_id = ? AND flow_type = ?",
                    (rs, rowNum) -> {
                        FlowRow result = new FlowRow();
                        result.setFlowId(rs.getLong("id"));
                        result.setOrderId(rs.getLong("order_id"));
                        result.setShardNo(rs.getInt("shard_no"));
                        result.setBucketNo(rs.getInt("bucket_no"));
                        return result;
                    },
                    orderId,
                    FLOW_TYPE_DEDUCT
            );
            return FlowLookup.found(row);
        } catch (EmptyResultDataAccessException e) {
            return FlowLookup.absent();
        } catch (Exception e) {
            log.warn("阶段三扣减流水事实查询失败，orderId={}, shardNo={}, cause={}",
                    orderId, shard.getShardNo(), rootMessage(e));
            return FlowLookup.unknown();
        }
    }

    private FlowRow findDeductFlow(SeckillShardDataSourceManager.ShardAccess shard, long orderId) {
        FlowLookup lookup = lookupDeductFlow(shard, orderId);
        return lookup.isFound() ? lookup.getRow() : null;
    }

    private OutboxState findOrderOutbox(SeckillShardDataSourceManager.ShardAccess shard,
                                        long flowId, long orderId) {
        try {
            return shard.getJdbcTemplate().queryForObject(
                    "SELECT event_status, last_error FROM tb_seckill_order_outbox " +
                            "WHERE flow_id = ? AND order_id = ?",
                    (rs, rowNum) -> {
                        OutboxState state = new OutboxState();
                        state.setEventStatus(rs.getInt("event_status"));
                        state.setLastError(rs.getString("last_error"));
                        return state;
                    },
                    flowId,
                    orderId
            );
        } catch (EmptyResultDataAccessException e) {
            return null;
        }
    }

    private void markSnapshotDeductedQuietly(long orderId) {
        try {
            snapshotService.markDeducted(orderId);
        } catch (Exception e) {
            log.warn("阶段三快照成功状态回写失败，orderId={}, cause={}", orderId, rootMessage(e));
        }
    }

    private void markSnapshotDeductedQuietly(long orderId, int shardNo, int bucketNo) {
        try {
            snapshotService.markDeducted(orderId, shardNo, bucketNo);
        } catch (Exception e) {
            log.warn("阶段三快照成功路由回写失败，orderId={}, shardNo={}, bucketNo={}, cause={}",
                    orderId, shardNo, bucketNo, rootMessage(e));
        }
    }

    private void markSnapshotDeductedQuietly(long orderId, FlowRow row) {
        if (row == null || row.getShardNo() == null || row.getBucketNo() == null) {
            markSnapshotDeductedQuietly(orderId);
            return;
        }
        markSnapshotDeductedQuietly(orderId, row.getShardNo(), row.getBucketNo());
    }

    private void markSnapshotFailedQuietly(long orderId, String error) {
        try {
            snapshotService.markFailed(orderId, error);
        } catch (Exception e) {
            log.warn("阶段三快照失败状态回写失败，orderId={}, cause={}", orderId, rootMessage(e));
        }
    }

    private void refreshRedisAfterSuccess(Long voucherId, BucketDeductResult result) {
        try {
            if (result.getStock() == null || result.getVersion() == null) {
                return;
            }
            // 使用数据库返回的新 version 做 CAS，避免慢请求用旧库存覆盖新缓存。
            bucketCacheService.updateBucket(
                    voucherId,
                    result.getShardNo(),
                    result.getBucketNo(),
                    result.getStock(),
                    result.getVersion(),
                    -1
            );
            if (result.getStock() == 0) {
                survivorBucketService.submit(voucherId);
            }
        } catch (Exception e) {
            log.warn("阶段三 Redis 库存刷新失败，voucherId={}, shardNo={}, bucketNo={}, cause={}",
                    voucherId, result.getShardNo(), result.getBucketNo(), e.getMessage());
        }
    }

    private void submitTransferIfLowStock(Long voucherId, BucketDeductResult result) {
        if (result.getStock() == null || result.getStock() <= 0) {
            return;
        }
        if (result.getStock() <= Math.max(0, properties.getTransferThreshold())) {
            bucketTransferService.submit(voucherId, result.getShardNo(), result.getBucketNo());
        }
    }

    private void offlineEmptyBucket(Long voucherId, int shardNo, int bucketNo, BucketState state) {
        if (state.isPresent()) {
            // 复用 bucket 缓存更新 Lua 的 version CAS，避免旧请求下线已经被并发回补的桶。
            bucketCacheService.updateBucket(voucherId, shardNo, bucketNo, 0, state.getVersion(), 0);
        } else {
            stringRedisTemplate.opsForSet().remove(
                    RedisKeys.aliveBuckets(voucherId, shardNo), Integer.toString(bucketNo));
            stringRedisTemplate.opsForSet().remove(
                    RedisKeys.survivorBuckets(voucherId),
                    RedisKeys.survivorBucketMember(shardNo, bucketNo)
            );
            removeAliveShardIfEmpty(voucherId, shardNo);
        }
        survivorBucketService.submit(voucherId);
    }

    private Integer chooseSameShardSurvivorBucket(Long voucherId,
                                                   SeckillShardDataSourceManager.ShardAccess shard,
                                                   int excludedBucketNo) {
        String aliveKey = RedisKeys.aliveBuckets(voucherId, shard.getShardNo());
        for (int i = 0; i < 8; i++) {
            String member = stringRedisTemplate.opsForSet().randomMember(aliveKey);
            if (member == null) {
                break;
            }
            try {
                int bucketNo = Integer.parseInt(member);
                if (bucketNo != excludedBucketNo
                        && bucketNo >= 0
                        && bucketNo < Math.max(1, properties.getBucketCountPerShard())) {
                    return bucketNo;
                }
            } catch (NumberFormatException ignored) {
                // 删除非法历史成员后继续选择。
            }
            stringRedisTemplate.opsForSet().remove(aliveKey, member);
        }

        try {
            List<BucketState> rows = shard.getJdbcTemplate().query(
                    "SELECT bucket_no, stock, version FROM tb_seckill_voucher_bucket " +
                            "WHERE voucher_id = ? AND shard_no = ? AND bucket_no <> ? AND stock > 0",
                    (rs, rowNum) -> BucketState.present(
                            rs.getInt("bucket_no"), rs.getInt("stock"), rs.getLong("version")),
                    voucherId,
                    shard.getShardNo(),
                    excludedBucketNo
            );
            if (rows.isEmpty()) {
                return null;
            }
            for (BucketState row : rows) {
                bucketCacheService.updateBucket(voucherId, shard.getShardNo(), row.getBucketNo(),
                        row.getStock(), row.getVersion(), 0);
            }
            return rows.get(ThreadLocalRandom.current().nextInt(rows.size())).getBucketNo();
        } catch (Exception e) {
            log.warn("阶段三同分片存活桶回源失败，voucherId={}, shardNo={}, cause={}",
                    voucherId, shard.getShardNo(), rootMessage(e));
            return null;
        }
    }

    private void removeAliveShardIfEmpty(Long voucherId, int shardNo) {
        Long size = stringRedisTemplate.opsForSet().size(RedisKeys.aliveBuckets(voucherId, shardNo));
        if (size == null || size == 0) {
            stringRedisTemplate.opsForSet().remove(RedisKeys.aliveShards(voucherId), Integer.toString(shardNo));
        }
    }

    @Data
    private static class BucketDeductResult {
        private Integer shardNo;
        private Integer bucketNo;
        private Integer stock;
        private Long version;
    }

    @Data
    private static class GlobalBucketSelection {
        private Integer shardNo;
        private Integer bucketNo;
        private Integer stock;
        private Long version;
    }

    @Data
    private static class FlowRow {
        private Long flowId;
        private Long orderId;
        private Integer shardNo;
        private Integer bucketNo;
    }

    @Data
    private static class OutboxState {
        private Integer eventStatus;
        private String lastError;
    }

    @Data
    private static class FlowLookup {
        private FlowLookupStatus status;
        private FlowRow row;

        private static FlowLookup found(FlowRow row) {
            FlowLookup lookup = new FlowLookup();
            lookup.status = FlowLookupStatus.FOUND;
            lookup.row = row;
            return lookup;
        }

        private static FlowLookup absent() {
            FlowLookup lookup = new FlowLookup();
            lookup.status = FlowLookupStatus.ABSENT;
            return lookup;
        }

        private static FlowLookup unknown() {
            FlowLookup lookup = new FlowLookup();
            lookup.status = FlowLookupStatus.UNKNOWN;
            return lookup;
        }

        private boolean isFound() {
            return status == FlowLookupStatus.FOUND;
        }
    }

    private enum FlowLookupStatus {
        FOUND,
        ABSENT,
        UNKNOWN
    }

    @Data
    private static class BucketState {
        private BucketStateStatus status;
        private Integer bucketNo;
        private Integer stock;
        private Long version;

        private static BucketState present(int stock, long version) {
            return present(null, stock, version);
        }

        private static BucketState present(Integer bucketNo, int stock, long version) {
            BucketState state = new BucketState();
            state.status = BucketStateStatus.PRESENT;
            state.bucketNo = bucketNo;
            state.stock = stock;
            state.version = version;
            return state;
        }

        private static BucketState missing() {
            BucketState state = new BucketState();
            state.status = BucketStateStatus.MISSING;
            return state;
        }

        private static BucketState unknown() {
            BucketState state = new BucketState();
            state.status = BucketStateStatus.UNKNOWN;
            return state;
        }

        private boolean isPresent() {
            return status == BucketStateStatus.PRESENT;
        }

        private boolean isUnknown() {
            return status == BucketStateStatus.UNKNOWN;
        }
    }

    private enum BucketStateStatus {
        PRESENT,
        MISSING,
        UNKNOWN
    }

    private static class CacheCheckResult {
        private final boolean success;
        private final String message;

        private CacheCheckResult(boolean success, String message) {
            this.success = success;
            this.message = message;
        }

        private static CacheCheckResult ok() {
            return new CacheCheckResult(true, null);
        }

        private static CacheCheckResult fail(String message) {
            return new CacheCheckResult(false, message);
        }
    }
}
