SET NAMES utf8mb4;

CREATE DATABASE IF NOT EXISTS `hmdp` DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci;
USE `hmdp`;

-- 本文件用于新建阶段三库存分片。已有旧版分片不能只依赖 CREATE TABLE IF NOT EXISTS，
-- 必须执行 stage3_split_stock_flow_outbox_migration.sql 完成 Outbox 数据回填和流水瘦身。

DELIMITER $$

DROP PROCEDURE IF EXISTS stage3_add_column_if_missing $$
CREATE PROCEDURE stage3_add_column_if_missing(
    IN p_table_name varchar(64),
    IN p_column_name varchar(64),
    IN p_column_definition varchar(1024)
)
BEGIN
    IF EXISTS (
        SELECT 1
        FROM information_schema.tables
        WHERE table_schema = DATABASE()
          AND table_name = p_table_name
    ) AND NOT EXISTS (
        SELECT 1
        FROM information_schema.columns
        WHERE table_schema = DATABASE()
          AND table_name = p_table_name
          AND column_name = p_column_name
    ) THEN
        SET @ddl = CONCAT('ALTER TABLE `', p_table_name, '` ADD COLUMN ', p_column_definition);
        PREPARE stmt FROM @ddl;
        EXECUTE stmt;
        DEALLOCATE PREPARE stmt;
    END IF;
END $$

CALL stage3_add_column_if_missing(
        'tb_seckill_voucher',
        'saleable_quantity',
        '`saleable_quantity` int(11) NOT NULL DEFAULT 0 COMMENT ''中心桶总可售库存'' AFTER `stock`'
) $$

CALL stage3_add_column_if_missing(
        'tb_seckill_voucher',
        'occupy_quantity',
        '`occupy_quantity` int(11) NOT NULL DEFAULT 0 COMMENT ''中心桶预占库存'' AFTER `saleable_quantity`'
) $$

CALL stage3_add_column_if_missing(
        'tb_seckill_voucher',
        'setting_quantity',
        '`setting_quantity` int(11) NOT NULL DEFAULT 0 COMMENT ''中心桶累计设置库存'' AFTER `occupy_quantity`'
) $$

CALL stage3_add_column_if_missing(
        'tb_seckill_voucher',
        'survivor_bucket',
        '`survivor_bucket` text NULL COMMENT ''中心桶存活分桶列表快照'' AFTER `setting_quantity`'
) $$

DROP PROCEDURE IF EXISTS stage3_add_column_if_missing $$

DELIMITER ;

DELIMITER $$

DROP PROCEDURE IF EXISTS stage3_backfill_center_bucket $$
CREATE PROCEDURE stage3_backfill_center_bucket()
BEGIN
    IF EXISTS (
        SELECT 1
        FROM information_schema.tables
        WHERE table_schema = DATABASE()
          AND table_name = 'tb_seckill_voucher'
    ) THEN
        UPDATE `tb_seckill_voucher`
        SET `saleable_quantity` = `stock`
        WHERE `saleable_quantity` = 0 AND `stock` > 0;

        UPDATE `tb_seckill_voucher`
        SET `setting_quantity` = `stock`
        WHERE `setting_quantity` = 0 AND `stock` > 0;
    END IF;
END $$

CALL stage3_backfill_center_bucket() $$
DROP PROCEDURE IF EXISTS stage3_backfill_center_bucket $$

DELIMITER ;

CREATE TABLE IF NOT EXISTS `tb_voucher_order`  (
  `id` bigint(20) NOT NULL COMMENT '主键',
  `user_id` bigint(20) UNSIGNED NOT NULL COMMENT '下单的用户id',
  `voucher_id` bigint(20) UNSIGNED NOT NULL COMMENT '购买的代金券id',
  `pay_type` tinyint(1) UNSIGNED NOT NULL DEFAULT 1 COMMENT '支付方式 1：余额支付；2：支付宝；3：微信',
  `status` tinyint(1) UNSIGNED NOT NULL DEFAULT 1 COMMENT '订单状态，1：未支付；2：已支付；3：已核销；4：已取消；5：退款中；6：已退款',
  `create_time` timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '下单时间',
  `pay_time` timestamp NULL DEFAULT NULL COMMENT '支付时间',
  `use_time` timestamp NULL DEFAULT NULL COMMENT '核销时间',
  `refund_time` timestamp NULL DEFAULT NULL COMMENT '退款时间',
  `update_time` timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
  PRIMARY KEY (`id`) USING BTREE,
  UNIQUE KEY `uk_user_voucher` (`user_id`, `voucher_id`) USING BTREE,
  KEY `idx_voucher_create` (`voucher_id`, `create_time`, `id`) USING BTREE,
  KEY `idx_user_status_update` (`user_id`, `status`, `update_time`, `id`) USING BTREE
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_general_ci ROW_FORMAT = Compact;

CREATE TABLE IF NOT EXISTS `tb_seckill_stock_flow` (
  `id` bigint(20) NOT NULL COMMENT '主键',
  `order_id` bigint(20) NOT NULL COMMENT '订单id',
  `voucher_id` bigint(20) UNSIGNED NOT NULL COMMENT '秒杀券id',
  `user_id` bigint(20) UNSIGNED NOT NULL COMMENT '用户id',
  `shard_no` int(11) NULL COMMENT '阶段三物理分片编号',
  `bucket_no` int(11) NULL COMMENT '阶段三库存桶编号',
  `change_quantity` int(11) NOT NULL COMMENT '库存变化量，扣减为-1',
  `flow_type` tinyint(1) NOT NULL COMMENT '1扣减 2回补 3追加库存 4运营减少库存',
  `create_time` timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
  PRIMARY KEY (`id`) USING BTREE,
  UNIQUE KEY `uk_order_flow` (`order_id`, `flow_type`) USING BTREE,
  KEY `idx_voucher_bucket` (`voucher_id`, `shard_no`, `bucket_no`) USING BTREE
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_general_ci COMMENT = '不可变秒杀库存事实流水' ROW_FORMAT = Compact;

CREATE TABLE IF NOT EXISTS `tb_seckill_order_outbox` (
  `flow_id` bigint(20) NOT NULL COMMENT '对应库存流水id',
  `order_id` bigint(20) NOT NULL COMMENT '订单id',
  `user_id` bigint(20) UNSIGNED NOT NULL COMMENT '用户id',
  `voucher_id` bigint(20) UNSIGNED NOT NULL COMMENT '秒杀券id',
  `stock_shard_no` int(11) NOT NULL COMMENT '库存物理分片编号',
  `bucket_no` int(11) NOT NULL COMMENT '库存桶编号',
  `event_status` tinyint(1) NOT NULL DEFAULT 0 COMMENT '0待发布 1发布中 2已发布 3消费中 4成功 5发布失败 6消费终态失败',
  `publish_retry_count` int(11) NOT NULL DEFAULT 0 COMMENT 'MQ发布重试次数',
  `consume_retry_count` int(11) NOT NULL DEFAULT 0 COMMENT '建单消费重试次数',
  `reconcile_count` int(11) NOT NULL DEFAULT 0 COMMENT '终态失败自动补建次数',
  `next_action_time` datetime NULL COMMENT '当前状态下次允许处理或租约到期时间',
  `event_lease_token` varchar(64) NULL COMMENT 'Outbox/对账抢占租约令牌',
  `last_publish_error` varchar(512) NULL COMMENT '最近一次MQ发布错误',
  `last_consume_error` varchar(512) NULL COMMENT '最近一次建单消费错误',
  `last_error` varchar(512) NULL COMMENT '最近一次建单事件失败原因',
  `create_time` timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
  `update_time` timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
  PRIMARY KEY (`flow_id`) USING BTREE,
  UNIQUE KEY `uk_order_id` (`order_id`) USING BTREE,
  KEY `idx_status_action` (`event_status`, `next_action_time`, `flow_id`) USING BTREE,
  KEY `idx_lease_token` (`event_lease_token`, `flow_id`) USING BTREE
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_general_ci COMMENT = '阶段三异步建单Outbox状态表' ROW_FORMAT = Compact;

CREATE TABLE IF NOT EXISTS `tb_seckill_outbox_worker_lease` (
  `shard_no` int(11) NOT NULL COMMENT '库存分片编号',
  `owner_id` varchar(64) NOT NULL COMMENT '当前扫描worker',
  `lease_until` datetime NOT NULL COMMENT '分片扫描权到期时间',
  `update_time` timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (`shard_no`)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COMMENT = 'Outbox分片扫描worker租约';

CREATE TABLE IF NOT EXISTS `tb_seckill_voucher_bucket` (
  `id` bigint(20) NOT NULL AUTO_INCREMENT COMMENT '主键',
  `voucher_id` bigint(20) UNSIGNED NOT NULL COMMENT '秒杀券id',
  `shard_no` int(11) NOT NULL COMMENT '物理分片编号',
  `bucket_no` int(11) NOT NULL COMMENT '库存桶编号',
  `stock` int(11) NOT NULL COMMENT '桶内剩余库存',
  `version` bigint(20) UNSIGNED NOT NULL DEFAULT 0 COMMENT '桶库存版本号',
  `status` tinyint(1) NOT NULL DEFAULT 1 COMMENT '1可扣减 0已售罄',
  `create_time` timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
  `update_time` timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
  PRIMARY KEY (`id`) USING BTREE,
  UNIQUE KEY `uk_voucher_bucket` (`voucher_id`, `bucket_no`) USING BTREE,
  KEY `idx_voucher_status` (`voucher_id`, `status`) USING BTREE
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_general_ci COMMENT = '阶段三秒杀分桶库存表' ROW_FORMAT = Compact;

CREATE TABLE IF NOT EXISTS `tb_seckill_bucket_transfer` (
  `id` bigint(20) NOT NULL COMMENT '主键',
  `voucher_id` bigint(20) UNSIGNED NOT NULL COMMENT '秒杀券id',
  `shard_no` int(11) NOT NULL COMMENT '物理分片编号',
  `from_bucket_no` int(11) NOT NULL COMMENT '来源库存桶',
  `to_bucket_no` int(11) NOT NULL COMMENT '目标库存桶',
  `quantity` int(11) NOT NULL COMMENT '调拨数量',
  `status` tinyint(1) NOT NULL COMMENT '1成功 2跳过 3失败',
  `create_time` timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
  `update_time` timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
  PRIMARY KEY (`id`) USING BTREE,
  KEY `idx_voucher_shard` (`voucher_id`, `shard_no`) USING BTREE,
  KEY `idx_to_bucket` (`voucher_id`, `shard_no`, `to_bucket_no`) USING BTREE
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_general_ci COMMENT = '阶段三同分片库存桶调拨表' ROW_FORMAT = Compact;

CREATE TABLE IF NOT EXISTS `tb_seckill_center_sync_flow` (
  `source_shard_no` int(11) NOT NULL COMMENT '来源物理分片编号',
  `flow_id` bigint(20) NOT NULL COMMENT '库存流水id',
  `voucher_id` bigint(20) UNSIGNED NOT NULL COMMENT '秒杀券id',
  `change_quantity` int(11) NOT NULL COMMENT '汇总到中心桶的库存变化量',
  `flow_type` tinyint(1) NOT NULL COMMENT '库存流水类型，0表示汇总启动基线',
  `create_time` timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
  PRIMARY KEY (`source_shard_no`, `flow_id`) USING BTREE,
  KEY `idx_voucher_id` (`voucher_id`) USING BTREE
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_general_ci COMMENT = '阶段三中心桶可恢复汇总流水' ROW_FORMAT = Compact;

CREATE TABLE IF NOT EXISTS `tb_seckill_stock_adjustment` (
  `id` bigint(20) NOT NULL COMMENT '主键',
  `voucher_id` bigint(20) UNSIGNED NOT NULL COMMENT '秒杀券id',
  `adjustment_type` tinyint(1) NOT NULL COMMENT '1追加库存 2运营减少库存',
  `quantity` int(11) NOT NULL COMMENT '调整总数量',
  `processed_quantity` int(11) NOT NULL DEFAULT 0 COMMENT '已处理数量',
  `status` tinyint(1) NOT NULL DEFAULT 0 COMMENT '0待处理 1处理中 2成功 3失败',
  `retry_count` int(11) NOT NULL DEFAULT 0 COMMENT '重试次数',
  `last_error` varchar(512) NULL COMMENT '最近一次失败原因',
  `create_time` timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
  `update_time` timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
  PRIMARY KEY (`id`) USING BTREE,
  KEY `idx_voucher_id` (`voucher_id`) USING BTREE,
  KEY `idx_status_update` (`status`, `update_time`) USING BTREE
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_general_ci COMMENT = '阶段三中心桶库存调整单' ROW_FORMAT = Compact;

CREATE TABLE IF NOT EXISTS `tb_seckill_stock_adjustment_detail` (
  `id` bigint(20) NOT NULL COMMENT '主键',
  `adjustment_id` bigint(20) NOT NULL COMMENT '库存调整单id',
  `voucher_id` bigint(20) UNSIGNED NOT NULL COMMENT '秒杀券id',
  `adjustment_type` tinyint(1) NOT NULL COMMENT '1追加库存 2运营减少库存',
  `shard_no` int(11) NOT NULL COMMENT '物理分片编号',
  `bucket_no` int(11) NOT NULL COMMENT '库存桶编号',
  `quantity` int(11) NOT NULL COMMENT '明细调整数量',
  `status` tinyint(1) NOT NULL DEFAULT 0 COMMENT '0待处理 1处理中 2成功 3失败',
  `retry_count` int(11) NOT NULL DEFAULT 0 COMMENT '重试次数',
  `last_error` varchar(512) NULL COMMENT '最近一次失败原因',
  `create_time` timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
  `update_time` timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
  PRIMARY KEY (`id`) USING BTREE,
  UNIQUE KEY `uk_adjustment_bucket` (`adjustment_id`, `shard_no`, `bucket_no`) USING BTREE,
  KEY `idx_status_update` (`status`, `update_time`) USING BTREE,
  KEY `idx_voucher_bucket` (`voucher_id`, `shard_no`, `bucket_no`) USING BTREE
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_general_ci COMMENT = '阶段三中心桶库存调整明细' ROW_FORMAT = Compact;

CREATE TABLE IF NOT EXISTS `tb_seckill_stock_adjustment_apply` (
  `id` bigint(20) NOT NULL COMMENT '主键',
  `adjustment_id` bigint(20) NOT NULL COMMENT '库存调整单id',
  `adjustment_detail_id` bigint(20) NOT NULL COMMENT '库存调整明细id',
  `voucher_id` bigint(20) UNSIGNED NOT NULL COMMENT '秒杀券id',
  `adjustment_type` tinyint(1) NOT NULL COMMENT '1追加库存 2运营减少库存',
  `bucket_no` int(11) NOT NULL COMMENT '库存桶编号',
  `quantity` int(11) NOT NULL COMMENT '应用数量',
  `create_time` timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
  PRIMARY KEY (`id`) USING BTREE,
  UNIQUE KEY `uk_adjustment_detail` (`adjustment_detail_id`) USING BTREE,
  KEY `idx_voucher_bucket` (`voucher_id`, `bucket_no`) USING BTREE
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_general_ci COMMENT = '阶段三库存调整目标分片幂等应用表' ROW_FORMAT = Compact;
