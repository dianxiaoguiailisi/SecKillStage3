SET NAMES utf8mb4;
USE `hmdp`;

-- 注意：其中 event_status/retry_count/last_error 部分仅兼容拆表前旧结构。
-- 当前版本最终必须再执行 stage3_split_stock_flow_outbox_migration.sql。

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

DROP PROCEDURE IF EXISTS stage3_add_index_if_missing $$
CREATE PROCEDURE stage3_add_index_if_missing(
    IN p_table_name varchar(64),
    IN p_index_name varchar(64),
    IN p_index_definition varchar(1024)
)
BEGIN
    IF EXISTS (
        SELECT 1
        FROM information_schema.tables
        WHERE table_schema = DATABASE()
          AND table_name = p_table_name
    ) AND NOT EXISTS (
        SELECT 1
        FROM information_schema.statistics
        WHERE table_schema = DATABASE()
          AND table_name = p_table_name
          AND index_name = p_index_name
    ) THEN
        SET @ddl = CONCAT('ALTER TABLE `', p_table_name, '` ADD ', p_index_definition);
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

CALL stage3_add_column_if_missing(
        'tb_seckill_stock_flow',
        'shard_no',
        '`shard_no` int(11) NULL COMMENT ''阶段三物理分片编号'' AFTER `user_id`'
) $$

CALL stage3_add_column_if_missing(
        'tb_seckill_stock_flow',
        'bucket_no',
        '`bucket_no` int(11) NULL COMMENT ''阶段三库存桶编号'' AFTER `shard_no`'
) $$

CALL stage3_add_column_if_missing(
        'tb_seckill_stock_flow',
        'event_status',
        '`event_status` tinyint(1) NOT NULL DEFAULT 0 COMMENT ''建单事件状态：0待发送 1发送中 2已发送 3消费中 4成功 5失败'' AFTER `flow_type`'
) $$

CALL stage3_add_column_if_missing(
        'tb_seckill_stock_flow',
        'retry_count',
        '`retry_count` int(11) NOT NULL DEFAULT 0 COMMENT ''建单事件重试次数'' AFTER `event_status`'
) $$

CALL stage3_add_column_if_missing(
        'tb_seckill_stock_flow',
        'last_error',
        '`last_error` varchar(512) NULL COMMENT ''最近一次建单事件失败原因'' AFTER `retry_count`'
) $$

CALL stage3_add_column_if_missing(
        'tb_seckill_stock_flow',
        'update_time',
        '`update_time` timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT ''更新时间'' AFTER `create_time`'
) $$

CALL stage3_add_index_if_missing(
        'tb_seckill_stock_flow',
        'idx_voucher_bucket',
        'KEY `idx_voucher_bucket` (`voucher_id`, `shard_no`, `bucket_no`)'
) $$

CALL stage3_add_index_if_missing(
        'tb_seckill_stock_flow',
        'idx_event_status_update',
        'KEY `idx_event_status_update` (`event_status`, `update_time`)'
) $$

DROP PROCEDURE IF EXISTS stage3_add_column_if_missing $$
DROP PROCEDURE IF EXISTS stage3_add_index_if_missing $$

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
