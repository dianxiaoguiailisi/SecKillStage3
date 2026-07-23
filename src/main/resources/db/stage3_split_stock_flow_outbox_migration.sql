SET NAMES utf8mb4;
USE `hmdp`;

-- 将可变建单状态从库存事实流水拆到独立 Outbox。
-- 部署顺序：
-- 1. 停止旧版本写流量和 Outbox/对账 worker；
-- 2. 在每个库存分片执行本脚本；
-- 3. 部署只读写 tb_seckill_order_outbox 的新版本；
-- 4. 核对建单与对账指标后恢复流量。
-- 本脚本通过 information_schema 判断旧字段/索引，允许重复执行。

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
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_general_ci
  COMMENT = '阶段三异步建单Outbox状态表' ROW_FORMAT = Compact;

DELIMITER $$

DROP PROCEDURE IF EXISTS stage3_split_flow_outbox $$
CREATE PROCEDURE stage3_split_flow_outbox()
BEGIN
    IF EXISTS (
        SELECT 1
        FROM information_schema.columns
        WHERE table_schema = DATABASE()
          AND table_name = 'tb_seckill_stock_flow'
          AND column_name = 'event_status'
    ) THEN
        INSERT INTO `tb_seckill_order_outbox` (
            `flow_id`, `order_id`, `user_id`, `voucher_id`, `stock_shard_no`, `bucket_no`,
            `event_status`, `publish_retry_count`, `consume_retry_count`, `reconcile_count`,
            `next_action_time`, `event_lease_token`, `last_publish_error`,
            `last_consume_error`, `last_error`, `create_time`, `update_time`
        )
        SELECT
            `id`, `order_id`, `user_id`, `voucher_id`, `shard_no`, `bucket_no`,
            `event_status`, `publish_retry_count`, `consume_retry_count`, `reconcile_count`,
            CASE
                WHEN `event_status` = 4 THEN NULL
                WHEN `event_status` = 5 THEN COALESCE(`next_publish_time`, `update_time`)
                WHEN `event_status` = 1 THEN COALESCE(`event_lease_until`, `update_time`)
                ELSE `update_time`
            END,
            `event_lease_token`, `last_publish_error`, `last_consume_error`, `last_error`,
            `create_time`, `update_time`
        FROM `tb_seckill_stock_flow`
        WHERE `flow_type` = 1
        ON DUPLICATE KEY UPDATE
            `event_status` = VALUES(`event_status`),
            `publish_retry_count` = VALUES(`publish_retry_count`),
            `consume_retry_count` = VALUES(`consume_retry_count`),
            `reconcile_count` = VALUES(`reconcile_count`),
            `next_action_time` = VALUES(`next_action_time`),
            `event_lease_token` = VALUES(`event_lease_token`),
            `last_publish_error` = VALUES(`last_publish_error`),
            `last_consume_error` = VALUES(`last_consume_error`),
            `last_error` = VALUES(`last_error`),
            `update_time` = VALUES(`update_time`);
    END IF;
END $$

DROP PROCEDURE IF EXISTS stage3_drop_flow_index_if_exists $$
CREATE PROCEDURE stage3_drop_flow_index_if_exists(IN p_index_name varchar(64))
BEGIN
    IF EXISTS (
        SELECT 1
        FROM information_schema.statistics
        WHERE table_schema = DATABASE()
          AND table_name = 'tb_seckill_stock_flow'
          AND index_name = p_index_name
    ) THEN
        SET @ddl = CONCAT('ALTER TABLE `tb_seckill_stock_flow` DROP INDEX `', p_index_name, '`');
        PREPARE stmt FROM @ddl;
        EXECUTE stmt;
        DEALLOCATE PREPARE stmt;
    END IF;
END $$

DROP PROCEDURE IF EXISTS stage3_drop_flow_column_if_exists $$
CREATE PROCEDURE stage3_drop_flow_column_if_exists(IN p_column_name varchar(64))
BEGIN
    IF EXISTS (
        SELECT 1
        FROM information_schema.columns
        WHERE table_schema = DATABASE()
          AND table_name = 'tb_seckill_stock_flow'
          AND column_name = p_column_name
    ) THEN
        SET @ddl = CONCAT('ALTER TABLE `tb_seckill_stock_flow` DROP COLUMN `', p_column_name, '`');
        PREPARE stmt FROM @ddl;
        EXECUTE stmt;
        DEALLOCATE PREPARE stmt;
    END IF;
END $$

CALL stage3_split_flow_outbox() $$

CALL stage3_drop_flow_index_if_exists('idx_voucher_id') $$
CALL stage3_drop_flow_index_if_exists('idx_event_status_update') $$
CALL stage3_drop_flow_index_if_exists('idx_outbox_scan') $$
CALL stage3_drop_flow_index_if_exists('idx_outbox_publish_due') $$
CALL stage3_drop_flow_index_if_exists('idx_outbox_lease_due') $$
CALL stage3_drop_flow_index_if_exists('idx_outbox_lease_token') $$
CALL stage3_drop_flow_index_if_exists('idx_order_reconcile') $$

CALL stage3_drop_flow_column_if_exists('event_status') $$
CALL stage3_drop_flow_column_if_exists('retry_count') $$
CALL stage3_drop_flow_column_if_exists('publish_retry_count') $$
CALL stage3_drop_flow_column_if_exists('consume_retry_count') $$
CALL stage3_drop_flow_column_if_exists('next_publish_time') $$
CALL stage3_drop_flow_column_if_exists('last_publish_error') $$
CALL stage3_drop_flow_column_if_exists('last_consume_error') $$
CALL stage3_drop_flow_column_if_exists('last_error') $$
CALL stage3_drop_flow_column_if_exists('event_lease_token') $$
CALL stage3_drop_flow_column_if_exists('event_lease_until') $$
CALL stage3_drop_flow_column_if_exists('reconcile_count') $$
CALL stage3_drop_flow_column_if_exists('update_time') $$

DROP PROCEDURE IF EXISTS stage3_split_flow_outbox $$
DROP PROCEDURE IF EXISTS stage3_drop_flow_index_if_exists $$
DROP PROCEDURE IF EXISTS stage3_drop_flow_column_if_exists $$

DELIMITER ;
