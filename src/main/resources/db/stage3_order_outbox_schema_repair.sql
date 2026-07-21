SET NAMES utf8mb4;
USE `hmdp`;

-- 将已有阶段三基础表补齐到当前订单 Outbox 代码所需的 P0/P1/P2 结构。
-- 本脚本在每个 PolarDB 库存分片执行，可安全重复执行。
DELIMITER $$

DROP PROCEDURE IF EXISTS stage3_order_schema_add_column_if_missing $$
CREATE PROCEDURE stage3_order_schema_add_column_if_missing(
    IN p_table_name varchar(64),
    IN p_column_name varchar(64),
    IN p_column_definition varchar(1024)
)
BEGIN
    IF EXISTS (
        SELECT 1 FROM information_schema.tables
        WHERE table_schema = DATABASE() AND table_name = p_table_name
    ) AND NOT EXISTS (
        SELECT 1 FROM information_schema.columns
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

DROP PROCEDURE IF EXISTS stage3_order_schema_add_index_if_missing $$
CREATE PROCEDURE stage3_order_schema_add_index_if_missing(
    IN p_table_name varchar(64),
    IN p_index_name varchar(64),
    IN p_index_definition varchar(1024)
)
BEGIN
    IF EXISTS (
        SELECT 1 FROM information_schema.tables
        WHERE table_schema = DATABASE() AND table_name = p_table_name
    ) AND NOT EXISTS (
        SELECT 1 FROM information_schema.statistics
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

CALL stage3_order_schema_add_column_if_missing(
    'tb_seckill_stock_flow', 'event_lease_token',
    '`event_lease_token` varchar(64) NULL COMMENT ''Outbox/对账抢占租约令牌'''
) $$
CALL stage3_order_schema_add_column_if_missing(
    'tb_seckill_stock_flow', 'event_lease_until',
    '`event_lease_until` datetime NULL COMMENT ''Outbox/对账抢占租约到期时间'''
) $$
CALL stage3_order_schema_add_column_if_missing(
    'tb_seckill_stock_flow', 'reconcile_count',
    '`reconcile_count` int(11) NOT NULL DEFAULT 0 COMMENT ''终态失败自动补建次数'''
) $$
CALL stage3_order_schema_add_column_if_missing(
    'tb_seckill_stock_flow', 'publish_retry_count',
    '`publish_retry_count` int(11) NOT NULL DEFAULT 0 COMMENT ''MQ发布重试次数'''
) $$
CALL stage3_order_schema_add_column_if_missing(
    'tb_seckill_stock_flow', 'consume_retry_count',
    '`consume_retry_count` int(11) NOT NULL DEFAULT 0 COMMENT ''建单消费重试次数'''
) $$
CALL stage3_order_schema_add_column_if_missing(
    'tb_seckill_stock_flow', 'next_publish_time',
    '`next_publish_time` datetime NULL COMMENT ''下次允许发布时间'''
) $$
CALL stage3_order_schema_add_column_if_missing(
    'tb_seckill_stock_flow', 'last_publish_error',
    '`last_publish_error` varchar(512) NULL COMMENT ''最近一次MQ发布错误'''
) $$
CALL stage3_order_schema_add_column_if_missing(
    'tb_seckill_stock_flow', 'last_consume_error',
    '`last_consume_error` varchar(512) NULL COMMENT ''最近一次建单消费错误'''
) $$

CALL stage3_order_schema_add_index_if_missing(
    'tb_seckill_stock_flow', 'idx_outbox_scan',
    'KEY `idx_outbox_scan` (`flow_type`, `event_status`, `update_time`, `id`)'
) $$
CALL stage3_order_schema_add_index_if_missing(
    'tb_seckill_stock_flow', 'idx_outbox_publish_due',
    'KEY `idx_outbox_publish_due` (`flow_type`, `event_status`, `next_publish_time`, `id`)'
) $$
CALL stage3_order_schema_add_index_if_missing(
    'tb_seckill_stock_flow', 'idx_outbox_lease_due',
    'KEY `idx_outbox_lease_due` (`flow_type`, `event_status`, `event_lease_until`, `id`)'
) $$
CALL stage3_order_schema_add_index_if_missing(
    'tb_seckill_stock_flow', 'idx_outbox_lease_token',
    'KEY `idx_outbox_lease_token` (`event_lease_token`, `id`)'
) $$
CALL stage3_order_schema_add_index_if_missing(
    'tb_seckill_stock_flow', 'idx_order_reconcile',
    'KEY `idx_order_reconcile` (`flow_type`, `event_status`, `update_time`, `reconcile_count`, `id`)'
) $$

CREATE TABLE IF NOT EXISTS `tb_seckill_outbox_worker_lease` (
  `shard_no` int(11) NOT NULL COMMENT '库存分片编号',
  `owner_id` varchar(64) NOT NULL COMMENT '当前扫描worker',
  `lease_until` datetime NOT NULL COMMENT '分片扫描权到期时间',
  `update_time` timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (`shard_no`)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COMMENT = 'Outbox分片扫描worker租约';

CALL stage3_order_schema_add_index_if_missing(
    'tb_voucher_order', 'idx_voucher_create',
    'KEY `idx_voucher_create` (`voucher_id`, `create_time`, `id`)'
) $$
CALL stage3_order_schema_add_index_if_missing(
    'tb_voucher_order', 'idx_user_status_update',
    'KEY `idx_user_status_update` (`user_id`, `status`, `update_time`, `id`)'
) $$

DROP PROCEDURE IF EXISTS stage3_order_schema_add_column_if_missing $$
DROP PROCEDURE IF EXISTS stage3_order_schema_add_index_if_missing $$

DELIMITER ;
