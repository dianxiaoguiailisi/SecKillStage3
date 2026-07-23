SET NAMES utf8mb4;
USE `hmdp`;

-- LEGACY：仅用于拆表前的 P0 结构。当前版本请执行
-- stage3_split_stock_flow_outbox_migration.sql，不要在拆表后重复执行本脚本。

DELIMITER $$

DROP PROCEDURE IF EXISTS stage3_p0_add_column_if_missing $$
CREATE PROCEDURE stage3_p0_add_column_if_missing(
    IN p_table_name varchar(64) CHARACTER SET utf8mb4,
    IN p_column_name varchar(64) CHARACTER SET utf8mb4,
    IN p_column_definition varchar(1024) CHARACTER SET utf8mb4
)
BEGIN
    IF EXISTS (
        SELECT 1 FROM information_schema.tables
        WHERE table_schema = DATABASE() AND table_name = p_table_name
    ) AND NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = DATABASE() AND table_name = p_table_name AND column_name = p_column_name
    ) THEN
        SET @ddl = CONCAT('ALTER TABLE `', p_table_name, '` ADD COLUMN ', p_column_definition);
        PREPARE stmt FROM @ddl;
        EXECUTE stmt;
        DEALLOCATE PREPARE stmt;
    END IF;
END $$

DROP PROCEDURE IF EXISTS stage3_p0_add_index_if_missing $$
CREATE PROCEDURE stage3_p0_add_index_if_missing(
    IN p_table_name varchar(64) CHARACTER SET utf8mb4,
    IN p_index_name varchar(64) CHARACTER SET utf8mb4,
    IN p_index_definition varchar(1024) CHARACTER SET utf8mb4
)
BEGIN
    IF EXISTS (
        SELECT 1 FROM information_schema.tables
        WHERE table_schema = DATABASE() AND table_name = p_table_name
    ) AND NOT EXISTS (
        SELECT 1 FROM information_schema.statistics
        WHERE table_schema = DATABASE() AND table_name = p_table_name AND index_name = p_index_name
    ) THEN
        SET @ddl = CONCAT('ALTER TABLE `', p_table_name, '` ADD ', p_index_definition);
        PREPARE stmt FROM @ddl;
        EXECUTE stmt;
        DEALLOCATE PREPARE stmt;
    END IF;
END $$

CALL stage3_p0_add_column_if_missing(
    'tb_seckill_stock_flow',
    'event_lease_token',
    '`event_lease_token` varchar(64) NULL COMMENT ''Outbox/对账抢占租约令牌'' AFTER `last_error`'
) $$

CALL stage3_p0_add_column_if_missing(
    'tb_seckill_stock_flow',
    'event_lease_until',
    '`event_lease_until` datetime NULL COMMENT ''Outbox/对账抢占租约到期时间'' AFTER `event_lease_token`'
) $$

CALL stage3_p0_add_column_if_missing(
    'tb_seckill_stock_flow',
    'reconcile_count',
    '`reconcile_count` int(11) NOT NULL DEFAULT 0 COMMENT ''终态失败自动补建次数'' AFTER `event_lease_until`'
) $$

CALL stage3_p0_add_index_if_missing(
    'tb_seckill_stock_flow',
    'idx_outbox_scan',
    'KEY `idx_outbox_scan` (`flow_type`, `event_status`, `update_time`, `id`)'
) $$

DROP PROCEDURE IF EXISTS stage3_p0_add_column_if_missing $$
DROP PROCEDURE IF EXISTS stage3_p0_add_index_if_missing $$

DELIMITER ;
