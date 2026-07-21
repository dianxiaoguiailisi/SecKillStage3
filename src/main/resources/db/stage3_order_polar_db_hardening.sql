SET NAMES utf8mb4;

-- 阶段三订单表的 PolarDB 幂等查询与运营查询索引。
-- 本脚本可在每个库存分片重复执行，不修改订单数据。
USE `hmdp`;

DELIMITER $$

DROP PROCEDURE IF EXISTS stage3_order_add_index_if_missing $$
CREATE PROCEDURE stage3_order_add_index_if_missing(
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

CALL stage3_order_add_index_if_missing(
    'tb_voucher_order',
    'idx_voucher_create',
    'KEY `idx_voucher_create` (`voucher_id`, `create_time`, `id`)'
) $$

CALL stage3_order_add_index_if_missing(
    'tb_voucher_order',
    'idx_user_status_update',
    'KEY `idx_user_status_update` (`user_id`, `status`, `update_time`, `id`)'
) $$

DROP PROCEDURE IF EXISTS stage3_order_add_index_if_missing $$

DELIMITER ;
