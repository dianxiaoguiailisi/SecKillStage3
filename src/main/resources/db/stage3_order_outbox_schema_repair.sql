SET NAMES utf8mb4;
USE `hmdp`;

-- 当前版本的 Outbox 结构修复脚本，可在每个库存分片重复执行。
-- 从旧版“库存流水兼任 Outbox”升级时，应先执行
-- stage3_split_stock_flow_outbox_migration.sql 完成数据回填和旧字段清理。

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

CREATE TABLE IF NOT EXISTS `tb_seckill_outbox_worker_lease` (
  `shard_no` int(11) NOT NULL COMMENT '库存分片编号',
  `owner_id` varchar(64) NOT NULL COMMENT '当前扫描worker',
  `lease_until` datetime NOT NULL COMMENT '分片扫描权到期时间',
  `update_time` timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (`shard_no`)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COMMENT = 'Outbox分片扫描worker租约';

DELIMITER $$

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

CALL stage3_order_schema_add_index_if_missing(
    'tb_voucher_order', 'idx_voucher_create',
    'KEY `idx_voucher_create` (`voucher_id`, `create_time`, `id`)'
) $$
CALL stage3_order_schema_add_index_if_missing(
    'tb_voucher_order', 'idx_user_status_update',
    'KEY `idx_user_status_update` (`user_id`, `status`, `update_time`, `id`)'
) $$

DROP PROCEDURE IF EXISTS stage3_order_schema_add_index_if_missing $$

DELIMITER ;
