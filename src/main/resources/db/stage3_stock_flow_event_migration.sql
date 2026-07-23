SET NAMES utf8mb4;

-- LEGACY：仅用于拆表前将库存流水扩展为 Outbox。
-- 当前版本请执行 stage3_split_stock_flow_outbox_migration.sql。

ALTER TABLE `tb_seckill_stock_flow`
  ADD COLUMN `event_status` tinyint(1) NOT NULL DEFAULT 0 COMMENT '建单事件状态：0待发送 1发送中 2已发送 3消费中 4成功 5失败' AFTER `flow_type`,
  ADD COLUMN `retry_count` int(11) NOT NULL DEFAULT 0 COMMENT '建单事件重试次数' AFTER `event_status`,
  ADD COLUMN `last_error` varchar(512) NULL COMMENT '最近一次建单事件失败原因' AFTER `retry_count`,
  ADD COLUMN `update_time` timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间' AFTER `create_time`,
  ADD KEY `idx_event_status_update` (`event_status`, `update_time`);
