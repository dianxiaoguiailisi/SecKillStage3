SET NAMES utf8mb4;

ALTER TABLE `tb_seckill_voucher`
  ADD COLUMN `version` bigint(20) UNSIGNED NOT NULL DEFAULT 0 COMMENT '库存版本号' AFTER `stock`;

ALTER TABLE `tb_voucher_order`
  ADD UNIQUE KEY `uk_user_voucher` (`user_id`, `voucher_id`) USING BTREE;

CREATE TABLE IF NOT EXISTS `tb_seckill_stock_flow` (
  `id` bigint(20) NOT NULL COMMENT '主键',
  `order_id` bigint(20) NOT NULL COMMENT '订单id',
  `voucher_id` bigint(20) UNSIGNED NOT NULL COMMENT '秒杀券id',
  `user_id` bigint(20) UNSIGNED NOT NULL COMMENT '用户id',
  `change_quantity` int(11) NOT NULL COMMENT '库存变化量，扣减为-1',
  `flow_type` tinyint(1) NOT NULL COMMENT '1扣减 2回补',
  `event_status` tinyint(1) NOT NULL DEFAULT 0 COMMENT '建单事件状态：0待发送 1发送中 2已发送 3消费中 4成功 5失败',
  `retry_count` int(11) NOT NULL DEFAULT 0 COMMENT '建单事件重试次数',
  `last_error` varchar(512) NULL COMMENT '最近一次建单事件失败原因',
  `event_lease_token` varchar(64) NULL COMMENT 'Outbox/对账抢占租约令牌',
  `event_lease_until` datetime NULL COMMENT 'Outbox/对账抢占租约到期时间',
  `reconcile_count` int(11) NOT NULL DEFAULT 0 COMMENT '终态失败自动补建次数',
  `create_time` timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
  `update_time` timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
  PRIMARY KEY (`id`) USING BTREE,
  UNIQUE KEY `uk_order_flow` (`order_id`, `flow_type`) USING BTREE,
  KEY `idx_voucher_id` (`voucher_id`) USING BTREE,
  KEY `idx_event_status_update` (`event_status`, `update_time`) USING BTREE,
  KEY `idx_outbox_scan` (`flow_type`, `event_status`, `update_time`, `id`) USING BTREE
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_general_ci COMMENT = '秒杀库存流水表' ROW_FORMAT = Compact;
