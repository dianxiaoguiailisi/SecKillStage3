SET NAMES utf8mb4;

CREATE DATABASE IF NOT EXISTS `hmdp_snapshot`
  DEFAULT CHARACTER SET utf8mb4
  COLLATE utf8mb4_general_ci;

USE `hmdp_snapshot`;

CREATE TABLE IF NOT EXISTS `tb_seckill_bucket_snapshot` (
  `id` bigint(20) NOT NULL COMMENT '主键',
  `order_id` bigint(20) NOT NULL COMMENT '订单ID，也是库存扣减幂等键',
  `user_id` bigint(20) UNSIGNED NOT NULL COMMENT '用户ID',
  `voucher_id` bigint(20) UNSIGNED NOT NULL COMMENT '秒杀券ID',
  `shard_no` int(11) NOT NULL COMMENT '目标库存物理分片',
  `bucket_no` int(11) NOT NULL COMMENT '目标库存桶',
  `route_version` bigint(20) UNSIGNED NOT NULL DEFAULT 0 COMMENT '库存桶路由CAS版本',
  `status` tinyint(1) NOT NULL DEFAULT 0 COMMENT '0已选桶 1已扣减 2扣减失败',
  `last_error` varchar(512) NULL COMMENT '最近一次扣减失败原因',
  `create_time` timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
  `update_time` timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
  PRIMARY KEY (`id`) USING BTREE,
  UNIQUE KEY `uk_order_id` (`order_id`) USING BTREE,
  UNIQUE KEY `uk_user_voucher` (`user_id`, `voucher_id`) USING BTREE,
  KEY `idx_voucher_bucket` (`voucher_id`, `shard_no`, `bucket_no`) USING BTREE,
  KEY `idx_status_update` (`status`, `update_time`) USING BTREE
) ENGINE = InnoDB
  DEFAULT CHARSET = utf8mb4
  COLLATE = utf8mb4_general_ci
  COMMENT = '阶段三独立秒杀扣减快照表'
  ROW_FORMAT = Compact;
