SET NAMES utf8mb4;
USE `hmdp`;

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
