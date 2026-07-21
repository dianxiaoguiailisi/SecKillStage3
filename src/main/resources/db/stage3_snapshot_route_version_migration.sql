SET NAMES utf8mb4;

USE `hmdp_snapshot`;

ALTER TABLE `tb_seckill_bucket_snapshot`
  ADD COLUMN `route_version` bigint(20) UNSIGNED NOT NULL DEFAULT 0
  COMMENT '库存桶路由CAS版本'
  AFTER `bucket_no`;
