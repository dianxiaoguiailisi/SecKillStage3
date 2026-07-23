SET NAMES utf8mb4;
USE `hmdp`;

-- Outbox 批量认领已改用 PolarDB DBMS_TRANS.RETURNING，一次完成 UPDATE
-- 和被认领行返回，不再按 event_lease_token 二次回查。
-- event_lease_token 字段仍保留，用作发送结果回写的 fencing token；
-- 仅删除不再服务查询的 idx_lease_token，减少租约变化时的二级索引维护。
-- 在每个 PolarDB 库存分片执行一次；脚本可安全重复执行。

DELIMITER $$

DROP PROCEDURE IF EXISTS stage3_drop_returning_unused_lease_index $$
CREATE PROCEDURE stage3_drop_returning_unused_lease_index()
BEGIN
    IF EXISTS (
        SELECT 1
        FROM information_schema.statistics
        WHERE table_schema = DATABASE()
          AND table_name = 'tb_seckill_order_outbox'
          AND index_name = 'idx_lease_token'
    ) THEN
        ALTER TABLE `tb_seckill_order_outbox`
            DROP INDEX `idx_lease_token`;
    END IF;
END $$

CALL stage3_drop_returning_unused_lease_index() $$
DROP PROCEDURE IF EXISTS stage3_drop_returning_unused_lease_index $$

DELIMITER ;
