SET NAMES utf8mb4;
USE `hmdp`;

-- 批量租约抢占会按 event_lease_token 回查本批事件。
-- 在每个 PolarDB 库存分片执行一次；脚本可安全重复执行。
DELIMITER $$

DROP PROCEDURE IF EXISTS stage3_batch_claim_add_index_if_missing $$
CREATE PROCEDURE stage3_batch_claim_add_index_if_missing()
BEGIN
    IF EXISTS (
        SELECT 1 FROM information_schema.tables
        WHERE table_schema = DATABASE() AND table_name = 'tb_seckill_order_outbox'
    ) AND NOT EXISTS (
        SELECT 1 FROM information_schema.statistics
        WHERE table_schema = DATABASE()
          AND table_name = 'tb_seckill_order_outbox'
          AND index_name = 'idx_lease_token'
    ) THEN
        ALTER TABLE `tb_seckill_order_outbox`
            ADD KEY `idx_lease_token` (`event_lease_token`, `flow_id`);
    END IF;
END $$

CALL stage3_batch_claim_add_index_if_missing() $$
DROP PROCEDURE IF EXISTS stage3_batch_claim_add_index_if_missing $$

DELIMITER ;
