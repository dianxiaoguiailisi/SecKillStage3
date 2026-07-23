SET NAMES utf8mb4;
USE `hmdp`;

-- LEGACY：旧版批量认领在 UPDATE 后按 event_lease_token 回查，因此需要
-- idx_lease_token。当前版本已改为 PolarDB DBMS_TRANS.RETURNING 直接返回
-- 被更新的行，请勿再执行旧的加索引逻辑。
-- 已存在 idx_lease_token 时，执行 stage3_outbox_returning_claim_migration.sql 删除。
