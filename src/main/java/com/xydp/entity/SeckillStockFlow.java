package com.xydp.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;
import lombok.EqualsAndHashCode;
import lombok.experimental.Accessors;

import java.io.Serializable;
import java.time.LocalDateTime;

/**
 * 秒杀库存流水，用于追踪每一次真实库存扣减。
 */
@Data
@EqualsAndHashCode(callSuper = false)
@Accessors(chain = true)
@TableName("tb_seckill_stock_flow")
public class SeckillStockFlow implements Serializable {

    private static final long serialVersionUID = 1L;

    @TableId(value = "id", type = IdType.INPUT)
    private Long id;

    private Long orderId;

    private Long voucherId;

    private Long userId;

    /**
     * 阶段三物理分片编号。
     */
    private Integer shardNo;

    /**
     * 阶段三库存桶编号。
     */
    private Integer bucketNo;

    /**
     * 库存变化量，扣减为 -1，回补为正数。
     */
    private Integer changeQuantity;

    /**
     * 1 扣减，2 回补，3 追加库存，4 运营减少库存。
     */
    private Integer flowType;

    /**
     * 0待发布 1发布中 2已发布 3消费中 4成功 5发布失败 6消费终态失败。
     */
    private Integer eventStatus;

    /**
     * 阶段三异步建单事件重试次数。
     */
    private Integer retryCount;

    /**
     * Outbox发布重试次数，与订单消费重试分离。
     */
    private Integer publishRetryCount;

    private Integer consumeRetryCount;

    private LocalDateTime nextPublishTime;

    private String lastPublishError;

    private String lastConsumeError;

    /**
     * 最近一次事件处理失败原因。
     */
    private String lastError;

    /**
     * Outbox/对账抢占租约令牌，防止过期worker覆盖新状态。
     */
    private String eventLeaseToken;

    private LocalDateTime eventLeaseUntil;

    /**
     * 常规重试耗尽后的自动对账补建次数。
     */
    private Integer reconcileCount;

    private LocalDateTime createTime;

    private LocalDateTime updateTime;
}
