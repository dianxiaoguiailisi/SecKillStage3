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
 * 不可变秒杀库存事实流水，用于追踪每一次真实库存变化。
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

    private LocalDateTime createTime;
}
