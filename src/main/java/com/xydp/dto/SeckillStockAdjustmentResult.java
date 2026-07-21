package com.xydp.dto;

import lombok.Data;

/**
 * 阶段三库存调整结果。
 */
@Data
public class SeckillStockAdjustmentResult {

    private Boolean accepted;

    private Long adjustmentId;

    private Long voucherId;

    private Integer amount;

    private Integer shardNo;

    private Integer bucketNo;

    private Integer saleableQuantity;

    private Integer occupyQuantity;

    private Integer settingQuantity;

    private Integer displayQuantity;

    private Integer bucketStock;

    private Long bucketVersion;

    private Integer maxReducible;

    private String message;
}
