package com.xydp.dto;

import lombok.Data;

/**
 * PolarDB RETURNING 返回的扣减后库存状态。
 */
@Data
public class StockDeductResult {

    private Integer stock;

    private Long version;
}
