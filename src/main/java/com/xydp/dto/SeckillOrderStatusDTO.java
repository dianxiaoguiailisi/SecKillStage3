package com.xydp.dto;

import lombok.Data;

/**
 * 阶段三秒杀订单异步创建状态。
 */
@Data
public class SeckillOrderStatusDTO {

    private Long orderId;

    private Long voucherId;

    private Long userId;

    private String status;

    private String message;

    private Integer orderStatus;

    private Integer eventStatus;

    private String lastError;
}
