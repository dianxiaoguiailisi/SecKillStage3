package com.xydp.dto;

import lombok.Data;

import java.io.Serializable;

/**
 * 阶段三库存流水事件投递到 RabbitMQ 的建单消息。
 */
@Data
public class SeckillStage3OrderMessage implements Serializable {

    private static final long serialVersionUID = 1L;

    private Long flowId;

    private Long orderId;

    private Long userId;

    private Long voucherId;

    private Integer stockShardNo;

    private Integer bucketNo;
}
