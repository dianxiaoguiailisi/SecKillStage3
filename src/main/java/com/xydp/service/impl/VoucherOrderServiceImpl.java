package com.xydp.service.impl;

import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.xydp.dto.Result;
import com.xydp.entity.VoucherOrder;
import com.xydp.mapper.VoucherOrderMapper;
import com.xydp.service.IVoucherOrderService;
import com.xydp.service.SeckillStage3OrderService;
import com.xydp.utils.UserHolder;
import org.springframework.stereotype.Service;

import javax.annotation.Resource;

/**
 * 优惠券订单服务实现类。
 *
 * 最终秒杀运行态只走阶段三链路：Redis 预热/限流 + PolarDB 分片分桶
 * + 不可变库存流水 + 独立 Outbox + MQ 异步建单。
 */
@Service
public class VoucherOrderServiceImpl extends ServiceImpl<VoucherOrderMapper, VoucherOrder> implements IVoucherOrderService {

    @Resource
    private SeckillStage3OrderService seckillStage3OrderService;

    @Override
    public Result seckillVoucher(Long voucherId) {
        if (!seckillStage3OrderService.enabled()) {
            return Result.fail("阶段三秒杀链路未启用，请检查 seckill.sharding.enabled 配置");
        }
        Long userId = UserHolder.getUser().getId();
        return seckillStage3OrderService.seckillVoucher(voucherId, userId);
    }

    @Override
    public Result querySeckillOrderStatus(Long voucherId, Long orderId) {
        if (!seckillStage3OrderService.enabled()) {
            return Result.fail("阶段三秒杀链路未启用，请检查 seckill.sharding.enabled 配置");
        }
        Long userId = UserHolder.getUser().getId();
        return Result.ok(seckillStage3OrderService.queryOrderStatus(voucherId, userId, orderId));
    }
}
