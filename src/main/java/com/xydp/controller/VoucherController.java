package com.xydp.controller;


import com.xydp.dto.Result;
import com.xydp.entity.Voucher;
import com.xydp.service.SeckillStage3StockAdjustmentService;
import com.xydp.service.SeckillStage3WarmupService;
import com.xydp.service.IVoucherService;
import org.springframework.web.bind.annotation.*;

import javax.annotation.Resource;

/**
 * 优惠券管理
 *
 * @author 虎哥
 * @since 2021-12-22
 */
@RestController
@RequestMapping("/voucher")
public class VoucherController {

    @Resource
    private IVoucherService voucherService;

    @Resource
    private SeckillStage3WarmupService seckillStage3WarmupService;

    @Resource
    private SeckillStage3StockAdjustmentService stockAdjustmentService;

    /**
     * 新增普通券
     *
     * @param voucher 优惠券信息
     * @return 优惠券id
     */
    @PostMapping
    public Result addVoucher(@RequestBody Voucher voucher) {
        voucherService.save(voucher);
        return Result.ok(voucher.getId());
    }

    /**
     * 新增秒杀券
     *
     * @param voucher 优惠券信息，包含秒杀信息
     * @return 优惠券id
     */
    @PostMapping("seckill")
    public Result addSeckillVoucher(@RequestBody Voucher voucher) {
        voucherService.addSeckillVoucher(voucher);
        return Result.ok(voucher.getId());
    }

    /**
     * 预热秒杀券：缓存、限流器和数据库连接。
     *
     * @param voucherId 秒杀券id
     * @return 预热结果
     */
    @PostMapping("seckill/{id}/warmup")
    public Result warmupSeckillVoucher(@PathVariable("id") Long voucherId) {
        if (!seckillStage3WarmupService.enabled()) {
            return Result.fail("阶段三秒杀链路未启用，请检查 seckill.sharding.enabled 配置");
        }
        return Result.ok(seckillStage3WarmupService.warmup(voucherId));
    }

    /**
     * 查询阶段三中心桶库存。
     *
     * @param voucherId 秒杀券id
     * @return 中心桶库存
     */
    @GetMapping("seckill/{id}/stock")
    public Result querySeckillStock(@PathVariable("id") Long voucherId) {
        if (!stockAdjustmentService.enabled()) {
            return Result.fail("阶段三库存调整未启用，请检查 seckill.sharding 配置");
        }
        return Result.ok(stockAdjustmentService.queryCenterStock(voucherId));
    }

    /**
     * 阶段三追加库存：先进入中心桶预占，再异步分配到分桶。
     *
     * @param voucherId 秒杀券id
     * @param amount 追加数量
     * @return 调整结果
     */
    @PostMapping("seckill/{id}/stock/increase")
    public Result increaseSeckillStock(@PathVariable("id") Long voucherId,
                                       @RequestParam("amount") Integer amount) {
        if (!stockAdjustmentService.enabled()) {
            return Result.fail("阶段三库存调整未启用，请检查 seckill.sharding 配置");
        }
        return Result.ok(stockAdjustmentService.increaseStock(voucherId, amount == null ? 0 : amount));
    }

    /**
     * 阶段三运营减少库存：固定扣指定分桶，不足时返回该分桶最大可减库存。
     *
     * @param voucherId 秒杀券id
     * @param shardNo 物理分片编号
     * @param bucketNo 分桶编号
     * @param amount 减少数量
     * @return 调整结果
     */
    @PostMapping("seckill/{id}/stock/decrease")
    public Result decreaseSeckillStock(@PathVariable("id") Long voucherId,
                                       @RequestParam("shardNo") Integer shardNo,
                                       @RequestParam("bucketNo") Integer bucketNo,
                                       @RequestParam("amount") Integer amount) {
        if (!stockAdjustmentService.enabled()) {
            return Result.fail("阶段三库存调整未启用，请检查 seckill.sharding 配置");
        }
        return Result.ok(stockAdjustmentService.decreaseBucketStock(
                voucherId,
                shardNo == null ? -1 : shardNo,
                bucketNo == null ? -1 : bucketNo,
                amount == null ? 0 : amount
        ));
    }

    /**
     * 查询店铺的优惠券列表
     *
     * @param shopId 店铺id
     * @return 优惠券列表
     */
    @GetMapping("/list/{shopId}")
    public Result queryVoucherOfShop(@PathVariable("shopId") Long shopId) {
        return voucherService.queryVoucherOfShop(shopId);
    }
}
