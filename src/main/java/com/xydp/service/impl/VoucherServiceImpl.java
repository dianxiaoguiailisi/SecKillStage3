package com.xydp.service.impl;

import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.xydp.dto.Result;
import com.xydp.entity.Voucher;
import com.xydp.mapper.VoucherMapper;
import com.xydp.service.SeckillShardDataSourceManager;
import com.xydp.service.IVoucherService;
import org.springframework.dao.EmptyResultDataAccessException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import javax.annotation.Resource;
import java.util.List;

/**
 * <p>
 *  服务实现类
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
@Service
public class VoucherServiceImpl extends ServiceImpl<VoucherMapper, Voucher> implements IVoucherService {

    @Resource
    private SeckillShardDataSourceManager shardManager;

    @Override
    public Result queryVoucherOfShop(Long shopId) {
        // 查询优惠券信息
        List<Voucher> vouchers = getBaseMapper().queryVoucherOfShop(shopId);
        if (shardManager.shardCount() == 0) {
            return Result.ok(vouchers);
        }
        for (Voucher voucher : vouchers) {
            if (!Integer.valueOf(1).equals(voucher.getType())) {
                continue;
            }
            enrichSeckillVoucher(voucher);
        }
        // 返回结果
        return Result.ok(vouchers);
    }

    @Override
    @Transactional
    public void addSeckillVoucher(Voucher voucher) {
        // 保存优惠券
        save(voucher);
        // 秒杀中心表仍属于 PolarDB 库存集群，由分片管理器显式访问主分片。
        shardManager.shard(0).getJdbcTemplate().update(
                "INSERT INTO tb_seckill_voucher " +
                        "(voucher_id, stock, saleable_quantity, occupy_quantity, setting_quantity, " +
                        "version, begin_time, end_time) VALUES (?, ?, ?, 0, ?, 0, ?, ?)",
                voucher.getId(),
                voucher.getStock(),
                voucher.getStock(),
                voucher.getStock(),
                voucher.getBeginTime(),
                voucher.getEndTime()
        );
    }

    private void enrichSeckillVoucher(Voucher voucher) {
        try {
            shardManager.shard(0).getJdbcTemplate().queryForObject(
                    "SELECT stock, begin_time, end_time FROM tb_seckill_voucher WHERE voucher_id = ?",
                    (rs, rowNum) -> {
                        voucher.setStock(rs.getInt("stock"));
                        voucher.setBeginTime(rs.getTimestamp("begin_time").toLocalDateTime());
                        voucher.setEndTime(rs.getTimestamp("end_time").toLocalDateTime());
                        return voucher;
                    },
                    voucher.getId()
            );
        } catch (EmptyResultDataAccessException ignored) {
            // LEFT JOIN 的原有语义：普通券存在但秒杀中心记录缺失时，秒杀字段保持为空。
        }
    }
}
