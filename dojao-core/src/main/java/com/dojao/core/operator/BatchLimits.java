package com.dojao.core.operator;

import com.dojao.core.config.ResourceConfig;

/**
 * 算子输出 / 拉取缓冲的<b>字节</b>上界统一口径（默认 32MB）。
 *
 * <p><b>为什么所有「攒批」都必须有字节上界</b>：只按行数（10000 / 50000 行）切批在窄表上没问题，
 * 但宽行（ES 全量 JSON、{@code collect_list} 大组）下「5 万行一批」可以是几百 MB ——
 * Arrow 向量按 2 的幂扩容，128MB 之后直接申请 256MB，瞬间打穿算子分配器
 * （线上 2026-11-23 {@code SortMergeJoin ... Unable to allocate buffer of size 268435456}）。</p>
 *
 * <p>全链路统一配置键为 {@code system.shuffle.exchange.batchBytes}（配置文件或 {@code -D} 均可，
 * 等价于底层属性 {@code -Ddojao.operator.batchBytes}）：由 {@link ResourceConfig} 静态初始化
 * 发布成该属性，本类继续按属性读取即可全算子生效。集群资源充沛时可整体调大（如 64M / 128M）
 * 以摊薄单页固定开销；宽行 / 小内存机器保持默认或调小。探针仍用显式
 * {@code -Ddojao.operator.batchBytes} 压小上界验证判别力（显式 {@code -D} 优先于配置文件）。</p>
 */
final class BatchLimits {

    /** 单批逻辑字节上界（32MB）。 */
    static final long DEFAULT_BATCH_BYTES = ResourceConfig.DEFAULT_SHUFFLE_EXCHANGE_BATCH_BYTES;

    /** 覆盖属性（字节）；与 {@code system.shuffle.exchange.batchBytes} 等价。 */
    static final String BATCH_BYTES_PROPERTY = ResourceConfig.OPERATOR_BATCH_BYTES_PROPERTY;

    private BatchLimits() {
    }

    /** 当前生效的单批字节上界（每次读取，便于测试在类加载前设置属性）。 */
    static long batchBytes() {
        return Math.max(1L, Long.getLong(BATCH_BYTES_PROPERTY, DEFAULT_BATCH_BYTES));
    }
}
