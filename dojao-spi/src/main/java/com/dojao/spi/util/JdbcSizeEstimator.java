package com.dojao.spi.util;

import com.dojao.common.config.CommonConfig;
import com.dojao.common.data.Page;
import com.dojao.spi.bean.ReadRequest;
import com.dojao.spi.service.DojaoConnector;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.function.ToLongFunction;

/**
 * <b>JDBC 系连接器的数据量估算工具</b> —— 把「元数据 → EXPLAIN + 采样 → 未知」三级降级收敛到一处，
 * 供 MySQL / PostgreSQL / ClickHouse 等 JDBC 连接器复用（它们无共享基类，各自实现 {@code DojaoConnector}）。
 *
 * <p><b>为什么需要三级降级。</b>生产上创建 catalog 的账号未必有读元数据统计的权限
 * （如 ClickHouse 账号读不到 {@code system.tables.total_rows/total_bytes}）。此时若只认元数据、
 * 拿不到就放弃，join 选型会直接退化到最保守的排序归并 —— 安全但不够准。本工具在此之上加一级
 * 「{@code EXPLAIN} 取行数 × 采样几行求平均行长」，只有这一级也失败时才返回未知。</p>
 *
 * <p>三级（{@link #estimate}）：</p>
 * <ol>
 *   <li><b>元数据真实体积</b>（{@code metaBytes > 0}）：无过滤直接返回；有过滤按
 *       {@code EXPLAIN 过滤后行数 / 整表行数} 缩放，缩不动就退回整表体积。</li>
 *   <li><b>EXPLAIN 行数 × 采样平均行长</b>：元数据拿不到时，用 {@code EXPLAIN}（含下推谓词）估行数，
 *       再 {@code LIMIT} 采样几行算平均行长（{@link #sampleAvgRowBytes}），二者相乘。</li>
 *   <li><b>未知</b>：以上都失败 → {@code (-1, -1)}，由调用方退回最保守的可溢写排序归并。</li>
 * </ol>
 *
 * <p><b>字节口径</b>：采样平均行长 = {@code Page.getSizeInBytes() / 行数}，即 Arrow
 * {@code FieldVector.getBufferSize()}（<b>已分配容量</b>）口径，与元数据体积、{@code JoinCardinality}
 * 的 {@code byteSize/rowCount} 同口径。对 power-of-2 分配有小幅<b>高估</b>，属保守方向：估大最多多走
 * 一次可溢写的排序归并，估小才可能撞内存。</p>
 *
 * @author jiaxin
 * @version 1.0
 * @date 2026/10/1
 */
public final class JdbcSizeEstimator {

    private JdbcSizeEstimator() {
    }

    /** 估算结果：{@code rowCount} / {@code byteSize}，任一为 {@code -1} 表示未知。 */
    public record Estimate(long rowCount, long byteSize) {
    }

    /**
     * 采样 {@code sampleRows} 行求<b>平均行长（字节）</b>：复制一份连接器 → 读一条
     * {@code LIMIT sampleRows} 的页 → {@code getSizeInBytes()/rowCount}。
     *
     * <p>用 {@link DojaoConnector#copy()} 保证不动调用方实例的读游标；读到的页无论成败都关闭。
     * 表为空 / 读失败 / 连接器不支持读取 → 返回 <b>{@code -1}</b>（未知）。</p>
     *
     * @param sampleRows 采样行数（建议取一个完整 batch，如 {@code CommonConfig.DEFAULT_BATCH_SIZE}，
     *                   以摊薄 Arrow power-of-2 分配带来的高估）
     */
    public static double sampleAvgRowBytes(DojaoConnector conn, String catalog, String schema,
                                           String table, int sampleRows) {
        if (conn == null || sampleRows <= 0) {
            return -1;
        }
        DojaoConnector c = conn.copy();
        try {
            Page page = c.read(ReadRequest.of(catalog, schema, table, 0, sampleRows));
            if (page == null || page.isEOF()) {
                return -1;
            }
            try {
                int n = page.getRowCount();
                return n > 0 ? (double) page.getSizeInBytes() / n : -1;
            } finally {
                page.close();
            }
        } catch (Exception e) {
            return -1;
        } finally {
            try {
                c.closeRead();
            } catch (Exception ignored) {
                // 采样是尽力而为，关闭失败不影响结果
            }
        }
    }

    /**
     * 三级降级估算数据量。
     *
     * @param conn       连接器（{@link #sampleAvgRowBytes} 采样时用 {@code copy()} 复制，不污染调用方游标）
     * @param filter     已下推的过滤谓词（连接器方言 SQL 表达式；{@code null}/空 = 无过滤 → 整表）
     * @param metaRows   连接器已取的元数据行数（{@code -1} = 未知/无权限）
     * @param metaBytes  连接器已取的元数据字节数（{@code -1} = 未知/无权限）
     * @param explainRows 方言 {@code EXPLAIN} 行数估算（入参为 filter，可空 = 整表；不得抛异常，
     *                    取不到返回 {@code -1}）；传 {@code null} 表示该连接器不支持 EXPLAIN
     * @param sampleRows 采样行数（{@code <= 0} 时跳过采样）
     * @return {@link Estimate}；完全探不到时为 {@code (-1, -1)}
     */
    public static Estimate estimate(DojaoConnector conn, String catalog, String schema, String table,
                                    String filter, long metaRows, long metaBytes,
                                    ToLongFunction<String> explainRows, int sampleRows) {
        boolean hasFilter = filter != null && !filter.isBlank();

        // ① 元数据真实体积：有过滤则按选择率缩放（需要过滤前后行数都在册，缺一退回整表）
        if (metaBytes > 0) {
            if (!hasFilter) {
                return new Estimate(metaRows, metaBytes);
            }
            long filtered = explain(filter, explainRows);
            if (metaRows > 0 && filtered > 0 && filtered != metaRows) {
                return new Estimate(filtered, (long) Math.ceil(metaBytes * (double) filtered / metaRows));
            }
            return new Estimate(metaRows, metaBytes);
        }

        // ② EXPLAIN 行数 × 采样平均行长
        long rows = explain(hasFilter ? filter : null, explainRows);
        double avg = sampleAvgRowBytes(conn, catalog, schema, table, sampleRows);
        if (rows > 0 && avg > 0) {
            return new Estimate(rows, (long) Math.ceil(rows * avg));
        }

        // ③ 未知 → 调用方退回最保守的排序归并
        return new Estimate(-1L, -1L);
    }

    /** 安全调 EXPLAIN：不支持 / 抛异常 → {@code -1}。 */
    private static long explain(String filter, ToLongFunction<String> explainRows) {
        if (explainRows == null) {
            return -1L;
        }
        try {
            return explainRows.applyAsLong(filter);
        } catch (Exception e) {
            return -1L;
        }
    }

    // ==================== 解压膨胀系数 ====================

    /**
     * 膨胀系数采样行数：取一个完整 batch。样本越大，Arrow power-of-2 容量取整带来的
     * 「每行字节」高估越被摊薄，实测比值越接近真实解压比。
     */
    public static final int EXPAND_SAMPLE_ROWS = CommonConfig.DEFAULT_BATCH_SIZE;

    /** 系数缓存的 TTL：与连接器统计缓存同量级。统计只影响算法选型，60s 内复用快照足够。 */
    private static final long EXPAND_CACHE_TTL_NANOS = TimeUnit.SECONDS.toNanos(60);
    private static final int EXPAND_CACHE_MAX_ENTRIES = 4096;
    /** 系数上限：防止异常元数据把规划彻底推向「永远排序归并」。 */
    private static final double MAX_EXPAND_RATIO = 100.0;

    /** <b>进程内静态共享</b>：Master 每次取连接器都是 {@code copy()}，实例级缓存跨查询无效。 */
    private static final ConcurrentHashMap<String, CachedExpand> EXPAND_CACHE = new ConcurrentHashMap<>();

    private record CachedExpand(long stampNanos, double ratio) {
    }

    /**
     * <b>表级解压膨胀系数</b>（实测 + 进程内缓存）。
     *
     * <p>把连接器元数据报出的<b>物理字节</b>（可能是压缩后的页 / 文件长度）换算到 join build
     * 侧真正驻留的<b>Arrow 列式字节</b>。做法是「元数据行数 × 采样平均行长 / 元数据字节」：
     * 采样走 {@link #sampleAvgRowBytes}，是解压后的 Arrow 口径，与运行期 build 侧同量纲。</p>
     *
     * <p><b>为什么按实测而不是按引擎猜</b>：同一引擎也可能因行格式（InnoDB 页压缩、
     * SQL Server page compression、PostgreSQL TOAST）产生压缩差异，硬编码「某库 = 不压缩」
     * 会漏掉这些情况。实测比值 {@code ≤ 1.0} 时按 {@code 1.0}（例如元数据字节含索引、
     * 或 Arrow 比磁盘更紧凑），绝不下调体量。</p>
     *
     * <p>该系数只影响 join 算法选型：估高最多多走一次可溢写的排序归并，估低才会运行期
     * 撞 {@code build side too large}。采样失败 / 行数或字节未知 → {@code 1.0}（保守不膨胀）。</p>
     *
     * @param cacheKey 进程内唯一键（连接器类型 + JDBC URL + catalog.schema.table）
     * @param rawStats 惰性取 {@code [rowCount, byteSize]}（{@code -1} = 未知）；缓存命中时不会调用
     * @param sampleRows 采样行数；{@code ≤ 0} 用 {@link #EXPAND_SAMPLE_ROWS}
     * @return ≥ 1.0 的乘数
     */
    public static double expandRatio(String cacheKey, DojaoConnector conn, String catalog,
                                     String schema, String table, Supplier<long[]> rawStats,
                                     int sampleRows) {
        long now = System.nanoTime();
        CachedExpand cached = EXPAND_CACHE.get(cacheKey);
        if (cached != null && now - cached.stampNanos() < EXPAND_CACHE_TTL_NANOS) {
            return cached.ratio();
        }

        double ratio = 1.0;
        long[] raw = rawStats == null ? null : rawStats.get();
        long rows = raw != null && raw.length > 0 ? raw[0] : -1L;
        long bytes = raw != null && raw.length > 1 ? raw[1] : -1L;
        if (rows > 0 && bytes > 0) {
            int n = sampleRows > 0 ? sampleRows : EXPAND_SAMPLE_ROWS;
            double avg = sampleAvgRowBytes(conn, catalog, schema, table, n);
            if (avg > 0) {
                double measured = (double) rows * avg / bytes;
                if (measured > 1.0) {
                    ratio = Math.min(MAX_EXPAND_RATIO, measured);
                }
            }
        }
        putExpand(cacheKey, now, ratio);
        return ratio;
    }

    /** 等价于 {@link #expandRatio(String, DojaoConnector, String, String, String, Supplier, int)}
     *  但使用 {@link #EXPAND_SAMPLE_ROWS}。 */
    public static double expandRatio(String cacheKey, DojaoConnector conn, String catalog,
                                     String schema, String table, Supplier<long[]> rawStats) {
        return expandRatio(cacheKey, conn, catalog, schema, table, rawStats, EXPAND_SAMPLE_ROWS);
    }

    /** 写入系数缓存；超过上限先清过期项，仍满则整体清空（只是启发式，不做精细淘汰）。 */
    private static void putExpand(String key, long now, double ratio) {
        if (EXPAND_CACHE.size() >= EXPAND_CACHE_MAX_ENTRIES) {
            EXPAND_CACHE.entrySet().removeIf(e -> now - e.getValue().stampNanos() >= EXPAND_CACHE_TTL_NANOS);
            if (EXPAND_CACHE.size() >= EXPAND_CACHE_MAX_ENTRIES) {
                EXPAND_CACHE.clear();
            }
        }
        EXPAND_CACHE.put(key, new CachedExpand(now, ratio));
    }
}
