package com.dojao.core.operator;

import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.pojo.ArrowType;

import java.util.HashMap;
import java.util.Map;

/**
 * 聚合输入列的<b>「数据确认」类型规范化登记表</b>。
 *
 * <h3>为什么需要</h3>
 * <p>同一个聚合输入列可能在不同输入页上<b>以不同的 Arrow 类型</b>到达：分布式执行时多个
 * Worker 的生产端各自推导表达式列类型；更常见的是<b>全 NULL 页的类型只是页 schema 的猜测</b>
 * （如 {@code max(CASE ...)} 的首见页全 NULL → Float8），后续带值的页才是真实类型（Utf8 /
 * Date…）。旧实现每张聚合表按「首见页」解析结果类型、Phase 2 又按「首个溢写文件」建输出向量，
 * 两级都以「第一眼」为准 —— 异型页汇聚时字符串状态会被写进 Float8 向量
 * （{@code Double.parseDouble("en")} → NFE），毫秒时间值会被 int 截断进 DateDay
 * （年份 +2491436 这类非法值），且完全静默。</p>
 *
 * <h3>口径</h3>
 * <ul>
 *   <li><b>数据确认</b>：只有<b>带至少一个非 NULL 值</b>的页才能「确认」类型；全 NULL 页登记的是
 *       暂定类型，可被后续确认类型替换（暂定页在该列上没有数据，替换无损失）。</li>
 *   <li><b>已确认类型之间</b>仅允许无损合并：数值族加宽（整数取更宽位宽、浮点提升 DOUBLE、
 *       整数+浮点 → DOUBLE）、Decimal 同 scale 取更大精度、<b>DATE(DATE) ↔ BIGINT 按 epoch 天数
 *       互认</b>（{@code date(x)} 等表达式返回天数；BIGINT 侧的值会校验在 DATE 天数合法范围内，
 *       毫秒/微秒级时间值直接响亮失败）。</li>
 *   <li><b>其余类间冲突</b>（如 Utf8 vs Float8、DATE vs TIMESTAMP）→ {@link IllegalStateException}，
 *       信息点名列名、两种类型与 CAST 建议 —— 混用只会在溢写归并/输出阶段静默错行，宁可早失败。</li>
 * </ul>
 *
 * <p>由 {@link HashAggregationOperator} 在每页累积前观察；{@link AggregationHashTable} 通过
 * 构造注入的查询函数消费规范类型（结果列 / 溢写状态列 / 归并压缩中间文件统一以它为准）。</p>
 */
final class InputTypeCanonicalizer {

    /** DATE 天数的合法量级上界（≈ 公元 12899 年）；毫秒/微秒时间值远大于它。 */
    static final long MAX_DATE_DAYS = 4_000_000L;

    private static final ArrowType FLOAT64 =
            new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE);

    private static final class Entry {
        ArrowType type;
        /** 是否已被「含非 NULL 值」的页确认；false = 暂定（所有页在该列上全 NULL）。 */
        boolean confirmed;

        Entry(ArrowType type, boolean confirmed) {
            this.type = type;
            this.confirmed = confirmed;
        }
    }

    private final Map<String, Entry> columns = new HashMap<>();

    /** 该列的规范类型；尚未观察过 → {@code null}（调用方按原页类型处理）。 */
    synchronized ArrowType canonicalType(String column) {
        if (column == null) return null;
        Entry e = columns.get(column);
        return e == null ? null : e.type;
    }

    /**
     * 观察一页中的一列。
     *
     * @param column   列名（与聚合表按名解析的口径一致，精确匹配）
     * @param pageType 本页该列的 Arrow 类型
     * @param hasValue 本页该列是否带至少一个非 NULL 值（只有带数据的页才能确认类型）
     * @param vector   本页该列的向量（仅 DATE↔BIGINT 互认时用于校验天数范围）
     * @throws IllegalStateException 已确认类型之间出现无法无损合并的冲突
     */
    synchronized void observe(String column, ArrowType pageType, boolean hasValue, FieldVector vector) {
        if (column == null || pageType == null) return;
        Entry e = columns.get(column);
        if (e == null) {
            columns.put(column, new Entry(pageType, hasValue));
            return;
        }
        if (e.type.equals(pageType)) {
            e.confirmed |= hasValue;
            return;
        }
        if (!hasValue) return;              // 本页同样没有数据证据 → 不构成新类型
        if (!e.confirmed) {                 // 之前的暂定类型没有承载任何数据 → 直接替换
            e.type = pageType;
            e.confirmed = true;
            return;
        }
        e.type = mergeConfirmed(e.type, pageType, column, vector);
        e.confirmed = true;
    }

    /** 已确认类型 a 与 b 的合并；兼容 → 规范类型（不允许的信息损失），否则响亮失败。 */
    private static ArrowType mergeConfirmed(ArrowType a, ArrowType b, String column, FieldVector bVector) {
        if (a instanceof ArrowType.Int ia && b instanceof ArrowType.Int ib) {
            return new ArrowType.Int(Math.max(ia.getBitWidth(), ib.getBitWidth()), true);
        }
        if (a instanceof ArrowType.FloatingPoint fa && b instanceof ArrowType.FloatingPoint fb) {
            return fa.getPrecision() == fb.getPrecision() ? a : FLOAT64;
        }
        if ((a instanceof ArrowType.Int && b instanceof ArrowType.FloatingPoint)
                || (a instanceof ArrowType.FloatingPoint && b instanceof ArrowType.Int)) {
            return FLOAT64;
        }
        if (a instanceof ArrowType.Decimal da && b instanceof ArrowType.Decimal db
                && da.getScale() == db.getScale()) {
            return new ArrowType.Decimal(
                    Math.min(38, Math.max(da.getPrecision(), db.getPrecision())),
                    da.getScale(), da.getBitWidth());
        }
        // DATE ↔ BIGINT：BIGINT 按 epoch 天数解释（date(x) 等表达式返回天数），规范类型保持 DATE。
        // 先到的 INTEGER 页无法事后回溯校验，写入 DateDay 时由 setVectorValue 的量级闸门兜底。
        if (a instanceof ArrowType.Date da && da.getUnit() == org.apache.arrow.vector.types.DateUnit.DAY
                && b instanceof ArrowType.Int) {
            requireDayRange(bVector, column);
            return a;
        }
        if (b instanceof ArrowType.Date db && db.getUnit() == org.apache.arrow.vector.types.DateUnit.DAY
                && a instanceof ArrowType.Int) {
            requireDayRange(bVector, column);
            return b;
        }
        throw new IllegalStateException("聚合输入列 [" + column + "] 在不同输入页上的类型不一致：先见 "
                + describe(a) + "，后见 " + describe(b)
                + "。聚合按单一输出类型归并状态，类型混用会在溢写归并/输出时静默错行或错值；"
                + "请在 SQL 中显式 CAST 该列为统一类型（如 CAST(x AS STRING)）后重试。");
    }

    /** BIGINT 页按 epoch 天数解释时，值必须落在 DATE 的合法量级内 —— 毫秒/微秒混入必须响亮失败。 */
    private static void requireDayRange(FieldVector vector, String column) {
        if (vector == null) return;
        int n = vector.getValueCount();
        for (int r = 0; r < n; r++) {
            if (vector.isNull(r)) continue;
            Object o = vector.getObject(r);
            if (!(o instanceof Number num)) continue;
            long v = num.longValue();
            if (v > MAX_DATE_DAYS || v < -MAX_DATE_DAYS) {
                throw new IllegalStateException("聚合输入列 [" + column + "] 同时以 DATE 与 BIGINT 两种类型到达："
                        + "BIGINT 页出现值 " + v + "，超出 DATE 天数合法范围（±" + MAX_DATE_DAYS + " 天），"
                        + "疑似毫秒/微秒时间值被混入日期列。请显式 CAST 统一该列类型后重试。");
            }
        }
    }

    private static String describe(ArrowType t) {
        if (t instanceof ArrowType.Int i) {
            return switch (i.getBitWidth()) {
                case 64 -> "BIGINT";
                case 32 -> "INT";
                case 16 -> "SMALLINT";
                case 8 -> "TINYINT";
                default -> "INT" + i.getBitWidth();
            };
        }
        if (t instanceof ArrowType.FloatingPoint) return "DOUBLE";
        if (t instanceof ArrowType.Utf8) return "STRING";
        if (t instanceof ArrowType.Bool) return "BOOLEAN";
        if (t instanceof ArrowType.Date) return "DATE";
        if (t instanceof ArrowType.Timestamp) return "TIMESTAMP";
        if (t instanceof ArrowType.Decimal) return "DECIMAL";
        if (t instanceof ArrowType.Binary) return "BINARY";
        return String.valueOf(t);
    }
}
