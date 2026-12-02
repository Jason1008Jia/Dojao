package com.dojao.spi.function;

import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;

/**
 * 可溢写聚合函数 —— {@link AggregateFunction} 的<b>强制子接口</b>。
 *
 * <p><b>溢写是系统内建聚合的硬性标准，不是可选项</b>：{@code dojao-core} 中
 * {@code com.dojao.core.function.aggregate} 下的所有内建聚合都必须实现本接口；今后新增的
 * 系统聚合也必须实现，否则查询在需要溢写时会直接失败（而不是静默退化成「把整组状态攒在堆里」）。
 * 用户自定义聚合（Java / Python UDF）不强制 —— 它们没有溢写能力时保持旧的响亮失败。</p>
 *
 * <h3>为什么需要这个契约</h3>
 * <p>聚合状态的 Java 形态因函数而异（{@code long[]} / {@code Object[]} / 集合 / 有序对），
 * 溢写子系统过去靠 {@code functionName()} 字符串开关在 {@code AggregationHashTable} 与
 * {@code HashAggregationOperator} 里各写一遍。新增一个聚合要同步改四处开关，漏一处就得到
 * 「溢写不支持 / 状态列错位 / ClassCastException」。本接口把「状态怎么落到 Arrow 列、
 * 怎么读回、逐值流怎么摊平」收回到函数自身，溢写层只按接口多态调用。</p>
 *
 * <h3>两种溢写形态</h3>
 * <ul>
 *   <li><b>{@link SpillKind#SCALAR}</b>：每组一行，{@code [key..., 状态列...]}。
 *       函数声明状态列数 / 每列 Field / 状态单元格值（写）/ 读回状态。
 *       如 {@code count}（1 列 BIGINT）、{@code avg}（sum + cnt 两列）、
 *       {@code arg_max}（value + orderKey 两列）。</li>
 *   <li><b>逐值流</b>（{@link SpillKind#VALUES} / {@link SpillKind#VALUE_PAIRS} /
 *       {@link SpillKind#DISTINCT_VALUES}）：每组多行，{@code [key..., value(, second)]}。
 *       函数把状态摊平成值序列（{@link #spillValues}），标量流里不占列。
 *       {@code collect_list/collect_set} 是单值流，{@code collect_ordered_list} /
 *       {@code collect_map} 是双值流，{@code count_distinct} 是去重值流。</li>
 * </ul>
 *
 * <p>逐值流的具体写盘/归并策略（按 key 排序、K 路归并、相邻去重）由引擎负责；
 * 函数只回答「状态里有哪些值、按什么顺序摊平」。</p>
 *
 * @param <S> 聚合状态类型（与 {@link AggregateFunction} 一致）
 * @author jiaxin
 * @date 2026/12/02
 */
public interface AggregateSpillFunction<S> extends AggregateFunction<S> {

    /** 溢写通道形态。 */
    enum SpillKind {
        /** 每组一行：[key..., 状态列...]（count / sum / min / max / any / avg / arg_* / sum_int64）。 */
        SCALAR,
        /** 每个收集值一行：[key..., value]（collect_list / collect_set）。 */
        VALUES,
        /** 每个收集值一行：[key..., value, second]（collect_ordered_list / collect_map）。 */
        VALUE_PAIRS,
        /** 每个去重值一行：[key..., value]（count_distinct，Phase 2 按 (key, value) 有序流式去重）。 */
        DISTINCT_VALUES;

        /** 是否逐值流（非标量状态行）。 */
        public boolean isValueStream() {
            return this != SCALAR;
        }

        /** 是否 collect 逐值流（VALUES / VALUE_PAIRS）—— 对应引擎的 collect 流。 */
        public boolean isCollectStream() {
            return this == VALUES || this == VALUE_PAIRS;
        }

        /** 逐值流是否带第二个值列。 */
        public boolean hasSecondValue() {
            return this == VALUE_PAIRS;
        }
    }

    /** 溢写通道形态；内建聚合必须显式声明。 */
    SpillKind spillKind();

    /**
     * 标量流（{@link SpillKind#SCALAR}）里本聚合占的<b>状态列数</b>。
     *
     * <p>默认：SCALAR 占 1 列，逐值流占 0 列（状态走独立流）。
     * {@code avg} / {@code arg_max} / {@code arg_min} 覆盖为 2。</p>
     */
    default int spillStateColumns() {
        return spillKind() == SpillKind.SCALAR ? 1 : 0;
    }

    /**
     * 标量流第 {@code index} 列（0-based）的 Arrow 定义。{@code SCALAR} 形态必须实现。
     *
     * @param outputName      结果列名（状态列名通常为其后缀，如 {@code total_s0}）
     * @param outputType      已按输入解析的结果类型（min/max 随输入同型、sum/avg 的 DECIMAL 放宽等）
     * @param secondInputType 第二输入列类型（{@code arg_max/arg_min} 的 orderKey 列；其余为 null）
     */
    default Field spillStateField(int index, String outputName,
                                  ArrowType outputType, ArrowType secondInputType) {
        throw new UnsupportedOperationException(
                "聚合函数 [" + functionName() + "] 未实现 spillStateField()，无法溢写标量状态");
    }

    /**
     * 标量流第 {@code index} 列对应的状态单元格值（写盘时逐组调用）。
     *
     * <p>★热路径：只返回已有字段的引用，不要为每行构造数组 / 包装对象。</p>
     */
    default Object spillStateCell(S state, int index) {
        throw new UnsupportedOperationException(
                "聚合函数 [" + functionName() + "] 未实现 spillStateCell()，无法溢写标量状态");
    }

    /**
     * 从标量流回读的单元格值（{@code cells.length == spillStateColumns()}，单元格可能为 null）还原状态。
     * 实现负责把 Arrow {@code getObject} 的表示规范化回状态口径（Decimal / 整型 / 日期…）。
     */
    default S restoreSpillState(Object[] cells) {
        throw new UnsupportedOperationException(
                "聚合函数 [" + functionName() + "] 未实现 restoreSpillState()，无法回读溢写状态");
    }

    /**
     * 逐值流形态下本状态包含的<b>值行数</b>（用于建列时精确分配容量）。
     * {@code VALUES}/{@code VALUE_PAIRS}/{@code DISTINCT_VALUES} 必须实现。
     */
    default long spillValueCount(S state) {
        return 0L;
    }

    /**
     * 把状态摊平成逐值流：每个值调用一次 {@code consumer.accept(value, second)}。
     *
     * <ul>
     *   <li>{@code VALUES}：{@code second} 恒为 null；</li>
     *   <li>{@code VALUE_PAIRS}：{@code collect_ordered_list} → (value, orderKey)；
     *       {@code collect_map} → (mapKey, mapValue)，追加模式下按元素逐个摊平；</li>
     *   <li>{@code DISTINCT_VALUES}：{@code second} 恒为 null。</li>
     * </ul>
     *
     * <p>引擎负责写 key 列与排序；值按任意稳定顺序摊平即可（组内相对顺序 = 累加顺序）。</p>
     */
    default void spillValues(S state, SpillValueConsumer consumer) {
        throw new UnsupportedOperationException(
                "聚合函数 [" + functionName() + "] 未实现 spillValues()，无法溢写逐值流");
    }

    /**
     * {@code DISTINCT_VALUES} 去重值列的 Arrow 类型（按状态实际值判定）。
     * 默认 UTF-8 文本。
     */
    default ArrowType distinctValueType(S state) {
        return ArrowType.Utf8.INSTANCE;
    }

    /** 逐值流消费者：一个值一行；{@code second} 仅 {@link SpillKind#VALUE_PAIRS} 模式使用。 */
    @FunctionalInterface
    interface SpillValueConsumer {
        void accept(Object value, Object second);
    }
}
