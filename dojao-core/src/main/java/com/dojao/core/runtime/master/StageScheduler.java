package com.dojao.core.runtime.master;

import com.dojao.core.operator.AbstractDistributedOperator;
import com.dojao.core.operator.AggregationSpec;
import com.dojao.core.operator.CaseProjection;
import com.dojao.core.operator.FragmentSpec;
import com.dojao.core.operator.GroupKeyExpression;
import com.dojao.core.operator.JoinType;
import com.dojao.core.operator.WindowFilterConfig;
import com.dojao.core.operator.WindowFunctionSpec;
import com.dojao.spi.bean.ReadRequest;
import com.dojao.spi.bean.ScanSlice;
import com.dojao.spi.service.DojaoConnector;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * 分布式算子的舞台编排 —— 把一个算子（join / 聚合 / 窗口）切分为两类片段（Producer / Consumer），
 * 生成 round-robin owner 映射（co-partitioning 不变量，见 {@link PartitionLayout}）。
 *
 * <p>输入：表信息 + key + 参与 Worker 列表；输出：
 * <ul>
 *   <li><b>owner 映射</b>：{@code owner[pid] = workers[pid % numWorkers]} —— 同一查询内所有
 *       shuffle 共用同一映射，保证同 key 的 build / probe 行落同一 Worker；</li>
 *   <li><b>Producer 片段</b>：按连接器分区规划切成 {@code parallelism} 个数据切片，
 *       切片 i 派给 {@code workers[i % numWorkers]}，每个切片一个 Producer（扫切片 → 分区 → 推送）；</li>
 *   <li><b>Consumer 片段</b>：每个 Worker 一个，own 它 round-robin 分到的桶，本地执行算子后回传 Master。</li>
 * </ul>
 *
 * <p>每个交换的 {@code numSenders} = 该侧 Producer 片段数（每个 Producer 都会对全部桶发
 * complete()），Consumer 侧据此判定"收齐全部发送方"。</p>
 *
 * @author jiaxin
 * @version 3.0
 * @date 2026/8/20
 */
public final class StageScheduler {

    /**
     * 舞台规划结果：owner 映射 + 消费者片段（先派发）+ 生产者片段（后派发）。
     *
     * @param finalConsumerCount 回传 Master 的最终 Consumer 数（Master 据此判 EOF）。<b>不能</b>用
     *                           {@code consumers.size()} 推算：多组窗口链的中间层（{@code MW*}）也在
     *                           {@code consumers} 里，但它们只把结果推进下一交换、从不上报
     *                           {@code FragmentFinished}。
     */
    public record DistributedStage(String[] ownerWorkerIds,
                                   List<FragmentSpec> consumers,
                                   List<FragmentSpec> producers,
                                   int finalConsumerCount) {
    }

    /**
     * 多 join 链舞台规划结果：全部片段已按<b>反死锁派发顺序</b>排好（消费者先、生产者后，
     * 消费者内又按 join 层逆序，生产者内 build(右) 先于 probe(左)），算子逐条派发即可。
     *
     * @param fragments          按派发顺序排列的全部片段（最终 Consumer → 中间层 → 基表 Producers）
     * @param finalConsumerCount 回传 Master 的最终 Consumer 数（= worker 数，Master 据此判 EOF）
     * @param ownerWorkerIds     round-robin owner 映射（全查询共享，co-partitioning 不变量）
     */
    public record JoinChainStage(List<FragmentSpec> fragments, int finalConsumerCount, String[] ownerWorkerIds) {
    }

    /**
     * UNION distinct 去重舞台：<b>无 Producer 片段</b> —— 发送方恒为 Master（Master 端
     * UnionAllOperator 输出按全列哈希直推 Worker）。只含每分区一个 AggregateConsumer 片段
     * （空聚合 = 全列 DISTINCT）+ 每分区的独立交换标识（Master 泵据此把桶路由到对应接收端）。
     */
    public record UnionDistinctStage(List<FragmentSpec> fragments, int finalConsumerCount,
                                     String[] ownerWorkerIds, List<String> perPartitionExchanges) {
    }

    /**
     * 通用<b>二次 shuffle 聚合尾</b>（任意分布式载体通用）：载体终端输出按分组键重哈希进聚合交换，
     * 每分区一个 {@link FragmentSpec.AggregateConsumer} 做终态聚合后回传 Master。
     *
     * @param partitionStep      交给载体终端片段（Middle* 形态）的重分区描述
     * @param terminals          每分区一个 AggregateConsumer（新终端，回传 Master）
     * @param finalConsumerCount 回传 Master 的终端片段数（全局聚合压缩后为 1）
     */
    public record AggregationTail(FragmentSpec.PartitionStep partitionStep,
                                  List<FragmentSpec> terminals, int finalConsumerCount) {
    }

    /**
     * UNION ALL 之上的窗口链舞台：<b>无 Producer 片段</b> —— 发送方恒为 Master（UnionAll 对齐
     * 单流按首组窗口键哈希直推 Worker）。只含终端 WindowConsumer（+ 可选聚合尾终端）与中间窗口层，
     * 外加 Master 泵的分区描述。
     *
     * @param consumers          按派发顺序排列的接收端片段（聚合尾终端 → 终端窗口 → 中间窗口层逆序）
     * @param pumpStep           Master 泵的重分区描述（keyColumns = 首组窗口键；exchangeIds 各桶同值）
     * @param finalConsumerCount 回传 Master 的终端片段数（Master 据此判 EOF）
     */
    public record UnionWindowStage(List<FragmentSpec> consumers, FragmentSpec.PartitionStep pumpStep,
                                   int finalConsumerCount) {
    }

    /**
     * 多 join 链的<b>一个 join 环节</b>：本层 join 的键 + 右表（build 侧）的读取描述。
     * 左表（probe 侧）来自上一层的 join 输出（第 1 层 = 首个基表 {@code firstLeftKeys}）。
     *
     * @param rightFilter 右表（build 侧）单表 WHERE 下推谓词（已去限定符，可 null）
     * @param algorithm   本层 join 算法（{@code JoinDecider} 的结论，随 JoinStep 下发 Worker）
     * @param rightColumns 右表（build 侧）<b>实际扫描的列集</b>（顺序即页内列序，已含 join 键）；
     *                    null/空 = 读全列。<b>必须与扫描用的一致</b> —— 它是本层声明的 build 侧
     *                    schema（{@code JoinStep.declaredRightFields}）与实际右表页的唯一来源，
     *                    两处不一致会让空桶兜底时分区的列数与其他分区不同（下游按首张页定宽 → 越界）。
     */
    public record JoinLink(List<String> leftKeys, List<String> rightKeys, JoinType joinType,
                           String rightCatalog, String rightSchema, String rightTable, DojaoConnector rightProbe,
                           String rightFilter, FragmentSpec.JoinAlgorithm algorithm,
                           List<String> rightColumns, List<String> leftPartitionKeys,
                           String onLeftFilter, String onRightFilter,
                           List<GroupKeyExpression> leftComputed, List<GroupKeyExpression> rightComputed,
                           List<FragmentSpec.JoinAlias> outputAliases) {
        public JoinLink {
            onLeftFilter = blankToNull(onLeftFilter);
            onRightFilter = blankToNull(onRightFilter);
            leftComputed = leftComputed == null ? List.of() : List.copyOf(leftComputed);
            rightComputed = rightComputed == null ? List.of() : List.copyOf(rightComputed);
            outputAliases = outputAliases == null ? List.of() : List.copyOf(outputAliases);
            // ON 单侧残差谓词与算法无关：HASH / SORT_MERGE 均在匹配阶段按同一语义求值
            //（HashJoinOperator / SortMergeJoinOperator），算法保持调用方结论，不再强制降级。
        }

        private static String blankToNull(String s) { return s == null || s.isBlank() ? null : s; }

        /** 无表达式键合成列（14 参；绝大多数 join）。 */
        public JoinLink(List<String> leftKeys, List<String> rightKeys, JoinType joinType,
                        String rightCatalog, String rightSchema, String rightTable, DojaoConnector rightProbe,
                        String rightFilter, FragmentSpec.JoinAlgorithm algorithm,
                        List<String> rightColumns, List<String> leftPartitionKeys,
                        String onLeftFilter, String onRightFilter) {
            this(leftKeys, rightKeys, joinType, rightCatalog, rightSchema, rightTable, rightProbe, rightFilter,
                    algorithm, rightColumns, leftPartitionKeys, onLeftFilter, onRightFilter,
                    List.of(), List.of(), List.of());
        }

        /** 未指定算法 → 哈希 join（既有行为）。 */
        public JoinLink(List<String> leftKeys, List<String> rightKeys, JoinType joinType,
                        String rightCatalog, String rightSchema, String rightTable, DojaoConnector rightProbe,
                        String rightFilter) {
            this(leftKeys, rightKeys, joinType, rightCatalog, rightSchema, rightTable, rightProbe, rightFilter,
                    FragmentSpec.JoinAlgorithm.HASH, null, null, null, null);
        }

        /** 兼容旧签名（无下推谓词）。 */
        public JoinLink(List<String> leftKeys, List<String> rightKeys, JoinType joinType,
                        String rightCatalog, String rightSchema, String rightTable, DojaoConnector rightProbe) {
            this(leftKeys, rightKeys, joinType, rightCatalog, rightSchema, rightTable, rightProbe, null,
                    FragmentSpec.JoinAlgorithm.HASH, null, null, null, null);
        }

        /** 兼容旧签名（无列裁剪）。 */
        public JoinLink(List<String> leftKeys, List<String> rightKeys, JoinType joinType,
                        String rightCatalog, String rightSchema, String rightTable, DojaoConnector rightProbe,
                        String rightFilter, FragmentSpec.JoinAlgorithm algorithm) {
            this(leftKeys, rightKeys, joinType, rightCatalog, rightSchema, rightTable, rightProbe, rightFilter,
                    algorithm, null, null, null, null);
        }

        /** 兼容旧签名（无 ON 残差）—— 含显式左分区键。 */
        public JoinLink(List<String> leftKeys, List<String> rightKeys, JoinType joinType,
                        String rightCatalog, String rightSchema, String rightTable, DojaoConnector rightProbe,
                        String rightFilter, FragmentSpec.JoinAlgorithm algorithm,
                        List<String> rightColumns, List<String> leftPartitionKeys) {
            this(leftKeys, rightKeys, joinType, rightCatalog, rightSchema, rightTable, rightProbe, rightFilter,
                    algorithm, rightColumns, leftPartitionKeys, null, null);
        }

        /** 兼容旧签名（无左分区键）—— 普通哈希 join 用 leftKeys 作分区键（共分区不变量）。 */
        public JoinLink(List<String> leftKeys, List<String> rightKeys, JoinType joinType,
                        String rightCatalog, String rightSchema, String rightTable, DojaoConnector rightProbe,
                        String rightFilter, FragmentSpec.JoinAlgorithm algorithm,
                        List<String> rightColumns) {
            this(leftKeys, rightKeys, joinType, rightCatalog, rightSchema, rightTable, rightProbe, rightFilter,
                    algorithm, rightColumns, null, null, null);
        }

        /** ON 单侧残差谓词的副本（其余字段不变）。 */
        public JoinLink withOnFilters(String onLeft, String onRight) {
            return new JoinLink(leftKeys, rightKeys, joinType, rightCatalog, rightSchema, rightTable, rightProbe,
                    rightFilter, algorithm, rightColumns, leftPartitionKeys, onLeft, onRight,
                    leftComputed, rightComputed, outputAliases);
        }

        /** JOIN ON 表达式键合成列：左右两侧在本地 join 之前物化的派生列。 */
        public JoinLink withKeyComputed(List<GroupKeyExpression> left, List<GroupKeyExpression> right) {
            return new JoinLink(leftKeys, rightKeys, joinType, rightCatalog, rightSchema, rightTable, rightProbe,
                    rightFilter, algorithm, rightColumns, leftPartitionKeys, onLeftFilter, onRightFilter,
                    left, right, outputAliases);
        }

        /** 本层 join 输出上追加的同名列消歧副本（Worker 在本地 join 之后套用）。 */
        public JoinLink withOutputAliases(List<FragmentSpec.JoinAlias> aliases) {
            return new JoinLink(leftKeys, rightKeys, joinType, rightCatalog, rightSchema, rightTable, rightProbe,
                    rightFilter, algorithm, rightColumns, leftPartitionKeys, onLeftFilter, onRightFilter,
                    leftComputed, rightComputed, aliases);
        }

        /**
         * 本层<b>左（probe）侧的分区键</b>。普通哈希 join 必须 = {@code leftKeys}（共分区不变量：
         * 同 join 键落同桶，build 侧也按同一键分区）。<b>交叉连接</b>（{@code joinType == CROSS}，
         * 无 join 键）时 build 侧被整份复制到全部桶，左表按任意确定函数分发都正确 ⇒ 用左表全列
         * 打散（{@code leftKeys} 为空，拿它分区会把左表全塞进 0 号桶，退化单机）。
         */
        public List<String> leftPartitionKeys() {
            return (leftPartitionKeys == null || leftPartitionKeys.isEmpty()) ? leftKeys : leftPartitionKeys;
        }
    }

    /**
     * 链上<b>一个关系的来源</b>：派生表（子查询 / CTE，展平不了的那种）。
     *
     * <p>该关系的数据流不再是「直扫基表 → 分区进本层交换」，而是
     * 「扫派生基表（列裁剪 + 内层 WHERE）→ 按分组键分区 → 每分区本地聚合（HAVING）→
     * 按本层 join 键重哈希进本层交换」的迷你流水线（{@link FragmentSpec.MiddleAggregateConsumer}
     * + 派生基表 {@link FragmentSpec.Producer}）。与两表派生 join（{@link #planDerivedJoin}）
     * 是同一套机制，只是这里把它接到多表链的某一层上。</p>
     *
     * <p>为 {@code null} 的层（{@link #planJoinChain} 的 sources 列表元素）＝ 普通基表扫描。</p>
     */
    /**
     * @param havingFilter <b>聚合型</b>：聚合后的 HAVING / 派生关系谓词（{@code MiddleAggregateConsumer}）；
     *                     <b>投影型</b>：投影后过滤（派生列物化之后、哈希分区之前，由 Producer 的
     *                     {@code filterAfterProject} 承载）—— 同一字段承载两种派生体的「派生体算完再过滤」
     */
    public record DerivedSource(DojaoConnector innerProbe, ReadRequest innerRequest,
                                List<String> innerKeys, List<AggregationSpec> aggregations,
                                List<CaseProjection> caseProjections, String havingFilter,
                                List<DerivedProjection> projections, DerivedWindow window,
                                List<String> outputColumns,
                                List<FragmentSpec.ProjectionStage> projectionStages) {

        public DerivedSource {
            outputColumns = outputColumns == null || outputColumns.isEmpty()
                    ? null : List.copyOf(outputColumns);
            projectionStages = projectionStages == null ? List.of() : List.copyOf(projectionStages);
        }

        /** 聚合型派生源（无投影列）—— 既有调用点原样可用。 */
        public DerivedSource(DojaoConnector innerProbe, ReadRequest innerRequest,
                             List<String> innerKeys, List<AggregationSpec> aggregations,
                             List<CaseProjection> caseProjections, String havingFilter) {
            this(innerProbe, innerRequest, innerKeys, aggregations, caseProjections, havingFilter,
                    null, null, null, List.of());
        }

        /** 投影型派生源（无聚合，逐行表达式投影）。 */
        public DerivedSource(DojaoConnector innerProbe, ReadRequest innerRequest,
                             List<String> innerKeys, List<AggregationSpec> aggregations,
                             List<CaseProjection> caseProjections, String havingFilter,
                             List<DerivedProjection> projections) {
            this(innerProbe, innerRequest, innerKeys, aggregations, caseProjections, havingFilter,
                    projections, null, null, List.of());
        }

        /** 窗口型派生源（无聚合、无投影列）。 */
        public DerivedSource(DojaoConnector innerProbe, ReadRequest innerRequest,
                             List<String> innerKeys, List<AggregationSpec> aggregations,
                             List<CaseProjection> caseProjections, String havingFilter,
                             List<DerivedProjection> projections, DerivedWindow window) {
            this(innerProbe, innerRequest, innerKeys, aggregations, caseProjections, havingFilter,
                    projections, window, null, List.of());
        }

        /** 投影 / 窗口型派生源 + 对外输出列（老调用点；A2 阶段链见下一个重载）。 */
        public DerivedSource(DojaoConnector innerProbe, ReadRequest innerRequest,
                             List<String> innerKeys, List<AggregationSpec> aggregations,
                             List<CaseProjection> caseProjections, String havingFilter,
                             List<DerivedProjection> projections, DerivedWindow window,
                             List<String> outputColumns) {
            this(innerProbe, innerRequest, innerKeys, aggregations, caseProjections, havingFilter,
                    projections, window, outputColumns, List.of());
        }

        /** 阶段化投影型派生源（A2：多层派生投影在 Producer 内逐段物化）。 */
        public DerivedSource(DojaoConnector innerProbe, ReadRequest innerRequest,
                             List<String> innerKeys, List<AggregationSpec> aggregations,
                             List<CaseProjection> caseProjections, String havingFilter,
                             List<FragmentSpec.ProjectionStage> projectionStages,
                             List<String> outputColumns) {
            this(innerProbe, innerRequest, innerKeys, aggregations, caseProjections, havingFilter,
                    null, null, outputColumns, projectionStages);
        }

        /** true = 投影型派生源（单层表达式投影 或 A2 多层投影阶段链）。 */
        public boolean isProjection() {
            if ((projections != null && !projections.isEmpty())
                    || (projectionStages != null && !projectionStages.isEmpty())) {
                return true;
            }
            // 纯裸列投影（逐行表达式为空，见 Planner.DerivedPlan.isProjection 同款判定）：
            // 无聚合 / 分组键 / 窗口 / CASE 派生列 ⇒ 仍是「扫基表 → 按 join 键分区直送」，
            // 必须走投影通道；掉进聚合通道会产出 0 列页（下游报「哈希分布键列不在输入页中」）。
            return window == null
                    && (innerKeys == null || innerKeys.isEmpty())
                    && (aggregations == null || aggregations.isEmpty())
                    && (caseProjections == null || caseProjections.isEmpty());
        }

        /** true = 窗口型派生源（无聚合，单窗口组窗口函数）。 */
        public boolean isWindow() {
            return window != null;
        }
    }

    /**
     * 派生源的<b>窗口体</b> —— {@code (SELECT cols, win() OVER (PARTITION BY k ORDER BY o) FROM t WHERE p)} 里的窗口段。
     *
     * <p>与聚合 / 投影型并列的第三种派生体：不做分组，按 {@code partitionBy} 哈希分区后每分区本地
     * 排序 + 逐行计算（{@link FragmentSpec.MiddleWindowConsumer}）。</p>
     *
     * @param partitionBy 窗口 PARTITION BY 列（= 派生基表分区键）
     * @param orderBy     窗口 ORDER BY 列
     * @param ascending   各 ORDER BY 列方向
     * @param functions   窗口函数（{@code outputColumn} = 派生体对外可见的窗口输出列名）
     * @param columns     窗口输出列名（按外层 SELECT 项序；仅用于校验外层引用，不决定物理页序）
     * @param preStages   窗口<b>基表投影链</b>（B：屏障之下、任意多层派生投影）：Producer 扫描后、
     *                    按 PARTITION BY 分区前逐段「过滤 → 物化」，层间零 shuffle；空 = 裸基表
     * @param producerOutputColumns 窗口前裁回基表的声明输出列（配合 preStages；null = 不裁剪）
     * @param postStages  窗口<b>之后的投影层链</b>（B：屏障之上）：MiddleWindowConsumer 在窗口输出上
     *                    逐段「过滤 → 物化」，然后裁回 {@code outputColumns} 再按 join 键重哈希
     * @param outputColumns 重哈希前裁回派生关系对外可见列（null = 不裁剪，老行为）
     */
    public record DerivedWindow(List<String> partitionBy, List<String> orderBy, List<Boolean> ascending,
                                List<WindowFunctionSpec> functions, List<String> columns,
                                List<FragmentSpec.ProjectionStage> preStages,
                                List<String> producerOutputColumns,
                                List<FragmentSpec.ProjectionStage> postStages,
                                List<String> outputColumns) {

        public DerivedWindow {
            preStages = preStages == null ? List.of() : List.copyOf(preStages);
            postStages = postStages == null ? List.of() : List.copyOf(postStages);
            producerOutputColumns = producerOutputColumns == null || producerOutputColumns.isEmpty()
                    ? null : List.copyOf(producerOutputColumns);
            outputColumns = outputColumns == null || outputColumns.isEmpty()
                    ? null : List.copyOf(outputColumns);
        }

        /** 裸基表 + 无窗口后投影层（老调用点）。 */
        public DerivedWindow(List<String> partitionBy, List<String> orderBy, List<Boolean> ascending,
                             List<WindowFunctionSpec> functions, List<String> columns) {
            this(partitionBy, orderBy, ascending, functions, columns, List.of(), null, List.of(), null);
        }
    }

    /**
     * 派生源的<b>投影列</b> —— {@code (SELECT a, b*2 AS d FROM t WHERE p)} 里 {@code b*2 → d} 这一项。
     *
     * <p>与聚合型派生源（{@code innerKeys + aggregations}）并列的另一种派生体：不做分组，
     * 只在 Worker <b>Producer 侧、哈希分区之前</b>把表达式物化成派生列
     * （复用 {@link FragmentSpec.Producer#groupKeyExpressions()} + {@code ExpressionProjectOperator}），
     * 再按该层 join 键分区进交换 —— 零新算子、零新片段类型。</p>
     *
     * @param column   派生列名（派生体对外可见名 = 外层引用名）
     * @param exprText 逐行求值的 SQL 表达式文本
     * @param field    该列的 Arrow 声明类型 —— 规划期静态推断（连 {@code DerivedProjection} 的
     *                 「声明列」用途），供 build 侧空桶退回声明值时使用
     */
    public record DerivedProjection(String column, String exprText, Field field) {
    }

    private StageScheduler() {
    }

    /**
     * 右表（build 侧）<b>声明列</b> —— 随 {@code JoinStep} 下发 Worker，让每个 join 分区（哪怕
     * build 侧一个页都没收到）都能算出同一份输出 schema。详见 {@code ArrowSchemaIpc}。
     *
     * <p>连接器元数据读不到 / 无连接器（派生表右通道）→ {@code null}（不声明，Worker 退回旧行为）。
     */
    private static List<Field> rightFieldsOf(DojaoConnector probe, String catalog,
                                             String schema, String table, List<String> columns) {
        if (probe == null || table == null) {
            return null;
        }
        try {
            List<Field> fields = AbstractDistributedOperator.scanFields(probe, catalog, schema, table, columns);
            return (fields == null || fields.isEmpty()) ? null : fields;
        } catch (Throwable t) {
            return null;
        }
    }

    /**
     * {@link JoinLink} 右表声明列的便捷取法（列集取该层的 {@code rightColumns}），并在末尾追加
     * 本层 ON 表达式键的合成列声明（Worker 侧生产者把它们追加到右页末尾）。
     */
    private static List<Field> rightFieldsOf(JoinLink link) {
        return AbstractDistributedOperator.appendJoinKeyComputed(
                rightFieldsOf(link.rightProbe(), link.rightCatalog(), link.rightSchema(), link.rightTable(),
                        link.rightColumns()), link.rightComputed());
    }

    /**
     * 多 join 链第 {@code layer} 层（1 起）probe（左）侧的<b>声明列</b> = T0..T(layer-1) 的 join 输出列。
     *
     * <p>与 Worker 侧 join 算子的输出拼法保持一致：左列 + 右列；{@code INNER} 且哈希类 join
     * （HASH / BROADCAST，见 {@code HashJoinOperator.ensureOutputSchema}）会剔除与左键同名的右键，
     * SortMergeJoin 不剔除。任一层的声明列取不到 → 返回 null（该层退回旧行为，不猜）。</p>
     *
     * <p>用途：RIGHT / FULL join 的某分区左表一页未收时，输出「右行 + 左列全 NULL」的孤儿行
     * 需要左列类型（详见 {@code SortMergeJoinOperator#requireSchema} / {@code HashJoinOperator}）。</p>
     */
    private static List<Field> leftFieldsForChain(int layer, String firstCatalog, String firstSchema,
                                                  String firstTable, List<String> firstColumns,
                                                  DojaoConnector firstProbe,
                                                  List<JoinLink> links, List<DerivedSource> sources) {
        DerivedSource ds0 = sourceAt(sources, 0);
        List<Field> first = ds0 != null ? derivedFields(ds0)
                : rightFieldsOf(firstProbe, firstCatalog, firstSchema, firstTable, firstColumns);
        if (first == null) return null;
        // T0 生产者先在左页末尾物化第 1 层的 ON 表达式键
        List<Field> out = AbstractDistributedOperator.appendJoinKeyComputed(
                first, links.get(0).leftComputed());
        if (out == null) return null;
        for (int j = 1; j < layer; j++) {
            JoinLink lj = links.get(j - 1);
            DerivedSource ds = sourceAt(sources, j);
            List<Field> rightFields = ds != null ? derivedFields(ds) : rightFieldsOf(lj);
            if (rightFields == null) return null;
            boolean hashLike = lj.algorithm() == FragmentSpec.JoinAlgorithm.HASH
                    || lj.algorithm() == FragmentSpec.JoinAlgorithm.BROADCAST;
            List<Field> next = new ArrayList<>(out);
            for (Field f : rightFields) {
                if (hashLike && lj.joinType() == JoinType.INNER
                        && lj.rightKeys().contains(f.getName())
                        && lj.leftKeys().contains(f.getName())) {
                    continue;   // HashJoinOperator 对 INNER 剔除同名右键
                }
                next.add(f);
            }
            // 本层 join 之后追加的同名列消歧副本（Worker 侧 JoinStep.outputAliases 同序追加）
            next = appendAliasFields(next, lj.outputAliases());
            if (next == null) return null;
            // 本层输出是下一层的左页：下一层 join 的表达式键在重分区前物化（追加到页尾）
            next = AbstractDistributedOperator.appendJoinKeyComputed(
                    next, links.get(j).leftComputed());
            if (next == null) return null;
            out = next;
        }
        return out;
    }

    /**
     * 把本层 join 输出的消歧副本追加到声明字段：按「源列名 + 出现序号」定位同类型字段并改名。
     * 找不到（声明列不全 / 类型未知）→ 返回 null，让调用方退回不声明（不猜）。
     */
    private static List<Field> appendAliasFields(List<Field> base,
                                                 List<FragmentSpec.JoinAlias> aliases) {
        if (base == null || aliases == null || aliases.isEmpty()) return base;
        List<Field> out = new ArrayList<>(base);
        for (FragmentSpec.JoinAlias a : aliases) {
            Field src = fieldByNameOccurrence(out, a.sourceName(), a.occurrence());
            if (src == null) return null;
            out.add(new Field(a.aliasName(), src.getFieldType(), src.getChildren()));
        }
        return out;
    }

    /** 取第 {@code occurrence} 个大小写不敏感同名段；不存在返回 null。 */
    private static Field fieldByNameOccurrence(List<Field> fields, String name, int occurrence) {
        int seen = 0;
        for (Field f : fields) {
            if (f.getName().equalsIgnoreCase(name)) {
                if (++seen == occurrence) return f;
            }
        }
        return null;
    }

    /**
     * 基表扫描请求：{@code columns} 非空即做列裁剪（顺序即输出列序），null/空 = 读全列。
     *
     * <p><b>为什么列裁剪必须从规划期就带上</b>：join 片段里的扫描请求由本类构造，而非单表扫描路径
     * （{@code DistributedScanOperator} 自带 {@code baseRequest}）。此前 join 两侧一律
     * {@code ReadRequest.of(catalog, schema, table)} ⇒ 连接器读<b>全部列</b>（Hive 宽表 23 列时
     * 实测 37ms/万行 vs 投影后的 3.6ms/万行，10× I/O 白烧），且与 {@code outputFields()} 用全列
     * 复算的 schema 一致 —— 不裁剪是「一致的浪费」。列集来自语法层 {@code ColumnPruning} 已经算好的
     * {@code ResolvedRelation.columns()}（join 键必在其中，故无需再去重/补齐键列）。</p>
     */
    private static ReadRequest readRequest(DojaoConnector probe, String catalog, String schema,
                                           String table, List<String> columns) {
        ReadRequest base = ReadRequest.of(catalog, schema, table);
        return (probe == null || columns == null || columns.isEmpty())
                ? base : probe.pruneColumns(base, columns);
    }

    /**
     * 派生表一侧（{@code MiddleAggregateConsumer} 输出流）的<b>声明列</b> = 分组键列 + 聚合结果列，
     * 拼法与 {@code DistributedDerivedJoinOperator.outputFields()} 一字不差 —— 派生流没有连接器元数据，
     * 只能这样反推；这正是「{@code users LEFT JOIN (hive 派生表)}」中 build 侧（派生流）的列来源。
     */
    private static List<Field> derivedSideFields(DojaoConnector innerProbe, ReadRequest innerRequest,
                                                 List<String> innerKeys, List<AggregationSpec> aggregations,
                                                 List<CaseProjection> caseProjections) {
        return derivedSideFields(innerProbe, innerRequest, innerKeys, aggregations, caseProjections,
                List.of(), List.of());
    }

    /**
     * 派生体声明列（含<b>两级聚合</b>）：{@code outerAggregations} 非空时，外层聚合的输入是内层
     * 聚合输出列（键 + 内层聚合结果），按其反推外层结果的静态类型。
     */
    private static List<Field> derivedSideFields(DojaoConnector innerProbe, ReadRequest innerRequest,
                                                 List<String> innerKeys, List<AggregationSpec> aggregations,
                                                 List<CaseProjection> caseProjections,
                                                 List<String> outerKeys, List<AggregationSpec> outerAggregations) {
        List<Field> out = new ArrayList<>();
        // 无分组键（如派生体是 select count(*) from t）→ 聚合输出只有聚合列；此处不能调 scanFields
        // （空列清单在 scanFields 里意为「整表」，会把基表全列误当分组键列拼进来）。
        if (innerKeys != null && !innerKeys.isEmpty()) {
            out.addAll(AbstractDistributedOperator.scanFields(innerProbe,
                    innerRequest.catalog(), innerRequest.schema(), innerRequest.table(), innerKeys));
        }
        List<Field> inputFields = AbstractDistributedOperator.withDerivedFields(
                AbstractDistributedOperator.scanFields(innerProbe,
                        innerRequest.catalog(), innerRequest.schema(), innerRequest.table(),
                        innerRequest.columns().orElse(null)),
                caseProjections);
        for (AggregationSpec a : aggregations) {
            out.add(AbstractDistributedOperator.aggregationOutputField(a, inputFields));
        }
        if (outerAggregations != null && !outerAggregations.isEmpty()) {
            List<Field> innerOut = new ArrayList<>(out);
            List<Field> outerOut = new ArrayList<>();
            for (String k : outerKeys) {
                Field f = fieldNamed(innerOut, k);
                if (f == null) {
                    return null;   // 类型反推失败 ⇒ 让 Worker 退回「收到页才知道」，不静默错宽
                }
                outerOut.add(f);
            }
            for (AggregationSpec a : outerAggregations) {
                outerOut.add(AbstractDistributedOperator.aggregationOutputField(a, innerOut));
            }
            out = outerOut;
        }
        return out.isEmpty() ? null : out;
    }

    /** 按名（大小写不敏感）取字段；找不到返回 null。 */
    private static Field fieldNamed(List<Field> fields, String name) {
        if (fields == null || name == null) return null;
        for (Field f : fields) {
            if (f != null && f.getName() != null && f.getName().equalsIgnoreCase(name)) {
                return f;
            }
        }
        return null;
    }

    /**
     * {@link DerivedSource} 的<b>声明列</b>（= 派生体输出页 schema：分组键列 + 聚合结果列）。
     *
     * <p>多表链里派生源占的那一层，其「右表列」不能从连接器元数据取（派生体不是表）——
     * 只能按 {@link #derivedSideFields} 反推，与派生 join 路径同源。</p>
     */
    public static List<Field> derivedFields(DerivedSource ds) {
        if (ds.isWindow()) {
            return windowSideFields(ds.innerProbe(), ds.innerRequest(), ds.window());
        }
        if (ds.projections() != null && !ds.projections().isEmpty()) {
            return projectionSideFields(ds.innerProbe(), ds.innerRequest(), ds.projections(),
                    ds.outputColumns());
        }
        if (ds.isProjection()) {
            return projectionStageSideFields(ds.innerProbe(), ds.innerRequest(),
                    ds.projectionStages(), ds.outputColumns());
        }
        return derivedSideFields(ds.innerProbe(), ds.innerRequest(), ds.innerKeys(), ds.aggregations(),
                ds.caseProjections());
    }

    /**
     * 窗口型派生源的<b>声明列</b>：页 = 基表扫描列（扫描请求列序，多层投影链时为链的声明输出列）
     * + 窗口函数结果列（{@code WindowFunctionOperator} 把窗口列<b>追加</b>在末尾）
     * + 窗口后投影层追加列 —— 声明列须与实收页逐列同名同型同序，否则 build 侧空桶退回声明值时
     * 该分区列数与其他分区不同 → 下游越界。
     *
     * <p>B（任意投影层）：{@code preStages} 是屏障下的多层派生投影（Producer 内逐段物化后裁回
     * {@code producerOutputColumns}），{@code postStages} 是窗口之上的投影层（MiddleWindowConsumer
     * 内逐段物化后裁回 {@code outputColumns}）。窗口函数输入列按<b>窗口前页面</b>解析。</p>
     */
    public static List<Field> windowSideFields(DojaoConnector innerProbe, ReadRequest innerRequest,
                                               DerivedWindow w) {
        List<Field> base;
        if (w.preStages() == null || w.preStages().isEmpty()) {
            base = AbstractDistributedOperator.scanFields(innerProbe,
                    innerRequest.catalog(), innerRequest.schema(), innerRequest.table(),
                    innerRequest.columns().orElse(null));
        } else {
            base = projectionStagePage(innerProbe, innerRequest, w.preStages(),
                    w.producerOutputColumns());
            if (base == null) {
                return null;
            }
        }
        List<Field> out = new ArrayList<>(base);
        for (WindowFunctionSpec spec : w.functions()) {
            out.add(windowResultField(spec, out));
        }
        if (w.postStages() != null) {
            for (FragmentSpec.ProjectionStage stage : w.postStages()) {
                out = applyStageFields(out, stage);
            }
        }
        if (w.outputColumns() != null) {
            out = resolveFields(out, w.outputColumns());
        }
        return out == null || out.isEmpty() ? null : out;
    }

    /**
     * 单个窗口函数结果列的 Arrow 声明类型 —— 与 {@code WindowFunctionOperator.buildOutputSchema} 同源：
     * MIN/MAX 与输入同型、SUM(整型) → BIGINT、SUM/AVG(DECIMAL) → 放宽 DECIMAL。
     */
    private static Field windowResultField(WindowFunctionSpec spec, List<Field> inputFields) {
        Field input = null;
        if (spec.inputColumn() != null) {
            for (Field f : inputFields) {
                if (f != null && f.getName().equalsIgnoreCase(spec.inputColumn())) {
                    input = f;
                    break;
                }
            }
        }
        return new Field(spec.outputColumn(), FieldType.nullable(spec.outputArrowType(input)), null);
    }

    /**
     * 阶段化投影型派生源的<b>声明列</b>（A2 多层派生投影）：页 = 扫描列 + 各阶段依次物化的派生列
     * （同名覆盖、新名追加），最后按 {@code outputColumns} 裁回。段内 Field 由规划期静态推断
     * （不可推断为 null）；任一<b>输出列</b>类型不可得 → 返回 null（Worker 退回「收到页才知道」）。
     */
    public static List<Field> projectionStageSideFields(DojaoConnector innerProbe, ReadRequest innerRequest,
                                                        List<FragmentSpec.ProjectionStage> stages,
                                                        List<String> outputColumns) {
        List<Field> page = projectionStagePage(innerProbe, innerRequest, stages, outputColumns);
        return page == null || page.isEmpty() ? null : page;
    }

    /** 扫描列 + 阶段链（+ 可选裁回）；无法声明时返回 null。 */
    private static List<Field> projectionStagePage(DojaoConnector innerProbe, ReadRequest innerRequest,
                                                   List<FragmentSpec.ProjectionStage> stages,
                                                   List<String> trim) {
        List<Field> page = new ArrayList<>(AbstractDistributedOperator.scanFields(innerProbe,
                innerRequest.catalog(), innerRequest.schema(), innerRequest.table(),
                innerRequest.columns().orElse(null)));
        if (stages != null) {
            for (FragmentSpec.ProjectionStage stage : stages) {
                page = applyStageFields(page, stage);
            }
        }
        if (trim != null) {
            page = resolveFields(page, trim);
        }
        return page;
    }

    /**
     * 页面经过一段投影后的字段布局（与 {@code ExpressionProjectOperator} 同口径：<b>同名覆盖</b>、
     * 新名追加在末尾）。表达式声明类型取规划期推断（null = 不可推断，保留占位以便列位置对齐）。
     */
    private static List<Field> applyStageFields(List<Field> page, FragmentSpec.ProjectionStage stage) {
        java.util.Set<String> shadow = new java.util.LinkedHashSet<>();
        for (GroupKeyExpression e : stage.expressions()) {
            shadow.add(e.derivedColumn().toLowerCase(java.util.Locale.ROOT));
        }
        List<Field> out = new ArrayList<>(page.size() + stage.expressions().size());
        for (Field f : page) {
            if (f == null || shadow.contains(f.getName().toLowerCase(java.util.Locale.ROOT))) {
                continue;
            }
            out.add(f);
        }
        for (int i = 0; i < stage.expressions().size(); i++) {
            Field f = stage.fields() != null && i < stage.fields().size() ? stage.fields().get(i) : null;
            out.add(f);
        }
        return out;
    }

    /** 按名（大小写不敏感、取<b>末次出现</b> = 覆盖后的列）收窄页面；任一列缺失 → null。 */
    private static List<Field> resolveFields(List<Field> page, List<String> names) {
        List<Field> out = new ArrayList<>(names.size());
        for (String name : names) {
            Field found = null;
            for (int i = page.size() - 1; i >= 0; i--) {
                Field f = page.get(i);
                if (f != null && f.getName().equalsIgnoreCase(name)) {
                    found = f;
                    break;
                }
            }
            if (found == null) {
                return null;
            }
            out.add(found);
        }
        return out;
    }

    /**
     * 投影型派生源的<b>声明列</b>。Producer 侧的顺序是：扫基表 → {@code ExpressionProjectOperator}
     * 把派生列<b>追加</b>在扫描列之后 → 按 {@code outputColumns} 裁回派生关系的声明输出列
     * （{@link FragmentSpec.Producer#outputColumns()}）。故实收页 = {@code outputColumns} 顺序
     * 对应的列，声明列必须逐列同名同型同序 —— 否则 build 侧空桶退回声明值时该分区列数与其他
     * 分区不同 → 下游越界；实际列与声明列不一致还会让下游按名解析取到错误的列。
     *
     * <p>{@code outputColumns} 为空（旧调用点 / 老计划）→ 退回「扫描列 + 派生列」的原口径。</p>
     */
    public static List<Field> projectionSideFields(DojaoConnector innerProbe, ReadRequest innerRequest,
                                                  List<DerivedProjection> projections,
                                                  List<String> outputColumns) {
        // null / 空列集 = 读全列（scanFields 自身语义）—— 与扫描页实际列序一致
        List<Field> scanCols = AbstractDistributedOperator.scanFields(innerProbe,
                innerRequest.catalog(), innerRequest.schema(), innerRequest.table(),
                innerRequest.columns().orElse(null));
        if (outputColumns == null || outputColumns.isEmpty()) {
            List<Field> out = new ArrayList<>(scanCols);
            for (DerivedProjection p : projections) {
                out.add(p.field());
            }
            return out.isEmpty() ? null : out;
        }
        List<Field> out = new ArrayList<>(outputColumns.size());
        for (String name : outputColumns) {
            Field f = null;
            for (DerivedProjection p : projections) {
                if (p.column().equalsIgnoreCase(name)) {
                    f = p.field();
                    break;
                }
            }
            if (f == null) {
                for (Field sf : scanCols) {
                    if (sf.getName().equalsIgnoreCase(name)) {
                        f = sf;
                        break;
                    }
                }
            }
            if (f == null) {
                return null;   // 类型推断不出 → 不声明（Worker 退回「收到页才知道」）
            }
            out.add(f);
        }
        return out.isEmpty() ? null : out;
    }

    /**
     * 规划一个单 join 的分布式执行舞台。
     *
     * @param queryId       所属查询（exchangeId 前缀，保证查询间隔离）
     * @param workers       参与 Worker（健康节点，非空）
     * @param numPartitions 哈希分区数（应 ≥ worker 数，保证每台至少一个桶）
     */
    public static DistributedStage plan(String queryId, List<WorkerRegistration> workers, int numPartitions,
                                        String leftCatalog, String leftSchema, String leftTable, List<String> leftKeys,
                                        String rightCatalog, String rightSchema, String rightTable, List<String> rightKeys,
                                        JoinType joinType, long memoryLimit,
                                        DojaoConnector leftProbe, DojaoConnector rightProbe,
                                        String leftFilter, String rightFilter) {
        return planJoin(queryId, workers, numPartitions,
                leftCatalog, leftSchema, leftTable, leftKeys,
                rightCatalog, rightSchema, rightTable, rightKeys,
                joinType, memoryLimit, leftProbe, rightProbe, null, leftFilter, rightFilter,
                null, null, null, FragmentSpec.JoinAlgorithm.HASH);
    }

    /** {@link #plan} 的列裁剪重载（{@code leftColumns} / {@code rightColumns} 空 = 读全列）。 */
    public static DistributedStage plan(String queryId, List<WorkerRegistration> workers, int numPartitions,
                                        String leftCatalog, String leftSchema, String leftTable, List<String> leftKeys,
                                        String rightCatalog, String rightSchema, String rightTable, List<String> rightKeys,
                                        JoinType joinType, long memoryLimit,
                                        DojaoConnector leftProbe, DojaoConnector rightProbe,
                                        String leftFilter, String rightFilter,
                                        List<String> leftColumns, List<String> rightColumns) {
        return planJoin(queryId, workers, numPartitions,
                leftCatalog, leftSchema, leftTable, leftKeys,
                rightCatalog, rightSchema, rightTable, rightKeys,
                joinType, memoryLimit, leftProbe, rightProbe, null, leftFilter, rightFilter,
                leftColumns, rightColumns, null, FragmentSpec.JoinAlgorithm.HASH);
    }

    /**
     * 规划一个 <b>join → 同 key 后续计算</b> 的链式分布式舞台（Phase 2，零二次交换）：两侧扫描 →
     * 按 join key 哈希分区 → 归属 Worker 本地 join → <b>直接在本地 join 输出上执行窗口 / 聚合</b> →
     * 回传 Master。owner 映射与同查询其他 shuffle 完全一致。
     *
     * <p>前置条件：后续计算的 key 与 join key <b>完全相同</b>（由 Planner 校验）。join 输出在
     * 归属 Worker 上已按 key 分布，故后续计算无需再交换，worker 内顺序执行即可（cowork without master）。</p>
     */
    public static DistributedStage planChainedJoin(String queryId, List<WorkerRegistration> workers, int numPartitions,
                                                   String leftCatalog, String leftSchema, String leftTable, List<String> leftKeys,
                                                   String rightCatalog, String rightSchema, String rightTable, List<String> rightKeys,
                                                   JoinType joinType, long memoryLimit,
                                                   DojaoConnector leftProbe, DojaoConnector rightProbe,
                                                   FragmentSpec.FollowUp followUp,
                                                   String leftFilter, String rightFilter) {
        return planJoin(queryId, workers, numPartitions,
                leftCatalog, leftSchema, leftTable, leftKeys,
                rightCatalog, rightSchema, rightTable, rightKeys,
                joinType, memoryLimit, leftProbe, rightProbe, followUp, leftFilter, rightFilter,
                null, null, null, FragmentSpec.JoinAlgorithm.HASH);
    }

    /** {@link #planChainedJoin} 的列裁剪重载（{@code leftColumns} / {@code rightColumns} 空 = 读全列）。 */
    public static DistributedStage planChainedJoin(String queryId, List<WorkerRegistration> workers, int numPartitions,
                                                   String leftCatalog, String leftSchema, String leftTable, List<String> leftKeys,
                                                   String rightCatalog, String rightSchema, String rightTable, List<String> rightKeys,
                                                   JoinType joinType, long memoryLimit,
                                                   DojaoConnector leftProbe, DojaoConnector rightProbe,
                                                   FragmentSpec.FollowUp followUp,
                                                   String leftFilter, String rightFilter,
                                                   List<String> leftColumns, List<String> rightColumns) {
        return planJoin(queryId, workers, numPartitions,
                leftCatalog, leftSchema, leftTable, leftKeys,
                rightCatalog, rightSchema, rightTable, rightKeys,
                joinType, memoryLimit, leftProbe, rightProbe, followUp, leftFilter, rightFilter,
                leftColumns, rightColumns, null, FragmentSpec.JoinAlgorithm.HASH);
    }

    /**
     * 同 {@link #planChainedJoin}(…, leftColumns, rightColumns) + <b>二级聚合</b>
     * （链式聚合输出上的外层全局 partial 聚合，同 Worker 零交换）。
     */
    public static DistributedStage planChainedJoin(String queryId, List<WorkerRegistration> workers, int numPartitions,
                                                   String leftCatalog, String leftSchema, String leftTable, List<String> leftKeys,
                                                   String rightCatalog, String rightSchema, String rightTable, List<String> rightKeys,
                                                   JoinType joinType, long memoryLimit,
                                                   DojaoConnector leftProbe, DojaoConnector rightProbe,
                                                   FragmentSpec.FollowUp followUp,
                                                   String leftFilter, String rightFilter,
                                                   List<String> leftColumns, List<String> rightColumns,
                                                   FragmentSpec.AggregateStep partialFollowUp) {
        return planJoin(queryId, workers, numPartitions,
                leftCatalog, leftSchema, leftTable, leftKeys,
                rightCatalog, rightSchema, rightTable, rightKeys,
                joinType, memoryLimit, leftProbe, rightProbe, followUp, leftFilter, rightFilter,
                leftColumns, rightColumns, partialFollowUp, FragmentSpec.JoinAlgorithm.HASH);
    }

    /**
     * {@link #planChainedJoin} 全参重载：携带 Master 规划期的 <b>join 算法结论</b>
     * （HASH / SORT_MERGE）。链式路径必须在 JoinStep 里透传，否则 SORT_MERGE 会被默认 HASH 覆盖，
     * Worker 侧 HashJoin 在 build 侧超预算时直接失败（线上 2026-11-23「57.25MB > 55.47MB」）。
     */
    public static DistributedStage planChainedJoin(String queryId, List<WorkerRegistration> workers, int numPartitions,
                                                   String leftCatalog, String leftSchema, String leftTable, List<String> leftKeys,
                                                   String rightCatalog, String rightSchema, String rightTable, List<String> rightKeys,
                                                   JoinType joinType, long memoryLimit,
                                                   DojaoConnector leftProbe, DojaoConnector rightProbe,
                                                   FragmentSpec.FollowUp followUp,
                                                   String leftFilter, String rightFilter,
                                                   List<String> leftColumns, List<String> rightColumns,
                                                   FragmentSpec.AggregateStep partialFollowUp,
                                                   FragmentSpec.JoinAlgorithm joinAlgorithm) {
        return planJoin(queryId, workers, numPartitions,
                leftCatalog, leftSchema, leftTable, leftKeys,
                rightCatalog, rightSchema, rightTable, rightKeys,
                joinType, memoryLimit, leftProbe, rightProbe, followUp, leftFilter, rightFilter,
                leftColumns, rightColumns, partialFollowUp, joinAlgorithm);
    }

    /**
     * 规划一个 <b>join → 多窗口分组链</b>的执行舞台（窗口分组可各自 PARTITION BY 不同）。
     *
     * <p>与 {@link #planChainedJoin} 的区别：后者要求「同 key 零交换」；本方法把多个窗口分组按
     * 「能在 Worker 上算就绝不下沉 Master」的原则串成一条链：</p>
     *
     * <pre>
     * 情况 A：首窗口键 == join 键（零交换起步）
     *   两侧扫描 ─► Partition(join 键) ─► 本地 join ─► 窗口#0（本地）
     *       ─► Partition(窗口#1 键) ─► 窗口#1（本地）─► ... ─► 末窗口回传 Master/sink
     *
     * 情况 B：首窗口键 != join 键
     *   两侧扫描 ─► Partition(join 键) ─► 本地 join ─► Partition(窗口#0 键)
     *       ─► 窗口#0（本地）─► Partition(窗口#1 键) ─► ... ─► 末窗口回传 Master/sink
     * </pre>
     *
     * <p><b>正确性</b>：每次重分区与 join 共用同一 round-robin owner 映射与分区数
     * （co-partitioning）→ 同一窗口键的行落唯一桶 → Worker 本地排序即该键完整窗口。</p>
     *
     * <p><b>派发顺序（反死锁）</b>：① 终端 WindowConsumer（注册窗口交换读端）→ ② 中间窗口层
     * 逆序（注册各自输入交换读端）→ ③ join 层（{@code ChainedJoinConsumer} / {@code MiddleJoinConsumer}）
     * → ④ 基表 Producers（build 右表先于 probe 左表）。</p>
     *
     * @param windowSteps 窗口分组（顺序即 SELECT 中首次出现顺序；每组一个 WindowStep）
     */
    public static JoinChainStage planJoinWindowChain(String queryId, List<WorkerRegistration> workers,
                                                     int numPartitions,
                                                     String leftCatalog, String leftSchema, String leftTable,
                                                     List<String> leftKeys,
                                                     String rightCatalog, String rightSchema, String rightTable,
                                                     List<String> rightKeys,
                                                     JoinType joinType, long memoryLimit,
                                                     DojaoConnector leftProbe, DojaoConnector rightProbe,
                                                     List<FragmentSpec.WindowStep> windowSteps,
                                                     String leftFilter, String rightFilter,
                                                     List<String> leftColumns, List<String> rightColumns) {
        return planJoinWindowChain(queryId, workers, numPartitions,
                leftCatalog, leftSchema, leftTable, leftKeys,
                rightCatalog, rightSchema, rightTable, rightKeys,
                joinType, memoryLimit, leftProbe, rightProbe, windowSteps,
                leftFilter, rightFilter, leftColumns, rightColumns, List.of());
    }

    /**
     * {@link #planJoinWindowChain} 的<b>外连接消歧</b>重载：{@code outputAliases} 非空时由 Worker 在本地
     * join 之后、按窗口键重分区之前复制同名列副本（等价 Master 单机 {@code ColumnAliasOperator}）。
     * 窗口键 / 值表达式引用 {@code __jk_*} 时必须有这些副本，否则 Worker 侧解析不到列。
     */
    public static JoinChainStage planJoinWindowChain(String queryId, List<WorkerRegistration> workers,
                                                     int numPartitions,
                                                     String leftCatalog, String leftSchema, String leftTable,
                                                     List<String> leftKeys,
                                                     String rightCatalog, String rightSchema, String rightTable,
                                                     List<String> rightKeys,
                                                     JoinType joinType, long memoryLimit,
                                                     DojaoConnector leftProbe, DojaoConnector rightProbe,
                                                     List<FragmentSpec.WindowStep> windowSteps,
                                                     String leftFilter, String rightFilter,
                                                     List<String> leftColumns, List<String> rightColumns,
                                                     List<FragmentSpec.JoinAlias> outputAliases) {
        return planJoinWindowChain(queryId, workers, numPartitions,
                leftCatalog, leftSchema, leftTable, leftKeys,
                rightCatalog, rightSchema, rightTable, rightKeys,
                joinType, memoryLimit, leftProbe, rightProbe, windowSteps,
                leftFilter, rightFilter, leftColumns, rightColumns, outputAliases, null);
    }

    /**
     * {@link #planJoinWindowChain} + <b>二次 shuffle 聚合尾</b>（多组窗口链之上的终态聚合留在 Worker）：
     *
     * <pre>
     *  join ─► [窗口#0 就地 / Partition] ─► … ─► 末组窗口（改为 MiddleWindowConsumer）
     *       ─► Partition(分组键) ─► 每分区 AggregateConsumer（终态聚合）─► Master
     * </pre>
     *
     * <p>窗口键 == join 键且只有一组窗口（{@code firstSameKey && k == 1}）时没有窗口消费者可改，
     * 由 {@code ChainedJoinConsumer} 挂上尾的重分区（{@code withNextPartition}）转为非终端。
     * 末组窗口输出按 GROUP BY 键重哈希 → 每个分组整组落唯一分区，{@code AggregateConsumer} 本地
     * 聚合即最终结果，Master 零合并。</p>
     *
     * @param tailAggregate 二次聚合（{@code keyColumns} = GROUP BY 键；空键 = 全局聚合压缩到单分区）；
     *                      null = 旧行为（末组窗口直接回传 Master）
     */
    public static JoinChainStage planJoinWindowChain(String queryId, List<WorkerRegistration> workers,
                                                     int numPartitions,
                                                     String leftCatalog, String leftSchema, String leftTable,
                                                     List<String> leftKeys,
                                                     String rightCatalog, String rightSchema, String rightTable,
                                                     List<String> rightKeys,
                                                     JoinType joinType, long memoryLimit,
                                                     DojaoConnector leftProbe, DojaoConnector rightProbe,
                                                     List<FragmentSpec.WindowStep> windowSteps,
                                                     String leftFilter, String rightFilter,
                                                     List<String> leftColumns, List<String> rightColumns,
                                                     List<FragmentSpec.JoinAlias> outputAliases,
                                                     FragmentSpec.AggregateStep tailAggregate) {
        return planJoinWindowChain(queryId, workers, numPartitions,
                leftCatalog, leftSchema, leftTable, leftKeys,
                rightCatalog, rightSchema, rightTable, rightKeys,
                joinType, memoryLimit, leftProbe, rightProbe, windowSteps,
                leftFilter, rightFilter, leftColumns, rightColumns, outputAliases, tailAggregate,
                null, FragmentSpec.JoinAlgorithm.HASH);
    }

    /**
     * 全参版本：额外携带 Master 规划期的 <b>join 算法结论</b>（HASH / SORT_MERGE）。
     * 与 {@code planChainedJoin} 同口径：链式窗口舞台也必须透传，否则 SORT_MERGE 被默认 HASH 覆盖。
     * {@code tailFilter} = 窗口输出行级过滤（窗口之后、聚合尾重哈希之前执行；可空）。
     */
    public static JoinChainStage planJoinWindowChain(String queryId, List<WorkerRegistration> workers,
                                                     int numPartitions,
                                                     String leftCatalog, String leftSchema, String leftTable,
                                                     List<String> leftKeys,
                                                     String rightCatalog, String rightSchema, String rightTable,
                                                     List<String> rightKeys,
                                                     JoinType joinType, long memoryLimit,
                                                     DojaoConnector leftProbe, DojaoConnector rightProbe,
                                                     List<FragmentSpec.WindowStep> windowSteps,
                                                     String leftFilter, String rightFilter,
                                                     List<String> leftColumns, List<String> rightColumns,
                                                     List<FragmentSpec.JoinAlias> outputAliases,
                                                     FragmentSpec.AggregateStep tailAggregate,
                                                     String tailFilter,
                                                     FragmentSpec.JoinAlgorithm joinAlgorithm) {
        return planJoinWindowChain(queryId, workers, numPartitions,
                leftCatalog, leftSchema, leftTable, leftKeys,
                rightCatalog, rightSchema, rightTable, rightKeys,
                joinType, memoryLimit, leftProbe, rightProbe, windowSteps,
                leftFilter, rightFilter, leftColumns, rightColumns, outputAliases,
                tailAggregate, tailFilter, joinAlgorithm, null);
    }

    /**
     * 全参版本 + <b>join 输出残余 WHERE</b>（{@code joinFilter}）：在最末层标签 join（含外连接
     * 消歧副本）之后、按首组窗口键重分区之前执行 —— 过滤后的行才进入窗口计算。可空。
     */
    public static JoinChainStage planJoinWindowChain(String queryId, List<WorkerRegistration> workers,
                                                     int numPartitions,
                                                     String leftCatalog, String leftSchema, String leftTable,
                                                     List<String> leftKeys,
                                                     String rightCatalog, String rightSchema, String rightTable,
                                                     List<String> rightKeys,
                                                     JoinType joinType, long memoryLimit,
                                                     DojaoConnector leftProbe, DojaoConnector rightProbe,
                                                     List<FragmentSpec.WindowStep> windowSteps,
                                                     String leftFilter, String rightFilter,
                                                     List<String> leftColumns, List<String> rightColumns,
                                                     List<FragmentSpec.JoinAlias> outputAliases,
                                                     FragmentSpec.AggregateStep tailAggregate,
                                                     String tailFilter,
                                                     FragmentSpec.JoinAlgorithm joinAlgorithm,
                                                     String joinFilter) {
        if (windowSteps == null || windowSteps.isEmpty()) {
            throw new IllegalArgumentException("planJoinWindowChain: windowSteps 不能为空");
        }
        PartitionLayout layout = PartitionLayout.roundRobin(workers, numPartitions);
        int n = layout.numPartitions();
        int numWorkers = workers.size();
        List<String> ownerWorkerIds = layout.ownerWorkerIdsList();

        List<ScanSlice> leftSlices = planSlices(leftProbe,
                withFilter(readRequest(leftProbe, leftCatalog, leftSchema, leftTable, leftColumns), leftFilter), n);
        List<ScanSlice> rightSlices = planSlices(rightProbe,
                withFilter(readRequest(rightProbe, rightCatalog, rightSchema, rightTable, rightColumns), rightFilter), n);

        // 1. 生产者在最后追加（build 右表先于 probe 左表，见 planJoin 的死锁说明）
        List<FragmentSpec> producers = new ArrayList<>();
        for (int i = 0; i < rightSlices.size(); i++) {
            String w = workers.get(i % numWorkers).info().workerId();
            producers.add(new FragmentSpec.Producer(fragmentId(queryId, "PR", i), w,
                    new FragmentSpec.ScanStep(rightCatalog, rightSlices.get(i)),
                    new FragmentSpec.PartitionStep(queryId + "-R", rightKeys, n, ownerWorkerIds)));
        }
        for (int i = 0; i < leftSlices.size(); i++) {
            String w = workers.get(i % numWorkers).info().workerId();
            producers.add(new FragmentSpec.Producer(fragmentId(queryId, "PL", i), w,
                    new FragmentSpec.ScanStep(leftCatalog, leftSlices.get(i)),
                    new FragmentSpec.PartitionStep(queryId + "-L", leftKeys, n, ownerWorkerIds)));
        }

        // 2. 窗口链：首组若与 join 键一致 → join 输出就地算（零交换）；否则先按首组键重分区。
        FragmentSpec.WindowStep first = windowSteps.get(0);
        boolean firstSameKey = first.partitionBy().equals(leftKeys)
                || first.partitionBy().equals(rightKeys);
        int k = windowSteps.size();
        // 窗口后置过滤只能挂在终端 MiddleWindowConsumer 上。「单组窗口且与 join 同键」的零交换
        // 捷径把尾直接挂 ChainedJoinConsumer（无过滤通道）—— 有过滤时改走常规路径，多付一次
        // 按窗口键的重分区换取过滤通道（正确优先）。
        if (firstSameKey && k == 1 && tailFilter != null) firstSameKey = false;
        // join 输出残余 WHERE 须在 join（+别名）之后、窗口之前执行 —— ChainedJoinConsumer 同样
        // 没有过滤通道，有残留谓词时改走 MiddleJoinConsumer 常规路径（多一次按窗口键的重分区）。
        if (firstSameKey && joinFilter != null && !joinFilter.isBlank()) firstSameKey = false;
        int windowStart = firstSameKey ? 1 : 0;

        // 二次 shuffle 聚合尾：末组窗口改成中间层（窗口输出按分组键重哈希），聚合终端先派发
        //（每个分组整组落唯一分区 → 该分区 AggregateConsumer 的完整聚合即最终结果）。
        AggregationTail tail = tailAggregate == null ? null
                : planAggregationTail(queryId, workers, n, tailAggregate.keyColumns(), tailAggregate,
                        "JWAGG", "JWAG", numWorkers);
        List<FragmentSpec> fragments = new ArrayList<>();
        if (tail != null) {
            fragments.addAll(tail.terminals());
        }
        if (windowStart < k) {
            // 末窗口 = 终端（每 Worker 一个，收齐后本地计算并回传 Master / 就地写）；
            // 带聚合尾时改为中间层：本地窗口输出按分组键重哈希推聚合交换（不回传 Master）。
            FragmentSpec.WindowStep last = windowSteps.get(k - 1);
            for (int w = 0; w < numWorkers; w++) {
                String workerId = workers.get(w).info().workerId();
                FragmentSpec.ExchangeInStep in = new FragmentSpec.ExchangeInStep(
                        windowExchange(queryId, k - 1), n, numWorkers, layout.ownedMask(workerId));
                fragments.add(tail == null
                        ? new FragmentSpec.WindowConsumer(fragmentId(queryId, "JWC", w), workerId, in, last)
                        : appendTailFilter(new FragmentSpec.MiddleWindowConsumer(fragmentId(queryId,
                                "JWC", w), workerId, in, last, tail.partitionStep()), tailFilter));
            }
            // 中间窗口层（逆序派发）：own 桶 → 本地窗口 → 按下一组键重哈希推下一交换
            for (int i = k - 2; i >= windowStart; i--) {
                FragmentSpec.PartitionStep next = new FragmentSpec.PartitionStep(
                        windowExchange(queryId, i + 1), windowSteps.get(i + 1).partitionBy(),
                        n, ownerWorkerIds);
                for (int w = 0; w < numWorkers; w++) {
                    String workerId = workers.get(w).info().workerId();
                    fragments.add(new FragmentSpec.MiddleWindowConsumer(
                            fragmentId(queryId, "JWM", i, w), workerId,
                            new FragmentSpec.ExchangeInStep(windowExchange(queryId, i), n, numWorkers,
                                    layout.ownedMask(workerId)),
                            windowSteps.get(i), next)
                            .withNextComputed(windowSteps.get(i + 1).computed()));
                }
            }
        }

        // 3. join 层：每 Worker 一个
        FragmentSpec.JoinStep joinStep = new FragmentSpec.JoinStep(leftKeys, rightKeys, joinType,
                memoryLimit, n, joinAlgorithm,
                rightFieldsOf(rightProbe, rightCatalog, rightSchema, rightTable, rightColumns),
                rightFieldsOf(leftProbe, leftCatalog, leftSchema, leftTable, leftColumns))
                .withOutputAliases(outputAliases);
        for (int w = 0; w < numWorkers; w++) {
            String workerId = workers.get(w).info().workerId();
            FragmentSpec.ExchangeInStep leftIn = new FragmentSpec.ExchangeInStep(
                    queryId + "-L", n, leftSlices.size(), layout.ownedMask(workerId));
            FragmentSpec.ExchangeInStep rightIn = new FragmentSpec.ExchangeInStep(
                    queryId + "-R", n, rightSlices.size(), layout.ownedMask(workerId));
            if (firstSameKey) {
                FragmentSpec.ChainedJoinConsumer cj = new FragmentSpec.ChainedJoinConsumer(
                        fragmentId(queryId, "JCC", w), workerId, leftIn, rightIn, joinStep, first);
                if (k > 1) {
                    // 窗口#0 就地算完后按窗口#1 键重分区（non-terminal，不回传 Master）
                    cj = cj.withNextPartition(new FragmentSpec.PartitionStep(
                            windowExchange(queryId, 1), windowSteps.get(1).partitionBy(),
                            n, ownerWorkerIds), windowSteps.get(1).computed());
                } else if (tail != null) {
                    // 只有一组窗口且与 join 同键：就地窗口输出按分组键重哈希推聚合尾
                    //（non-terminal，不回传 Master）。
                    cj = cj.withNextPartition(tail.partitionStep(), List.of());
                }
                fragments.add(cj);
            } else {
                // join 输出按首窗口键重分区 → 进入窗口链第一层
                FragmentSpec.MiddleJoinConsumer mjc = new FragmentSpec.MiddleJoinConsumer(
                        fragmentId(queryId, "JMC", w), workerId, leftIn, rightIn, joinStep,
                        new FragmentSpec.PartitionStep(windowExchange(queryId, 0),
                                first.partitionBy(), n, ownerWorkerIds))
                        .withNextComputed(first.computed());
                if (joinFilter != null && !joinFilter.isBlank()) {
                    // join（含外连接别名）之后、重分区之前逐行过滤（窗口看到的即过滤后的行）
                    mjc = mjc.withFilterAfterJoin(joinFilter);
                }
                fragments.add(mjc);
            }
        }

        fragments.addAll(producers);
        // 回传 Master 的 terminal consumer 数 = Worker 数（末窗口）；
        // 带聚合尾时 = 聚合终端数（窗口终端 / ChainedJoinConsumer 已改为非终端，不回传）。
        return new JoinChainStage(fragments, tail == null ? numWorkers : tail.finalConsumerCount(),
                layout.ownerWorkerIds());
    }

    /** 窗口链第 i 段交换名（join→窗口 / 窗口→窗口）。 */
    private static String windowExchange(String queryId, int i) {
        return queryId + "-JW" + i;
    }

    /**
     * join 舞台核心：Producer 完全相同；Consumer 在无 followUp 时为普通 join，有 followUp 时为
     * {@link FragmentSpec.ChainedJoinConsumer}（join 输出 → 本地窗口 / 聚合）。
     */
    private static DistributedStage planJoin(String queryId, List<WorkerRegistration> workers, int numPartitions,
                                             String leftCatalog, String leftSchema, String leftTable, List<String> leftKeys,
                                             String rightCatalog, String rightSchema, String rightTable, List<String> rightKeys,
                                             JoinType joinType, long memoryLimit,
                                             DojaoConnector leftProbe, DojaoConnector rightProbe,
                                             FragmentSpec.FollowUp followUp,
                                             String leftFilter, String rightFilter,
                                             List<String> leftColumns, List<String> rightColumns,
                                             FragmentSpec.AggregateStep partialFollowUp,
                                             FragmentSpec.JoinAlgorithm joinAlgorithm) {
        // 1. round-robin owner 映射 —— co-partitioning 不变量：两侧必须完全一致
        PartitionLayout layout = PartitionLayout.roundRobin(workers, numPartitions);
        int n = layout.numPartitions();

        String leftExchange = queryId + "-L";
        String rightExchange = queryId + "-R";

        // 2. 数据切片（分区策略完全委托连接器；空 → 单切片整表）。
        //    单表 WHERE 谓词已下推进 ReadRequest → 分区切片 / Worker 侧 SQL 均带过滤（数据量骤减）。
        //    列裁剪同理推进到扫描请求 → 连接器只读被引用的列（Hive 宽表 23 列 → 少数列，I/O 骤减）。
        List<ScanSlice> leftSlices = planSlices(leftProbe,
                withFilter(readRequest(leftProbe, leftCatalog, leftSchema, leftTable, leftColumns), leftFilter), n);
        List<ScanSlice> rightSlices = planSlices(rightProbe,
                withFilter(readRequest(rightProbe, rightCatalog, rightSchema, rightTable, rightColumns), rightFilter), n);

        // 3. Producer：切片 i → workers[i % numWorkers]（每切片一个 Producer，独立扫 + 分区 + 推送）。
        //    派发顺序【右表（build 侧）先、左表（probe 侧）后】：HashJoin 每分区先 build 右表（消费
        //    右表 reader 到分区结束）才 probe 左表。若左 Producer 先派发并占满 Worker 任务池槽位，它会
        //    把左表数据塞进尚未被消费的有界 reader 队列而阻塞在满队列上、占住槽位不放 —— 右（build 侧）
        //    Producer 因此永远拿不到槽 → 右表 reader 收不齐 complete → build 永不结束 → 死锁。
        //    右 Producer 先跑完（join 在 buildSide 恒消费右表，必然排空）→ build 完成后 join 转
        //    probeSide 消费左表，左 Producer 流式灌入、队列始终被消费 → 无死锁（与 build-then-probe 执行序对齐）。
        List<FragmentSpec> producers = new ArrayList<>();
        for (int i = 0; i < rightSlices.size(); i++) {
            String w = workers.get(i % workers.size()).info().workerId();
            producers.add(new FragmentSpec.Producer(fragmentId(queryId, "PR", i), w,
                    new FragmentSpec.ScanStep(rightCatalog, rightSlices.get(i)),
                    new FragmentSpec.PartitionStep(rightExchange, rightKeys, n,
                            layout.ownerWorkerIdsList())));
        }
        for (int i = 0; i < leftSlices.size(); i++) {
            String w = workers.get(i % workers.size()).info().workerId();
            producers.add(new FragmentSpec.Producer(fragmentId(queryId, "PL", i), w,
                    new FragmentSpec.ScanStep(leftCatalog, leftSlices.get(i)),
                    new FragmentSpec.PartitionStep(leftExchange, leftKeys, n,
                            layout.ownerWorkerIdsList())));
        }

        // 4. Consumer：每个 Worker 一个，own 它的桶，两侧数据本地 join（有 followUp 时链式执行后续计算）
        int numLeftSenders = leftSlices.size();
        int numRightSenders = rightSlices.size();
        List<FragmentSpec> consumers = new ArrayList<>();
        for (int w = 0; w < workers.size(); w++) {
            String workerId = workers.get(w).info().workerId();
            FragmentSpec.ExchangeInStep leftIn = new FragmentSpec.ExchangeInStep(
                    leftExchange, n, numLeftSenders, layout.ownedMask(workerId));
            FragmentSpec.ExchangeInStep rightIn = new FragmentSpec.ExchangeInStep(
                    rightExchange, n, numRightSenders, layout.ownedMask(workerId));
            FragmentSpec.JoinStep joinStep = new FragmentSpec.JoinStep(leftKeys, rightKeys, joinType,
                    memoryLimit, n, joinAlgorithm,
                    rightFieldsOf(rightProbe, rightCatalog, rightSchema, rightTable, rightColumns),
                    rightFieldsOf(leftProbe, leftCatalog, leftSchema, leftTable, leftColumns));
            if (followUp == null) {
                consumers.add(new FragmentSpec.Consumer(fragmentId(queryId, "C", w), workerId,
                        leftIn, rightIn, joinStep));
            } else {
                FragmentSpec.ChainedJoinConsumer cj = new FragmentSpec.ChainedJoinConsumer(
                        fragmentId(queryId, "CC", w), workerId, leftIn, rightIn, joinStep, followUp);
                if (partialFollowUp != null) cj = cj.withPartialFollowUp(partialFollowUp);
                consumers.add(cj);
            }
        }

        // 每个 ChainedJoinConsumer 都是终端（本地 join + 后续计算后回传），全部上报 FragmentFinished。
        return new DistributedStage(layout.ownerWorkerIds(), consumers, producers, consumers.size());
    }

    /**
     * 规划一个<b>广播 join</b>（{@code JoinDecider} 判定「右表够小、左表够大、INNER/LEFT」时）——
     * 右表（build 侧）整份复制到<b>每台</b> Worker，左表（probe 侧）切片就地不动，<b>省掉大表的 shuffle</b>。
     *
     * <p><b>为什么不需要新算子</b>：广播由「分区方式」而非算子形态实现 —— 把 {@code numPartitions}
     * 取成 <b>Worker 数 w</b>（而非默认分区数 n），round-robin owner 映射下每台恰好 own 一个桶：</p>
     * <pre>
     *   build 侧（右表）: REPLICATE —— 整页复制到全部 w 个桶 ⇒ 每台拿到<b>完整一份</b>右表
     *   probe 侧（左表）: FIXED     —— 切片 i 固定发往桶 (i % w) = 本机槽位 ⇒ <b>零跨机</b>
     *   Worker i: 左桶 = 本机左切片，右桶 = 完整右表 → 原 HashJoinOperator 直接可用
     * </pre>
     *
     * <p>内存：{@code JoinStep.memoryLimit} 按 {@code w × U} 下发 —— HashJoinOperator 内部除以
     * {@code numPartitions}(=w) 得每分区预算 {@code U}，正是 {@code JoinDecider} 判定 build 侧装得下的口径。</p>
     *
     * <p><b>派发顺序（反死锁）</b>：build（右）先于 probe（左）—— 与 {@link #planJoin} 同理，
     * HashJoin 每分区必须先 build 完右表再 probe 左表，右表 Producer 先跑完才能排空右 reader。</p>
     *
     * <p><b>限制</b>：只用于单 join（多 join 链的中间层依赖「按 join 键哈希」的 co-partitioning）；
     * 只用于 INNER / LEFT（RIGHT / FULL 复制 build 侧会重复输出「无匹配的 build 行」，见
     * {@code JoinDecider.broadcastSafe}）；派生表 join / join→聚合 暂不走广播。</p>
     */
    private static JoinChainStage planBroadcastJoin(String queryId, List<WorkerRegistration> workers,
                                                    String leftCatalog, String leftSchema, String leftTable,
                                                    List<String> leftKeys, DojaoConnector leftProbe, String leftFilter,
                                                    JoinLink link, long memoryLimit, List<String> leftColumns) {
        // ★ numPartitions = Worker 数（不是默认分区数）：每台恰好 own 一个桶，右桶 = 完整右表
        PartitionLayout layout = PartitionLayout.roundRobin(workers, workers.size());
        int w = layout.numPartitions();
        List<String> ownerWorkerIds = layout.ownerWorkerIdsList();

        String leftExchange = queryId + "-BL";
        String rightExchange = queryId + "-BR";

        List<ScanSlice> leftSlices = planSlices(leftProbe,
                withFilter(readRequest(leftProbe, leftCatalog, leftSchema, leftTable, leftColumns), leftFilter), w);
        List<ScanSlice> rightSlices = planSlices(link.rightProbe(),
                withFilter(readRequest(link.rightProbe(), link.rightCatalog(), link.rightSchema(),
                        link.rightTable(), link.rightColumns()), link.rightFilter()), w);

        // 1. Producer：build（右表，REPLICATE）先派发，probe（左表，FIXED）后派发
        List<FragmentSpec> producers = new ArrayList<>();
        for (int i = 0; i < rightSlices.size(); i++) {
            String wid = workers.get(i % workers.size()).info().workerId();
            producers.add(new FragmentSpec.Producer(fragmentId(queryId, "BR", i), wid,
                    new FragmentSpec.ScanStep(link.rightCatalog(), rightSlices.get(i)),
                    FragmentSpec.PartitionStep.broadcast(rightExchange, link.rightKeys(), w, ownerWorkerIds,
                            FragmentSpec.Distribution.REPLICATE, 0),
                    link.rightComputed()));
        }
        for (int i = 0; i < leftSlices.size(); i++) {
            int bucket = i % workers.size();   // 本生产者所在 Worker 的槽位 = 目标桶（零跨机）
            String wid = workers.get(bucket).info().workerId();
            producers.add(new FragmentSpec.Producer(fragmentId(queryId, "BL", i), wid,
                    new FragmentSpec.ScanStep(leftCatalog, leftSlices.get(i)),
                    FragmentSpec.PartitionStep.broadcast(leftExchange, leftKeys, w, ownerWorkerIds,
                            FragmentSpec.Distribution.FIXED, bucket),
                    link.leftComputed()));
        }

        // 2. Consumer：每台一个，own 自己那一个桶；两侧 numPartitions 都是 w
        //    memoryLimit × w —— HashJoinOperator 内部 /numPartitions 后每分区预算回到 U
        long fragmentMemory = memoryLimit * w;
        List<FragmentSpec> consumers = new ArrayList<>();
        for (int i = 0; i < w; i++) {
            String wid = workers.get(i).info().workerId();
            FragmentSpec.ExchangeInStep leftIn = new FragmentSpec.ExchangeInStep(
                    leftExchange, w, leftSlices.size(), layout.ownedMask(wid));
            FragmentSpec.ExchangeInStep rightIn = new FragmentSpec.ExchangeInStep(
                    rightExchange, w, rightSlices.size(), layout.ownedMask(wid));
            consumers.add(new FragmentSpec.Consumer(fragmentId(queryId, "BC", i), wid, leftIn, rightIn,
                    new FragmentSpec.JoinStep(leftKeys, link.rightKeys(), link.joinType(),
                            fragmentMemory, w, FragmentSpec.JoinAlgorithm.BROADCAST, rightFieldsOf(link),
                            AbstractDistributedOperator.appendJoinKeyComputed(
                                    rightFieldsOf(leftProbe, leftCatalog, leftSchema, leftTable, leftColumns),
                                    link.leftComputed()))
                            .withOnFilters(link.onLeftFilter(), link.onRightFilter())));
        }

        System.err.printf("[StageScheduler] 广播 join：右表(%s.%s.%s) 复制到 %d 台，左表就地不 shuffle%n",
                link.rightCatalog(), link.rightSchema(), link.rightTable(), w);
        // 派发顺序（反死锁）：消费者先（注册交换读端）→ 生产者（build 右先、probe 左后）
        List<FragmentSpec> fragments = new ArrayList<>(consumers.size() + producers.size());
        fragments.addAll(consumers);
        fragments.addAll(producers);
        return new JoinChainStage(fragments, w, layout.ownerWorkerIds());
    }

    /**
     * 把 {@code BROADCAST} 结论降级为哈希 —— 广播只在「<b>末层</b> + 无 followUp」成立
     * （见 {@link #planJoinChain} 的末层切分；单 join 见 {@link #planBroadcastJoin}）。
     *
     * <p>其余场景一律回退哈希：中间层广播要求「上一层 Consumer 片段直接充当下一层执行者、
     * 膨胀的中间结果原地不动」，是一套新的片段编排（本期未做）；带同 key 后续计算（聚合 / 窗口）
     * 时广播的「probe 侧就地分桶」会让同组散到不同 Worker → 结果错。两者 Worker 侧是同一算子，
     * 只是标注不同，降级零代价。</p>
     */
    public static List<JoinLink> downgradeBroadcast(List<JoinLink> links) {
        if (links.stream().noneMatch(l -> l.algorithm() == FragmentSpec.JoinAlgorithm.BROADCAST)) {
            return links;
        }
        return links.stream()
                .map(l -> l.algorithm() != FragmentSpec.JoinAlgorithm.BROADCAST ? l
                        : new JoinLink(l.leftKeys(), l.rightKeys(), l.joinType(),
                                l.rightCatalog(), l.rightSchema(), l.rightTable(), l.rightProbe(),
                                l.rightFilter(), FragmentSpec.JoinAlgorithm.HASH, l.rightColumns(),
                                l.leftPartitionKeys(), l.onLeftFilter(), l.onRightFilter(),
                                l.leftComputed(), l.rightComputed(), l.outputAliases()))
                .toList();
    }

    /**
     * 规划一个<b>左深多 join 链</b>（{@code (T0 ⋈J1 T1) ⋈J2 T2 ⋈J3 ...}）的分布式执行舞台：
     * 每层 join 的消费者<b>不回传 Master</b>，而是把 join 输出按下一层 join 的左键重新哈希分区，
     * 推给下一层交换（{@link FragmentSpec.MiddleJoinConsumer}）；最末层 join 默认用普通
     * {@link FragmentSpec.Consumer} 回传 Master，传了 {@code followUp}（聚合 / 窗口）时用
     * {@link FragmentSpec.ChainedJoinConsumer} —— join 输出留本 Worker 做同 key 后续计算再回传
     * （零二次交换，Master 只收结果，不吸原始 join 行）。
     *
     * <p><b>exchange 命名</b>：join#k 的左右交换 = {@code queryId + "-J" + k + "-L" / "-R"}。
     * 交换 {@code exchange#k-L}（k≥2）的发送方 = join#(k-1) 的 MiddleJoinConsumer（每 Worker 一个，
     * 故 {@code numSenders = workers.size()}）；k=1 时发送方 = 首个基表 T0 的 Producer 切片。</p>
     *
     * <p><b>派发顺序（反死锁）</b>：① 最终 Consumer（注册 {@code exchange#(N-1)-L/-R} 读端）；
     * ② MiddleJoinConsumer 按 join 层<b>逆序</b>（join#(N-2) → join#1：join#k 要推
     * {@code exchange#(k+1)-L}，必须先有 join#(k+1) 的读端）；③ 基表 Producers 按
     * build(右) 先于 probe(左)：T1, T0, T2, T3, ..., T(N-1)。</p>
     *
     * @param queryId          所属查询（exchangeId / fragmentId 前缀，查询间隔离）
     * @param workers          参与 Worker（健康节点，非空）
     * @param numPartitions    哈希分区数（应 ≥ worker 数）
     * @param firstCatalog     首个基表 T0 的 catalog / schema / table
     * @param firstLeftKeys    join#1 的 probe（左）键 —— T0 的 join key 列
     * @param firstProbe       T0 的探针连接器
     * @param links            join#1..#(N-1) 的 {@link JoinLink} 列表（个数 ≥ 2）
     * @param memoryLimit      每个溢写算子的内存预算
     * @param followUp         最末层 join 的同 key 后续计算（聚合 / 窗口）。非 null 时最末层
     *                         Consumer 变成 {@link FragmentSpec.ChainedJoinConsumer} —— join 输出
     *                         留在本 Worker 直接做后续计算再回传（零二次交换）。调用方须保证
     *                         <b>分组键包含最末层 join 的分区键</b>（last link 左键），否则同组跨分区
     *                         聚合不完整、结果错误。null → 普通 Consumer（现行为）。
     */
    public static JoinChainStage planJoinChain(String queryId, List<WorkerRegistration> workers, int numPartitions,
                                               String firstCatalog, String firstSchema, String firstTable,
                                               List<String> firstLeftKeys, DojaoConnector firstProbe,
                                               String firstFilter,
                                               List<JoinLink> links, long memoryLimit,
                                               FragmentSpec.FollowUp followUp) {
        return planJoinChain(queryId, workers, numPartitions, firstCatalog, firstSchema, firstTable,
                firstLeftKeys, firstProbe, firstFilter, links, memoryLimit, followUp, null);
    }

    /** {@link #planJoinChain} 的列裁剪重载（{@code firstColumns} 空 = 首表读全列）。 */
    public static JoinChainStage planJoinChain(String queryId, List<WorkerRegistration> workers, int numPartitions,
                                               String firstCatalog, String firstSchema, String firstTable,
                                               List<String> firstLeftKeys, DojaoConnector firstProbe,
                                               String firstFilter,
                                               List<JoinLink> links, long memoryLimit,
                                               FragmentSpec.FollowUp followUp,
                                               List<String> firstColumns) {
        return planJoinChain(queryId, workers, numPartitions, firstCatalog, firstSchema, firstTable,
                firstLeftKeys, firstProbe, firstFilter, links, memoryLimit, followUp, firstColumns, null);
    }

    /**
     * {@link #planJoinChain} 的<b>派生源</b>重载：{@code sources} 与「T0, T1, ..., T(N-1)」一一对应
     * （下标 0 = 首表 T0；下标 k = {@code links.get(k-1)} 的右表），元素为 {@code null} 即普通基表扫描，
     * 非 null 则该层关系是派生表（子查询 / CTE）—— 由「扫派生基表 → 按分组键分区 → 每分区本地聚合
     * （HAVING）→ 按本层 join 键重哈希」的迷你流水线喂入本层交换，<b>数据不回传 Master</b>。
     *
     * <p>{@code sources == null} 时与旧签名逐字节同行为（既有调用点零影响）。</p>
     */
    public static JoinChainStage planJoinChain(String queryId, List<WorkerRegistration> workers, int numPartitions,
                                               String firstCatalog, String firstSchema, String firstTable,
                                               List<String> firstLeftKeys, DojaoConnector firstProbe,
                                               String firstFilter,
                                               List<JoinLink> links, long memoryLimit,
                                               FragmentSpec.FollowUp followUp,
                                               List<String> firstColumns,
                                               List<DerivedSource> sources) {
        return planJoinChain(queryId, workers, numPartitions, firstCatalog, firstSchema, firstTable,
                firstLeftKeys, firstProbe, firstFilter, links, memoryLimit, followUp, firstColumns,
                sources, List.of());
    }

    /**
     * {@link #planJoinChain} 的<b>窗口链</b>重载：最末层 join 输出上串接一组窗口分组（join → 窗口#0
     * → 重分区 → 窗口#1 …）。首组键 == 末层 join 分区键时零二次交换（{@code ChainedJoinConsumer}），
     * 否则先重分区（{@code MiddleJoinConsumer}）；组间数据不回 Master，只有末组窗口回传 / 就地写。
     * 有窗口链时广播降级为哈希（广播的就地分桶会让同组散到不同 Worker）。
     */
    public static JoinChainStage planJoinChain(String queryId, List<WorkerRegistration> workers, int numPartitions,
                                               String firstCatalog, String firstSchema, String firstTable,
                                               List<String> firstLeftKeys, DojaoConnector firstProbe,
                                               String firstFilter,
                                               List<JoinLink> links, long memoryLimit,
                                               FragmentSpec.FollowUp followUp,
                                               List<String> firstColumns,
                                               List<DerivedSource> sources,
                                               List<FragmentSpec.WindowStep> windowChain) {
        return planJoinChain(queryId, workers, numPartitions, firstCatalog, firstSchema, firstTable,
                firstLeftKeys, firstProbe, firstFilter, links, memoryLimit, followUp, firstColumns,
                sources, windowChain, List.of());
    }

    /**
     * 同 {@link #planJoinChain}(…, windowChain) —— 附加 {@code outputAliases}：外连接同名列消歧副本由
     * <b>最末层 join 片段</b>在 join 之后、窗口重分区之前生成（窗口表达式引用 {@code __jk_*} 时需要）。
     */
    public static JoinChainStage planJoinChain(String queryId, List<WorkerRegistration> workers, int numPartitions,
                                               String firstCatalog, String firstSchema, String firstTable,
                                               List<String> firstLeftKeys, DojaoConnector firstProbe,
                                               String firstFilter,
                                               List<JoinLink> links, long memoryLimit,
                                               FragmentSpec.FollowUp followUp,
                                               List<String> firstColumns,
                                               List<DerivedSource> sources,
                                               List<FragmentSpec.WindowStep> windowChain,
                                               List<FragmentSpec.JoinAlias> outputAliases) {
        return planJoinChain(queryId, workers, numPartitions, firstCatalog, firstSchema, firstTable,
                firstLeftKeys, firstProbe, firstFilter, links, memoryLimit, followUp, firstColumns,
                sources, windowChain, outputAliases, null);
    }

    /**
     * 同 {@link #planJoinChain}(…, outputAliases) + <b>二级聚合</b>：最末层 join→聚合 Consumer
     * 的本地聚合输出上再跑一次全局 partial 聚合（同 Worker、零交换），每分区只回传 1 行，
     * Master 侧 {@code PartialAggregationMergeOperator} 合并（多表 join 内层聚合 + 外层全局聚合）。
     */
    public static JoinChainStage planJoinChain(String queryId, List<WorkerRegistration> workers, int numPartitions,
                                               String firstCatalog, String firstSchema, String firstTable,
                                               List<String> firstLeftKeys, DojaoConnector firstProbe,
                                               String firstFilter,
                                               List<JoinLink> links, long memoryLimit,
                                               FragmentSpec.FollowUp followUp,
                                               List<String> firstColumns,
                                               List<DerivedSource> sources,
                                               List<FragmentSpec.WindowStep> windowChain,
                                               List<FragmentSpec.JoinAlias> outputAliases,
                                               FragmentSpec.AggregateStep partialFollowUp) {
        return planJoinChain(queryId, workers, numPartitions, firstCatalog, firstSchema, firstTable,
                firstLeftKeys, firstProbe, firstFilter, links, memoryLimit, followUp, firstColumns,
                sources, windowChain, outputAliases, partialFollowUp, null);
    }

    /**
     * 同上 + <b>join 输出残余 WHERE</b>（{@code joinFilter}）：最末层 join（含外连接消歧副本）
     * 之后、按首组窗口键重分区之前执行；零交换的 {@code ChainedJoinConsumer} 没有过滤通道，
     * 有残留谓词时改走 {@code MiddleJoinConsumer} 常规路径。可空。
     */
    public static JoinChainStage planJoinChain(String queryId, List<WorkerRegistration> workers, int numPartitions,
                                               String firstCatalog, String firstSchema, String firstTable,
                                               List<String> firstLeftKeys, DojaoConnector firstProbe,
                                               String firstFilter,
                                               List<JoinLink> links, long memoryLimit,
                                               FragmentSpec.FollowUp followUp,
                                               List<String> firstColumns,
                                               List<DerivedSource> sources,
                                               List<FragmentSpec.WindowStep> windowChain,
                                               List<FragmentSpec.JoinAlias> outputAliases,
                                               FragmentSpec.AggregateStep partialFollowUp,
                                               String joinFilter) {
        boolean hasWindow = windowChain != null && !windowChain.isEmpty();
        DerivedSource firstSource = sourceAt(sources, 0);
        // 广播 join（仅单 join + 无 followUp + 无窗口链 + 两侧都是物理表）：分区方式与哈希完全不同，
        // 走专门切片。★左侧是派生源时绝不能走这里 —— planBroadcastJoin 只扫物理左表，派生源
        // 流水线（emitDerivedSource）根本不会被发射，左交换收到 0 行 → 外连接静默丢全部 probe 行。
        if (firstSource == null && links.size() == 1
                && links.get(0).algorithm() == FragmentSpec.JoinAlgorithm.BROADCAST
                && followUp == null && !hasWindow) {
            return planBroadcastJoin(queryId, workers, firstCatalog, firstSchema, firstTable, firstLeftKeys,
                    firstProbe, firstFilter, links.get(0), memoryLimit, firstColumns);
        }

        // ★链上广播（P1-a）只在「末层 + 无 followUp + 无窗口链」成立；其余 BROADCAST 结论一律降级哈希
        //   （带同 key 后续计算时广播的「probe 侧就地分桶」会让同组散到不同 Worker → 结果错；
        //    中间层广播需要新的片段编排，本期不做）。
        // ★末层 build 侧是派生源时同样不能广播：末层广播用 emitRightProducers 直接复制物理切片，
        // 派生右表没有直扫切片（rightSlices 为空）→ 右交换一个发送方都没有。
        boolean lastBroadcast = links.size() >= 2 && followUp == null && !hasWindow
                && sourceAt(sources, links.size()) == null
                && links.get(links.size() - 1).algorithm() == FragmentSpec.JoinAlgorithm.BROADCAST;
        if (!lastBroadcast) {
            links = downgradeBroadcast(links);
        }

        PartitionLayout layout = PartitionLayout.roundRobin(workers, numPartitions);
        int n = layout.numPartitions();
        int numWorkers = workers.size();
        int numJoins = links.size();                      // N-1 层 join
        List<String> ownerWorkerIds = layout.ownerWorkerIdsList();

        // CROSS 环节（非相关标量子查询的单值广播 build 侧）可出现在任意层：build 侧 REPLICATE 到
        // 全部桶，probe 侧（本层左表）按「本层左表全列」打散；中间层 CROSS 的输出再由
        // MiddleJoinConsumer 按下一层左键重哈希（下一层是 CROSS 时其 leftPartitionKeys = 其左表全列）
        // ⇒ 行去向确定、每行都能找到自己那份单行副本。Planner 只对「右表是全局聚合派生源」产生该形状。

        // 末层广播：分区方式取「Worker 数 bw」（每台恰好 own 一个桶）——
        //   build 侧（末层右表）REPLICATE 整份复制到全部 bw 个桶；
        //   probe 侧（末层左表 = 上一层 join 的输出）FIXED 就地入桶，上一层 MiddleJoinConsumer
        //   本机算完直接推回本机 → 膨胀的中间结果原地不动（省掉整个 shuffle）。
        //   中间层仍走 n 分区 HASH —— 末层广播只换「最后一层的行去哪个桶」。
        PartitionLayout lastLayout = lastBroadcast ? PartitionLayout.roundRobin(workers, numWorkers) : layout;
        int bw = lastLayout.numPartitions();
        List<String> lastOwnerWorkerIds = lastBroadcast ? lastLayout.ownerWorkerIdsList() : ownerWorkerIds;

        // 基表切片：T0（首个 probe）与 T1..T(N)（各 join 的 build 右表）。
        //    每个基表带自己的单表 WHERE 下推谓词 → 分区切片 / Worker 侧 SQL 均带过滤（数据量骤减）；
        //    列裁剪同样落到每个基表的扫描请求（各层 {@code rightColumns} / 首表 {@code firstColumns}）。
        //    ★派生源（子查询 / CTE）占用的层不做直扫切片 —— 该层交换由派生聚合流水线喂入（见第 4 步）。
        List<ScanSlice> firstSlices = firstSource == null
                ? planSlices(firstProbe,
                        withFilter(readRequest(firstProbe, firstCatalog, firstSchema, firstTable, firstColumns),
                                firstFilter), n)
                : List.of();
        // 派生源的基表切片<b>只规划一次</b>：既用于发送方数，也喂给 emitDerivedSource ——
        // 两次独立调用可能拿到不同的 HDFS 列举顺序，发送方数一旦与实发片段数不符，
        // ShuffleReader 会提早收齐 partitionEnd → 后到页被丢（静默少行）。
        List<List<ScanSlice>> sourceSlices = new ArrayList<>(numJoins + 1);   // 下标 = 源层号（0 = T0）
        for (int k = 0; k <= numJoins; k++) {
            DerivedSource ds = sourceAt(sources, k);
            sourceSlices.add(ds == null ? List.of() : planSlices(ds.innerProbe(), ds.innerRequest(), n));
        }
        // 每侧交换的<b>发送方数</b>：普通基表 = 该侧切片数；聚合型派生源 = n（n 个 MiddleAggregateConsumer
        // 各对全部桶发一次 complete）；投影型派生源 = 基表切片数（普通 Producer 直接写该交换）。
        // 写错会让 ShuffleReader 提早收齐 partitionEnd → 后到数据被丢（静默少行）。
        int firstSenders = firstSource == null ? firstSlices.size()
                : derivedSenders(firstSource, sourceSlices.get(0), n);
        List<List<ScanSlice>> rightSlices = new ArrayList<>(numJoins);
        int[] rightSenderCounts = new int[numJoins + 1];        // 下标 = 层号 k（1..numJoins）
        for (int k = 1; k <= numJoins; k++) {
            JoinLink link = links.get(k - 1);
            if (sourceAt(sources, k) != null) {
                rightSlices.add(List.of());
                rightSenderCounts[k] = derivedSenders(sourceAt(sources, k), sourceSlices.get(k), n);
                continue;
            }
            int part = (lastBroadcast && k == numJoins) ? bw : n;   // 末层广播的右表按 bw 切片
            List<ScanSlice> slices = planSlices(link.rightProbe(),
                    withFilter(readRequest(link.rightProbe(), link.rightCatalog(), link.rightSchema(),
                            link.rightTable(), link.rightColumns()), link.rightFilter()), part);
            rightSlices.add(slices);
            rightSenderCounts[k] = slices.size();
        }

        List<FragmentSpec> fragments = new ArrayList<>();

        // 0. 窗口链（join 之后）：末组窗口 = 终端（每 Worker 一个），中间窗口层逆序派发
        //    —— 读端（窗口交换）先于写端（join 消费者）注册，与 planJoinWindowChain 同序。
        int windowCount = hasWindow ? windowChain.size() : 0;
        JoinLink lastLink = links.get(numJoins - 1);
        boolean windowSameKey = false;
        if (hasWindow) {
            List<String> firstPart = windowChain.get(0).partitionBy();
            windowSameKey = firstPart.equals(lastLink.leftKeys())
                    || firstPart.equals(lastLink.rightKeys());
            // join 输出残余 WHERE 须在 join(+别名) 之后、窗口之前执行：零交换的
            // ChainedJoinConsumer 没有过滤通道 → 改走 MiddleJoinConsumer 常规重分区路径。
            if (windowSameKey && joinFilter != null && !joinFilter.isBlank()) windowSameKey = false;
            int windowStart = windowSameKey ? 1 : 0;
            if (windowStart < windowCount) {
                for (int w = 0; w < numWorkers; w++) {
                    String workerId = workers.get(w).info().workerId();
                    fragments.add(new FragmentSpec.WindowConsumer(
                            fragmentId(queryId, "JWC", w), workerId,
                            new FragmentSpec.ExchangeInStep(windowExchange(queryId, windowCount - 1),
                                    n, numWorkers, layout.ownedMask(workerId)),
                            windowChain.get(windowCount - 1)));
                }
                for (int i = windowCount - 2; i >= windowStart; i--) {
                    FragmentSpec.PartitionStep next = new FragmentSpec.PartitionStep(
                            windowExchange(queryId, i + 1), windowChain.get(i + 1).partitionBy(),
                            n, ownerWorkerIds);
                    for (int w = 0; w < numWorkers; w++) {
                        String workerId = workers.get(w).info().workerId();
                        fragments.add(new FragmentSpec.MiddleWindowConsumer(
                                fragmentId(queryId, "JWM", i, w), workerId,
                                new FragmentSpec.ExchangeInStep(windowExchange(queryId, i),
                                        n, numWorkers, layout.ownedMask(workerId)),
                                windowChain.get(i), next)
                                .withNextComputed(windowChain.get(i + 1).computed()));
                    }
                }
            }
        }

        // 1. 最终 Consumer（join#N）：先派发，注册 exchange#N-L/-R 读端
        JoinLink last = links.get(numJoins - 1);
        String lastLeftExchange = queryId + "-J" + numJoins + "-L";
        String lastRightExchange = queryId + "-J" + numJoins + "-R";
        List<ScanSlice> lastRightSlices = rightSlices.get(numJoins - 1);
        // 左交换发送方：单 join = firstSlices 个 T0 Producer；多 join = numWorkers 个中间层
        // MiddleJoinConsumer（每个对全部桶发一次 complete）。写错会让 ShuffleReader 提早收齐
        // partitionEnd → 后到 Producer 的页被丢（静默少行）。
        int lastLeftSenders = (numJoins == 1) ? firstSenders : numWorkers;
        int lastPart = lastBroadcast ? bw : n;
        // 广播时 memoryLimit × bw —— HashJoinOperator 内部 /numPartitions(=bw) 后每分区预算回到 U
        long lastMemory = lastBroadcast ? memoryLimit * bw : memoryLimit;
        for (int w = 0; w < numWorkers; w++) {
            String workerId = workers.get(w).info().workerId();
            FragmentSpec.ExchangeInStep leftIn = new FragmentSpec.ExchangeInStep(
                    lastLeftExchange, lastPart, lastLeftSenders, lastLayout.ownedMask(workerId));
            FragmentSpec.ExchangeInStep rightIn = new FragmentSpec.ExchangeInStep(
                    lastRightExchange, lastPart, rightSenderCounts[numJoins], lastLayout.ownedMask(workerId));
            FragmentSpec.JoinStep joinStep = new FragmentSpec.JoinStep(
                    last.leftKeys(), last.rightKeys(), last.joinType(), lastMemory, lastPart, last.algorithm(),
                    declaredFieldsFor(last, sourceAt(sources, numJoins)),
                    leftFieldsForChain(numJoins, firstCatalog, firstSchema, firstTable, firstColumns,
                            firstProbe, links, sources))
                    .withOnFilters(last.onLeftFilter(), last.onRightFilter())
                    .withOutputAliases(outputAliases);
            // 有 followUp（聚合 / 窗口）时最末层 Consumer 链式执行：join 输出留在本 Worker 直接
            // 做后续计算再回传（零二次交换，master 只收聚合/窗口结果页，不吸原始 join 行）。
            String id = fragmentId(queryId, "CJ", numJoins, w);
            if (hasWindow) {
                if (windowSameKey) {
                    // join 分区键 == 首组窗口键：零二次交换，join 输出就地做窗口#0
                    FragmentSpec.ChainedJoinConsumer cj = new FragmentSpec.ChainedJoinConsumer(
                            id, workerId, leftIn, rightIn, joinStep, windowChain.get(0));
                    if (windowCount > 1) {
                        cj = cj.withNextPartition(new FragmentSpec.PartitionStep(
                                windowExchange(queryId, 1), windowChain.get(1).partitionBy(),
                                n, ownerWorkerIds), windowChain.get(1).computed());
                    }
                    fragments.add(cj);
                } else {
                    // join 输出按首组窗口键重分区 → 进入窗口链第一层
                    FragmentSpec.MiddleJoinConsumer mjc = new FragmentSpec.MiddleJoinConsumer(
                            id, workerId, leftIn, rightIn, joinStep,
                            new FragmentSpec.PartitionStep(windowExchange(queryId, 0),
                                    windowChain.get(0).partitionBy(), n, ownerWorkerIds))
                            .withNextComputed(windowChain.get(0).computed());
                    if (joinFilter != null && !joinFilter.isBlank()) {
                        // join（含外连接别名）之后、重分区之前逐行过滤
                        mjc = mjc.withFilterAfterJoin(joinFilter);
                    }
                    fragments.add(mjc);
                }
            } else if (followUp == null) {
                fragments.add(new FragmentSpec.Consumer(id, workerId, leftIn, rightIn, joinStep));
            } else {
                FragmentSpec.ChainedJoinConsumer cj =
                        new FragmentSpec.ChainedJoinConsumer(id, workerId, leftIn, rightIn, joinStep, followUp);
                if (partialFollowUp != null) cj = cj.withPartialFollowUp(partialFollowUp);
                fragments.add(cj);
            }
        }

        // 2. 末层广播：build 侧（T_N，右表）Producer 紧跟 Consumer 派发 —— 与 planBroadcastJoin 同款。
        //    末层 Consumer 必须先 build 完右表才 probe 左表，若 build 侧 Producer 排在最后，
        //    前面被「左桶写满 → 阻塞」的中间层会占住全部任务线程 → 排队的 build Producer 永远起不来
        //    → 级联死锁。其余层（T1 先、T0 次）顺序不变。
        if (lastBroadcast) {
            emitRightProducers(fragments, queryId, numJoins, last, lastRightSlices,
                    workers, numWorkers, bw, lastOwnerWorkerIds, true);
        }

        // 3. MiddleJoinConsumer（join#(N-1) → join#1 逆序）：join#k 输出按下一层左键重哈希推走
        for (int k = numJoins - 1; k >= 1; k--) {
            JoinLink link = links.get(k - 1);
            JoinLink next = links.get(k);                 // 下一层 join：其左键用于重哈希
            String leftExchange = queryId + "-J" + k + "-L";
            String rightExchange = queryId + "-J" + k + "-R";
            String nextLeftExchange = queryId + "-J" + (k + 1) + "-L";
            int leftSenders = (k == 1) ? firstSenders : numWorkers;
            int rightSenders = rightSenderCounts[k];
            // 喂给末层的中间层（k = N-1）：广播时改走 FIXED —— 本机 join 输出就地入本机桶，
            // 不再按末层左键重哈希（这正是广播省掉的那次 shuffle）。
            boolean feedBroadcast = lastBroadcast && k == numJoins - 1;
            for (int w = 0; w < numWorkers; w++) {
                String workerId = workers.get(w).info().workerId();
                FragmentSpec.ExchangeInStep leftIn = new FragmentSpec.ExchangeInStep(
                        leftExchange, n, leftSenders, layout.ownedMask(workerId));
                FragmentSpec.ExchangeInStep rightIn = new FragmentSpec.ExchangeInStep(
                        rightExchange, n, rightSenders, layout.ownedMask(workerId));
                FragmentSpec.JoinStep joinStep = new FragmentSpec.JoinStep(
                        link.leftKeys(), link.rightKeys(), link.joinType(), memoryLimit, n, link.algorithm(),
                        declaredFieldsFor(link, sourceAt(sources, k)),
                        leftFieldsForChain(k, firstCatalog, firstSchema, firstTable, firstColumns,
                                firstProbe, links, sources))
                        .withOnFilters(link.onLeftFilter(), link.onRightFilter())
                        // 同名列消歧副本：本层 join 输出先追加副本，下一层左键（已改写成副本名）才解析得到。
                        .withOutputAliases(link.outputAliases());
                FragmentSpec.PartitionStep nextPartition = feedBroadcast
                        ? FragmentSpec.PartitionStep.broadcast(nextLeftExchange, next.leftKeys(), bw,
                                lastOwnerWorkerIds, FragmentSpec.Distribution.FIXED, w)
                        // ★左分区键：普通哈希 join = leftKeys（共分区不变量）；末层 CROSS 无 join 键 ⇒
                        //   用左表全列打散（拿空键分区会把中间结果全塞进 0 号桶 → 退化单机 + REPLICATE
                        //   的 build 侧只被 0 号桶消费 ⇒ 其余分区的左行一行都 join 不上）。
                        : new FragmentSpec.PartitionStep(nextLeftExchange, next.leftPartitionKeys(),
                                n, ownerWorkerIds);
                FragmentSpec.MiddleJoinConsumer mj = new FragmentSpec.MiddleJoinConsumer(
                        fragmentId(queryId, "MJ", k, w), workerId, leftIn, rightIn, joinStep, nextPartition);
                // 下一层 join 的 ON 表达式键：须在按下一层键重哈希之前物化（追加到页尾）
                if (!next.leftComputed().isEmpty()) {
                    mj = mj.withNextComputed(next.leftComputed());
                }
                fragments.add(mj);
            }
        }

        // 4. 基表 Producers：build(右) 先于 probe(左) —— T1, T0, T2, T3, ..., T(N-1)
        //    （末层广播的 T_N 已在第 2 步提前派发，此处 k < numJoins 时跳过）
        //    ★派生源（子查询 / CTE）占用的层不发直扫 Producer，改发「派生聚合流水线」
        //      （{@link #emitDerivedSource}）—— 读端（本层 join 消费者）已在第 1/3 步注册，
        //      流水线内部「聚合消费者先、派生基表 Producer 后」同样是读者先于写者。
        //    T1（join#1 build 右表）
        JoinLink first = links.get(0);
        DerivedSource firstRightSource = sourceAt(sources, 1);
        if (firstRightSource != null) {
            emitDerivedSource(fragments, queryId, 1, firstRightSource, layout, workers, numWorkers, n,
                    ownerWorkerIds, queryId + "-J1-R", first.rightKeys(), memoryLimit, sourceSlices.get(1),
                    first.joinType() == JoinType.CROSS);
        } else {
            emitRightProducers(fragments, queryId, 1, first, rightSlices.get(0),
                    workers, numWorkers, n, ownerWorkerIds, false);
        }
        //    T0（join#1 probe 左表）
        String firstLeftExchange = queryId + "-J1-L";
        if (firstSource != null) {
            // T0 派生源不是 CROSS 的 build 侧（Planner 保证单值广播只出现在某个右表层）→ 不复制
            emitDerivedSource(fragments, queryId, 0, firstSource, layout, workers, numWorkers, n,
                    ownerWorkerIds, firstLeftExchange, firstLeftKeys, memoryLimit, sourceSlices.get(0), false);
        } else {
            // 首表是 join#1 的 probe 侧：ON 表达式键须在哈希分区前物化（追加到左页末尾）
            List<GroupKeyExpression> firstLeftComputed = links.get(0).leftComputed();
            for (int i = 0; i < firstSlices.size(); i++) {
                String w = workers.get(i % numWorkers).info().workerId();
                fragments.add(new FragmentSpec.Producer(fragmentId(queryId, "PL", i), w,
                        new FragmentSpec.ScanStep(firstCatalog, firstSlices.get(i)),
                        new FragmentSpec.PartitionStep(firstLeftExchange, firstLeftKeys, n, ownerWorkerIds),
                        firstLeftComputed));
            }
        }
        //    T2 .. T(N-1)（join#k≥2 的 build 右表）
        for (int k = 2; k <= numJoins; k++) {
            if (lastBroadcast && k == numJoins) {
                continue;   // 末层广播的 T_N 已在第 2 步提前派发
            }
            JoinLink link = links.get(k - 1);
            DerivedSource ds = sourceAt(sources, k);
            if (ds != null) {
                emitDerivedSource(fragments, queryId, k, ds, layout, workers, numWorkers, n,
                        ownerWorkerIds, queryId + "-J" + k + "-R", link.rightKeys(), memoryLimit,
                        sourceSlices.get(k), link.joinType() == JoinType.CROSS);
            } else {
                emitRightProducers(fragments, queryId, k, link, rightSlices.get(k - 1),
                        workers, numWorkers, n, ownerWorkerIds, false);
            }
        }

        return new JoinChainStage(fragments, numWorkers, layout.ownerWorkerIds());
    }

    /**
     * 发射某层 build 侧（右表）的一整组基表 Producer：切片 i → {@code workers[i % numWorkers]}，
     * 按 {@code numPartitions} 个桶分区（{@code broadcast} = 广播的 REPLICATE 模式，整页复制到全部桶）。
     */
    private static void emitRightProducers(List<FragmentSpec> fragments, String queryId, int k, JoinLink link,
                                           List<ScanSlice> slices, List<WorkerRegistration> workers,
                                           int numWorkers, int numPartitions, List<String> ownerWorkerIds,
                                           boolean broadcast) {
        String rightExchange = queryId + "-J" + k + "-R";
        for (int i = 0; i < slices.size(); i++) {
            String w = workers.get(i % numWorkers).info().workerId();
            FragmentSpec.PartitionStep ps = broadcast
                    ? FragmentSpec.PartitionStep.broadcast(rightExchange, link.rightKeys(), numPartitions,
                            ownerWorkerIds, FragmentSpec.Distribution.REPLICATE, 0)
                    : new FragmentSpec.PartitionStep(rightExchange, link.rightKeys(), numPartitions, ownerWorkerIds);
            fragments.add(new FragmentSpec.Producer(fragmentId(queryId, "PR", k, i), w,
                    new FragmentSpec.ScanStep(link.rightCatalog(), slices.get(i)), ps,
                    link.rightComputed()));
        }
    }

    /** {@code sources} 列表第 {@code idx} 个元素（列表 null / 越界 / 元素 null → null = 普通基表扫描）。 */
    private static DerivedSource sourceAt(List<DerivedSource> sources, int idx) {
        return (sources == null || idx < 0 || idx >= sources.size()) ? null : sources.get(idx);
    }

    /** join 链各层来源切片 + 各侧交换的发送方数（基表 vs 派生源）。 */
    private record JoinSourcePlan(List<ScanSlice> firstSlices, List<List<ScanSlice>> rightSlices,
                                  List<List<ScanSlice>> sourceSlices,
                                  int firstSenders, int[] rightSenderCounts) {
    }

    /**
     * 规划 join 链各层来源（与 {@link #planJoinChain} 的切片段同口径）：普通基表按列裁剪 + 单表
     * WHERE 切片；派生源（子查询 / CTE）占用的层不直扫，只规划其内层基表切片（喂给
     * {@link #emitDerivedSource}）。供「join → 聚合」「join → 聚合 → 窗口」两条舞台复用。
     */
    private static JoinSourcePlan planJoinSources(List<JoinLink> links, List<DerivedSource> sources,
                                                  DojaoConnector firstProbe, String firstCatalog,
                                                  String firstSchema, String firstTable,
                                                  List<String> firstColumns, String firstFilter, int n) {
        int numJoins = links.size();
        DerivedSource firstSource = sourceAt(sources, 0);
        List<ScanSlice> firstSlices = firstSource == null
                ? planSlices(firstProbe,
                        withFilter(readRequest(firstProbe, firstCatalog, firstSchema, firstTable, firstColumns),
                                firstFilter), n)
                : List.of();
        List<List<ScanSlice>> sourceSlices = new ArrayList<>(numJoins + 1);   // 下标 = 源层号（0 = T0）
        for (int k = 0; k <= numJoins; k++) {
            DerivedSource ds = sourceAt(sources, k);
            sourceSlices.add(ds == null ? List.of() : planSlices(ds.innerProbe(), ds.innerRequest(), n));
        }
        int firstSenders = firstSource == null
                ? firstSlices.size() : derivedSenders(firstSource, sourceSlices.get(0), n);
        List<List<ScanSlice>> rightSlices = new ArrayList<>(numJoins);
        int[] rightSenderCounts = new int[numJoins + 1];        // 下标 = 层号 k（1..numJoins）
        for (int k = 1; k <= numJoins; k++) {
            JoinLink link = links.get(k - 1);
            DerivedSource ds = sourceAt(sources, k);
            if (ds != null) {
                rightSlices.add(List.of());
                rightSenderCounts[k] = derivedSenders(ds, sourceSlices.get(k), n);
                continue;
            }
            List<ScanSlice> slices = planSlices(link.rightProbe(),
                    withFilter(readRequest(link.rightProbe(), link.rightCatalog(), link.rightSchema(),
                            link.rightTable(), link.rightColumns()), link.rightFilter()), n);
            rightSlices.add(slices);
            rightSenderCounts[k] = slices.size();
        }
        return new JoinSourcePlan(firstSlices, rightSlices, sourceSlices, firstSenders, rightSenderCounts);
    }

    /**
     * 发射 join 链各层来源的 Producer / 派生流水线（顺序：T1 右 → T0 左 → T2..T(N) 右）——
     * 与 {@link #planJoinChain} 第 4 步完全相同，供聚合舞台复用。
     */
    private static void emitJoinSources(List<FragmentSpec> fragments, String queryId, List<JoinLink> links,
                                        List<DerivedSource> sources, JoinSourcePlan plan,
                                        String firstCatalog, List<String> firstLeftKeys, PartitionLayout layout,
                                        List<WorkerRegistration> workers, int numWorkers, int n,
                                        List<String> ownerWorkerIds, long memoryLimit) {
        int numJoins = links.size();
        // T1（join#1 build 右表）
        JoinLink first = links.get(0);
        DerivedSource firstRightSource = sourceAt(sources, 1);
        if (firstRightSource != null) {
            emitDerivedSource(fragments, queryId, 1, firstRightSource, layout, workers, numWorkers, n,
                    ownerWorkerIds, queryId + "-J1-R", first.rightKeys(), memoryLimit,
                    plan.sourceSlices().get(1), first.joinType() == JoinType.CROSS);
        } else {
            emitRightProducers(fragments, queryId, 1, first, plan.rightSlices().get(0),
                    workers, numWorkers, n, ownerWorkerIds, false);
        }
        // T0（join#1 probe 左表）
        DerivedSource firstSource = sourceAt(sources, 0);
        String firstLeftExchange = queryId + "-J1-L";
        if (firstSource != null) {
            emitDerivedSource(fragments, queryId, 0, firstSource, layout, workers, numWorkers, n,
                    ownerWorkerIds, firstLeftExchange, firstLeftKeys, memoryLimit,
                    plan.sourceSlices().get(0), false);
        } else {
            for (int i = 0; i < plan.firstSlices().size(); i++) {
                String w = workers.get(i % numWorkers).info().workerId();
                fragments.add(new FragmentSpec.Producer(fragmentId(queryId, "PL", i), w,
                        new FragmentSpec.ScanStep(firstCatalog, plan.firstSlices().get(i)),
                        new FragmentSpec.PartitionStep(firstLeftExchange, firstLeftKeys, n, ownerWorkerIds)));
            }
        }
        // T2 .. T(N)（join#k≥2 的 build 右表）
        for (int k = 2; k <= numJoins; k++) {
            JoinLink link = links.get(k - 1);
            DerivedSource ds = sourceAt(sources, k);
            if (ds != null) {
                emitDerivedSource(fragments, queryId, k, ds, layout, workers, numWorkers, n,
                        ownerWorkerIds, queryId + "-J" + k + "-R", link.rightKeys(), memoryLimit,
                        plan.sourceSlices().get(k), link.joinType() == JoinType.CROSS);
            } else {
                emitRightProducers(fragments, queryId, k, link, plan.rightSlices().get(k - 1),
                        workers, numWorkers, n, ownerWorkerIds, false);
            }
        }
    }

    /**
     * 派生源在该层交换上的<b>发送方数</b>：
     * 聚合型 = {@code n}（n 个 MiddleAggregateConsumer 各对全部桶发一次 complete）；
     * 投影型 = 基表切片数（普通 Producer 直接写该交换，无中间聚合层）。
     */
    private static int derivedSenders(DerivedSource ds, List<ScanSlice> innerSlices, int n) {
        if (ds.isProjection()) {
            return innerSlices.size();
        }
        // 全局聚合派生源（无分组键 ⇒ 恒 1 行）：只发<b>一个</b> MiddleAggregateConsumer（见
        // {@link #emitDerivedSource}），它把该行 REPLICATE 到全部 n 个桶 —— 发送方数是 1，不是 n。
        return isGlobalAgg(ds) ? 1 : n;
    }

    /**
     * true = <b>聚合型</b>派生源且<b>无分组键</b>（全局聚合，恒 1 行）。
     *
     * <p>这就是「非相关标量子查询」去相关后的派生体（{@code (SELECT count(*) FROM 内层 WHERE 纯内层谓词)}）：
     * 外层按 CROSS JOIN 与之连接 ⇒ 需要「单值广播」通道 —— 一个聚合消费者算出这 1 行，再整份复制到
     * 每个 join 分区（派生源框架原本按分组键哈希分区，表达不了「广播」）。</p>
     */
    private static boolean isGlobalAgg(DerivedSource ds) {
        return !ds.isProjection() && !ds.isWindow()
                && (ds.innerKeys() == null || ds.innerKeys().isEmpty());
    }

    /**
     * 某层 build 侧的<b>声明列</b>：派生源 → 派生体输出列（分组键 + 聚合结果，无连接器元数据可查）；
     * 普通基表 → 连接器元数据（列集取该层实际扫描列）。二者都必须与实际到达 Worker 的页同列同序，
     * 否则 build 侧空桶退回声明值时该分区列数与其他分区不同 → 下游越界。
     */
    private static List<Field> declaredFieldsFor(JoinLink link, DerivedSource ds) {
        return ds != null ? derivedFields(ds) : rightFieldsOf(link);
    }

    /**
     * 发射一层<b>派生源</b>（子查询 / CTE）的完整聚合流水线，把派生体喂进该层 join 交换：
     *
     * <pre>
     *   扫派生基表(列裁剪 + 内层 WHERE) ─► Partition(分组键) ─► 每分区本地聚合 ─(HAVING)─►
     *       Partition(本层 join 键) ─► {@code targetExchange}
     * </pre>
     *
     * <p>与两表派生 join（{@link #planDerivedJoin} 的 MiddleAggregateConsumer 段）同一套机制，
     * 只是接在多表链的任意一层上。分段交换（{@code aggExchange#p}）使聚合评估并行度 = 分区数、
     * 不与 Worker 数绑定；每 key 全行落同一桶 ⇒ 本地聚合即完整聚合（co-partitioning 不变量）。</p>
     *
     * <p><b>派发顺序</b>：聚合消费者<b>先</b>（注册聚合交换读端 + 写 {@code targetExchange}，
     * 其读者已在调用方注册）、派生基表 Producer <b>后</b>（写端在读者之后）。</p>
     *
     * @param idx            源下标（0 = 首表 T0；k = 第 k 层 join 的右表），仅用于片段 ID / 交换名去重
     * @param targetExchange 该层 join 交换名（T0 派生 → {@code -J1-L}；第 k 层右表派生 → {@code -Jk-R}）
     * @param targetKeys     该层 join 在本侧的键（T0 → firstLeftKeys；右表 → {@code link.rightKeys()}）
     * @param replicate      true = <b>单值广播</b>：本层 join 是 CROSS JOIN，build 侧是全局聚合派生源
     *                       （恒 1 行）→ 该行必须 REPLICATE 到全部 n 个桶（按 {@code targetKeys} 哈希会
     *                       全落 0 号桶 ⇒ 其余分区 build 侧为空 ⇒ 静默丢行）。仅对全局聚合派生源有效。
     */
    private static void emitDerivedSource(List<FragmentSpec> fragments, String queryId, int idx,
                                          DerivedSource ds, PartitionLayout layout,
                                          List<WorkerRegistration> workers, int numWorkers, int n,
                                          List<String> ownerWorkerIds, String targetExchange,
                                          List<String> targetKeys, long memoryLimit,
                                          List<ScanSlice> innerSlices, boolean replicate) {
        if (ds.isProjection()) {
            // 投影型派生源：扫基表 → [逐行投影派生列 / 多层投影阶段] → 按本层 join 键分区 → targetExchange。
            // 发送方数 = 基表切片数（不是 n）—— 调用方据此算 ShuffleReader 的 numSenders。
            List<DerivedProjection> projections = ds.projections() == null ? List.of() : ds.projections();
            List<GroupKeyExpression> gk = new ArrayList<>(projections.size());
            for (DerivedProjection p : projections) {
                gk.add(new GroupKeyExpression(p.column(), p.exprText()));
            }
            // 派生关系的对外 schema = 内层 SELECT 输出列：派生列在扫描页尾<b>追加</b>物化后必须
            // 裁回这些列。否则基表扫描列（尤其与别名同名的列）会一起流向 join 页 —— 下游按名
            // 解析取到基表那份（首次出现优先），外连接孤儿行 / 下一层表达式键都会算错。
            // A2 多层阶段：规划期已把对外列作为 trim 传入；缺省退回「全部派生列」。
            boolean hasStages = ds.projectionStages() != null && !ds.projectionStages().isEmpty();
            List<String> outCols = ds.outputColumns() != null
                    ? ds.outputColumns()
                    : hasStages ? null
                    : gk.stream().map(GroupKeyExpression::derivedColumn).toList();
            for (int i = 0; i < innerSlices.size(); i++) {
                String w = workers.get(i % numWorkers).info().workerId();
                fragments.add(new FragmentSpec.Producer(fragmentId(queryId, "DIG" + idx, i), w,
                        new FragmentSpec.ScanStep(ds.innerRequest().catalog(), innerSlices.get(i)),
                        new FragmentSpec.PartitionStep(targetExchange, targetKeys, n, ownerWorkerIds),
                        gk, ds.havingFilter())
                        .withOutputColumns(outCols)
                        .withProjectionStages(ds.projectionStages()));
            }
            return;
        }
        if (ds.isWindow()) {
            // 窗口型派生源：扫基表 → 按窗口 PARTITION BY 分区 → 每分区本地窗口 → 按本层 join 键分区
            // → targetExchange。发送方数 = n（n 个 MiddleWindowConsumer 各对全部桶发一次 complete）。
            DerivedWindow win = ds.window();
            String winExchange = queryId + "-DWG" + idx;
            List<String> winPerPartition = new ArrayList<>(n);
            for (int p = 0; p < n; p++) {
                winPerPartition.add(winExchange + "#" + p);
            }
            FragmentSpec.WindowStep windowStep = new FragmentSpec.WindowStep(
                    win.partitionBy(), win.orderBy(), win.ascending(), win.functions(), memoryLimit, n);
            // ① 每分区一个 MiddleWindowConsumer：own 桶 → 本地窗口 → [窗口后投影层] → 裁回对外列
            //    → 按本层 join 键重哈希 → targetExchange
            for (int p = 0; p < n; p++) {
                boolean[] owned = new boolean[n];
                owned[p] = true;
                fragments.add(new FragmentSpec.MiddleWindowConsumer(
                        fragmentId(queryId, "DWG" + idx, p), layout.ownerOf(p),
                        new FragmentSpec.ExchangeInStep(winExchange + "#" + p, n, innerSlices.size(), owned),
                        windowStep,
                        new FragmentSpec.PartitionStep(targetExchange, targetKeys, n, ownerWorkerIds))
                        .withPostStages(win.postStages(), win.outputColumns()));
            }
            // ② 派生基表 Producer：扫切片 → [窗口前投影层] → 裁回窗口输入列 → 按窗口 PARTITION BY
            //    分区进窗口交换（每分区一个独立交换标识）
            for (int i = 0; i < innerSlices.size(); i++) {
                String wid = workers.get(i % numWorkers).info().workerId();
                fragments.add(new FragmentSpec.Producer(fragmentId(queryId, "DIG" + idx, i), wid,
                        new FragmentSpec.ScanStep(ds.innerRequest().catalog(), innerSlices.get(i)),
                        new FragmentSpec.PartitionStep(winExchange, win.partitionBy(), n, ownerWorkerIds,
                                winPerPartition))
                        .withOutputColumns(win.producerOutputColumns())
                        .withProjectionStages(win.preStages()));
            }
            return;
        }
        String aggExchange = queryId + "-DAG" + idx;
        // 全局聚合（无分组键 ⇒ 恒 1 行）：空键哈希把所有行送进 0 号桶 ⇒ 只有一个消费者真正有数据，
        // 其余消费者空转（还要各自「派发 + 等 partitionEnd」）。故直接只开<b>一个</b>分区/一个消费者
        // （聚合算子空输入时的产出语义与单机那一个算子逐字一致 —— 不引入第二个聚合算子的分歧）。
        boolean globalAgg = isGlobalAgg(ds);
        int aggParts = globalAgg ? 1 : n;
        List<String> perPartition = new ArrayList<>(aggParts);
        for (int p = 0; p < aggParts; p++) {
            perPartition.add(aggExchange + "#" + p);
        }
        // ① 每分区一个 MiddleAggregateConsumer：own 桶 → [CASE 派生列] → 本地聚合 → (HAVING) →
        //    按本层 join 键重哈希（或全局聚合时 REPLICATE 单值广播）→ 推 targetExchange（不回传 Master）
        List<FragmentSpec.AggregationDto> dtos = ds.aggregations().stream()
                .map(FragmentSpec.AggregationDto::of).toList();
        List<CaseProjection> projs = ds.caseProjections() == null ? List.of() : ds.caseProjections();
        FragmentSpec.AggregateStep aggStep =
                new FragmentSpec.AggregateStep(ds.innerKeys(), dtos, projs, memoryLimit, aggParts);
        // 目标分区：CROSS 的 build 侧（全局聚合单值广播）→ REPLICATE 整份复制到全部 n 个桶；
        // 否则按本层 join 键哈希（1 行的全局聚合也会被哈希进唯一正确的桶 —— 对等值派生 join 成立）。
        FragmentSpec.PartitionStep aggTarget = replicate
                ? FragmentSpec.PartitionStep.broadcast(targetExchange, List.of(), n, ownerWorkerIds,
                        FragmentSpec.Distribution.REPLICATE, 0)
                : new FragmentSpec.PartitionStep(targetExchange, targetKeys, n, ownerWorkerIds);
        for (int p = 0; p < aggParts; p++) {
            boolean[] owned = new boolean[aggParts];
            owned[p] = true;
            fragments.add(new FragmentSpec.MiddleAggregateConsumer(
                    fragmentId(queryId, "DAG" + idx, p), layout.ownerOf(p),
                    new FragmentSpec.ExchangeInStep(aggExchange + "#" + p, aggParts, innerSlices.size(), owned),
                    aggStep, aggTarget, ds.havingFilter()));
        }
        // ② 派生基表 Producer：扫切片 → 按分组键分区进聚合交换（每分区一个独立交换标识）
        for (int i = 0; i < innerSlices.size(); i++) {
            String w = workers.get(i % numWorkers).info().workerId();
            fragments.add(new FragmentSpec.Producer(fragmentId(queryId, "DIG" + idx, i), w,
                    new FragmentSpec.ScanStep(ds.innerRequest().catalog(), innerSlices.get(i)),
                    new FragmentSpec.PartitionStep(aggExchange, ds.innerKeys(), aggParts, ownerWorkerIds,
                            perPartition)));
        }
    }

    /**
     * 规划一个<b>join → 二次 shuffle 聚合</b>的执行舞台（非共分区 GROUP BY）：join 链与
     * {@link #planJoinChain} 完全一致（中间层重哈希 + 基表 Producer），唯一差异在最末层 join ——
     * 它不直接回传 Master，而是作为 {@link FragmentSpec.MiddleJoinConsumer} 把 join 输出按
     * <b>分组键</b>重哈希进一个每分区独立的聚合交换，再由每分区一个 {@link FragmentSpec.AggregateConsumer}
     * 做最终聚合后回传 Master。数据流全程留在 Worker：join 行不跨 Master，Master 只收最终组。
     *
     * <pre>
     *  扫描 T0/T1/... ─► Partition(join 键) ─► [中间 join 层重哈希] ─► 最末层 join
     *                                                          └─► Partition(分组键) ─► 每分区 AggregateConsumer ─► Master
     * </pre>
     *
     * <p><b>正确性</b>：分组键经同一 round-robin owner 映射哈希 → 每个分组落唯一 bucket → 唯一
     * {@code AggregateConsumer} 本地聚合即最终结果（co-partitioning 不变量），Master 零合并。
     * 适用场景：分组键 ≠ join 键 / 未覆盖最末层 join 分区键（组跨分区）—— 链式零二次交换
     * （{@code planChainedJoin} / {@code planJoinChain} + followUp）无法覆盖时由 Planner 调用。</p>
     *
     * <p><b>派发顺序（反死锁）</b>：① 每分区 AggregateConsumer（注册聚合交换读端）→
     * ② 最末层 join 的 MiddleJoinConsumer（注册 {@code exchange#N-L/-R} 读端，输出重哈希推聚合交换）→
     * ③ 中间层 MiddleJoinConsumer 逆序 → ④ 基表 Producers（build 先 probe）。</p>
     *
     * @param queryId          所属查询（exchangeId / fragmentId 前缀，查询间隔离）
     * @param workers          参与 Worker（健康节点，非空）
     * @param numPartitions    哈希分区数（应 ≥ worker 数）
     * @param firstCatalog     首个基表 T0 的 catalog / schema / table
     * @param firstLeftKeys    join#1 的 probe（左）键 —— T0 的 join key 列
     * @param firstProbe       T0 的探针连接器
     * @param firstFilter      T0 的单表 WHERE 下推谓词（已去限定符，可 null）
     * @param links            join#1..#(N-1) 的 {@link JoinLink} 列表（个数 ≥ 1）
     * @param memoryLimit      每个溢写算子的内存预算
     * @param groupKeys        GROUP BY 键（分组键；空 = 全局聚合，哈希落单桶单分区）
     * @param aggregations     聚合函数（AggregationSpec）
     * @param caseProjections  聚合输入的 CASE/IF 派生列投影（AggregateConsumer 头先算再聚合，可空）
     */
    public static JoinChainStage planJoinAggregation(String queryId, List<WorkerRegistration> workers,
                                                     int numPartitions,
                                                     String firstCatalog, String firstSchema, String firstTable,
                                                     List<String> firstLeftKeys, DojaoConnector firstProbe,
                                                     String firstFilter,
                                                     List<JoinLink> links, long memoryLimit,
                                                     List<String> groupKeys, List<AggregationSpec> aggregations,
                                                     List<CaseProjection> caseProjections) {
        return planJoinAggregation(queryId, workers, numPartitions, firstCatalog, firstSchema, firstTable,
                firstLeftKeys, firstProbe, firstFilter, links, memoryLimit,
                groupKeys, aggregations, caseProjections, null);
    }

    /** {@link #planJoinAggregation} 的列裁剪重载（{@code firstColumns} 空 = 首表读全列）。 */
    public static JoinChainStage planJoinAggregation(String queryId, List<WorkerRegistration> workers,
                                                     int numPartitions,
                                                     String firstCatalog, String firstSchema, String firstTable,
                                                     List<String> firstLeftKeys, DojaoConnector firstProbe,
                                                     String firstFilter,
                                                     List<JoinLink> links, long memoryLimit,
                                                     List<String> groupKeys, List<AggregationSpec> aggregations,
                                                     List<CaseProjection> caseProjections,
                                                     List<String> firstColumns) {
        return planJoinAggregation(queryId, workers, numPartitions, firstCatalog, firstSchema, firstTable,
                firstLeftKeys, firstProbe, firstFilter, links, memoryLimit, groupKeys, aggregations,
                caseProjections, firstColumns, null);
    }

    /**
     * 完整形态：{@code expand} 非空 = 多维聚合展开（{@code ROLLUP/CUBE/GROUPING SETS}）——
     * 只挂在<b>最末层</b> {@link FragmentSpec.MiddleJoinConsumer} 上（join 输出之后、按分组键重哈希
     * 之前复制行），于是整条 join 链只跑一次、基表只扫一次。
     */
    public static JoinChainStage planJoinAggregation(String queryId, List<WorkerRegistration> workers,
                                                     int numPartitions,
                                                     String firstCatalog, String firstSchema, String firstTable,
                                                     List<String> firstLeftKeys, DojaoConnector firstProbe,
                                                     String firstFilter,
                                                     List<JoinLink> links, long memoryLimit,
                                                     List<String> groupKeys, List<AggregationSpec> aggregations,
                                                     List<CaseProjection> caseProjections,
                                                     List<String> firstColumns,
                                                     FragmentSpec.ExpandStep expand) {
        return planJoinAggregation(queryId, workers, numPartitions, firstCatalog, firstSchema, firstTable,
                firstLeftKeys, firstProbe, firstFilter, links, memoryLimit, groupKeys, aggregations,
                caseProjections, firstColumns, expand, List.of(), null, List.of());
    }

    /**
     * 完整形态：+ GROUP BY 表达式派生键（{@code groupKeyExpressions}，最末层 join 输出上物化后再
     * 按派生键重分区）+ 派生源（{@code sources}，子查询 / CTE 的迷你流水线原样保留，链上 CROSS
     * 环节的 build 侧单值广播同样生效）。
     */
    public static JoinChainStage planJoinAggregation(String queryId, List<WorkerRegistration> workers,
                                                     int numPartitions,
                                                     String firstCatalog, String firstSchema, String firstTable,
                                                     List<String> firstLeftKeys, DojaoConnector firstProbe,
                                                     String firstFilter,
                                                     List<JoinLink> links, long memoryLimit,
                                                     List<String> groupKeys, List<AggregationSpec> aggregations,
                                                     List<CaseProjection> caseProjections,
                                                     List<String> firstColumns,
                                                     FragmentSpec.ExpandStep expand,
                                                     List<GroupKeyExpression> groupKeyExpressions,
                                                     List<DerivedSource> sources) {
        return planJoinAggregation(queryId, workers, numPartitions, firstCatalog, firstSchema, firstTable,
                firstLeftKeys, firstProbe, firstFilter, links, memoryLimit, groupKeys, aggregations,
                caseProjections, firstColumns, expand, groupKeyExpressions, sources, List.of());
    }

    /**
     * 同 {@link #planJoinAggregation}(…, sources) + <b>外连接同名列消歧别名</b>：
     * {@code outputAliases} 由 Worker 在本地 join 之后、按分组键重哈希<b>之前</b>套用，
     * 分组键引用 {@code __jk_<col>_<k>} 时才拿得到正确一侧的列。
     */
    public static JoinChainStage planJoinAggregation(String queryId, List<WorkerRegistration> workers,
                                                     int numPartitions,
                                                     String firstCatalog, String firstSchema, String firstTable,
                                                     List<String> firstLeftKeys, DojaoConnector firstProbe,
                                                     String firstFilter,
                                                     List<JoinLink> links, long memoryLimit,
                                                     List<String> groupKeys, List<AggregationSpec> aggregations,
                                                     List<CaseProjection> caseProjections,
                                                     List<String> firstColumns,
                                                     FragmentSpec.ExpandStep expand,
                                                     List<GroupKeyExpression> groupKeyExpressions,
                                                     List<DerivedSource> sources,
                                                     List<FragmentSpec.JoinAlias> outputAliases) {
        return planJoinAggregation(queryId, workers, numPartitions, firstCatalog, firstSchema, firstTable,
                firstLeftKeys, firstProbe, firstFilter, links, memoryLimit, groupKeys, aggregations,
                caseProjections, firstColumns, expand, groupKeyExpressions, sources, outputAliases, null);
    }

    /**
     * 同 {@link #planJoinAggregation}(…, outputAliases) + <b>二级聚合</b>（{@code followUp}）：
     * 每分区 AggregateConsumer 的本地最终聚合输出后，在同一 Worker 上再跑一次全局 partial 聚合
     * （零交换），每分区只回传 1 行；Master 侧 {@code PartialAggregationMergeOperator} 合并。
     * 用于「分布式 join→聚合」之上再套一个外层全局聚合（如三表 join 内外两层聚合）——
     * 消除把内层全部结果行搬回 Master 单机再聚一次的瓶颈。
     */
    public static JoinChainStage planJoinAggregation(String queryId, List<WorkerRegistration> workers,
                                                     int numPartitions,
                                                     String firstCatalog, String firstSchema, String firstTable,
                                                     List<String> firstLeftKeys, DojaoConnector firstProbe,
                                                     String firstFilter,
                                                     List<JoinLink> links, long memoryLimit,
                                                     List<String> groupKeys, List<AggregationSpec> aggregations,
                                                     List<CaseProjection> caseProjections,
                                                     List<String> firstColumns,
                                                     FragmentSpec.ExpandStep expand,
                                                     List<GroupKeyExpression> groupKeyExpressions,
                                                     List<DerivedSource> sources,
                                                     List<FragmentSpec.JoinAlias> outputAliases,
                                                     FragmentSpec.AggregateStep followUp) {
        return planJoinAggregation(queryId, workers, numPartitions, firstCatalog, firstSchema, firstTable,
                firstLeftKeys, firstProbe, firstFilter, links, memoryLimit, groupKeys, aggregations,
                caseProjections, firstColumns, expand, groupKeyExpressions, sources, outputAliases,
                followUp, null);
    }

    /**
     * 同 {@link #planJoinAggregation}(…, followUp) + <b>join 输出行级过滤</b>（{@code joinFilter}）：
     * 接在<b>最末层</b> {@link FragmentSpec.MiddleJoinConsumer} 的外连接别名之后、展开 / 按分组键
     * 重哈希之前（中间层没有最终 join 列，不挂）。join→WHERE→聚合 的过滤不再让整链回退 Master。
     */
    public static JoinChainStage planJoinAggregation(String queryId, List<WorkerRegistration> workers,
                                                     int numPartitions,
                                                     String firstCatalog, String firstSchema, String firstTable,
                                                     List<String> firstLeftKeys, DojaoConnector firstProbe,
                                                     String firstFilter,
                                                     List<JoinLink> links, long memoryLimit,
                                                     List<String> groupKeys, List<AggregationSpec> aggregations,
                                                     List<CaseProjection> caseProjections,
                                                     List<String> firstColumns,
                                                     FragmentSpec.ExpandStep expand,
                                                     List<GroupKeyExpression> groupKeyExpressions,
                                                     List<DerivedSource> sources,
                                                     List<FragmentSpec.JoinAlias> outputAliases,
                                                     FragmentSpec.AggregateStep followUp,
                                                     String joinFilter) {
        PartitionLayout layout = PartitionLayout.roundRobin(workers, numPartitions);
        int n = layout.numPartitions();
        int numWorkers = workers.size();
        int numJoins = links.size();
        List<String> ownerWorkerIds = layout.ownerWorkerIdsList();

        // 基表切片 / 派生源切片：T0（首个 probe）与 T1..T(N)（各 join 的 build 右表），
        // 各自带单表 WHERE 下推谓词 + 列裁剪；派生源层由 emitDerivedSource 喂入（不直扫）。
        JoinSourcePlan src = planJoinSources(links, sources, firstProbe, firstCatalog, firstSchema,
                firstTable, firstColumns, firstFilter, n);
        List<GroupKeyExpression> gkComputed = groupKeyExpressions == null ? List.of() : groupKeyExpressions;

        // ★全局聚合（无分组键）压缩到单分区：空键的行哈希恒为 0，只会有 0 号桶收到数据。
        //  若仍按 n 个分区派发，1..n-1 号 AggregateConsumer 收到 0 行 → emitEmptyInput 各补一行
        //  (count=0/sum=NULL)，AbstractDistributedOperator 原样转发 ⇒ 最终结果多出 n-1 行假数据；
        //  同时全部 join 行挤进单个桶/单台 Worker，其余消费者空转（与 planAggregation 同口径）。
        int aggParts = groupKeys.isEmpty() ? 1 : n;

        // 聚合交换：每分区独立交换标识（发送端按桶路由到对应分区的独立接收端，镜像 planAggregation）
        String aggExchange = queryId + "-JAGG";
        List<String> aggPerPartitionExchanges = new ArrayList<>(aggParts);
        for (int p = 0; p < aggParts; p++) {
            aggPerPartitionExchanges.add(aggExchange + "#" + p);
        }
        List<FragmentSpec.AggregationDto> dtos = aggregations.stream()
                .map(FragmentSpec.AggregationDto::of).toList();
        List<CaseProjection> projs = caseProjections == null ? List.of() : caseProjections;

        List<FragmentSpec> fragments = new ArrayList<>();

        // 1. 每分区一个 AggregateConsumer（先派发，注册聚合交换读端）→ 回传 Master（terminal consumer）。
        //    发送方 = numWorkers 个最末层 MiddleJoinConsumer（每个对全部桶发 complete）。
        FragmentSpec.AggregateStep aggStep = new FragmentSpec.AggregateStep(
                groupKeys, dtos, projs, memoryLimit, aggParts);
        for (int p = 0; p < aggParts; p++) {
            String workerId = layout.ownerOf(p);
            boolean[] owned = new boolean[aggParts];
            owned[p] = true;
            FragmentSpec.AggregateConsumer consumer = new FragmentSpec.AggregateConsumer(
                    fragmentId(queryId, "JAG", p), workerId,
                    new FragmentSpec.ExchangeInStep(aggExchange + "#" + p, aggParts, numWorkers, owned),
                    aggStep);
            // 二级聚合（外层全局聚合下沉）：紧随本地最终聚合输出执行，每分区只回传 1 行 partial。
            // ★numPartitions 必须与本地聚合一致：二级聚合按上游页的 pid 分槽，槽数组小了越界。
            if (followUp != null) {
                consumer = consumer.withFollowUp(followUp.numPartitions() == aggParts ? followUp
                        : followUp.withNumPartitions(aggParts));
            }
            fragments.add(consumer);
        }

        // 2. 最末层 join（join#N）→ MiddleJoinConsumer：join 输出按分组键重哈希 → 推聚合交换（不回传 Master）。
        JoinLink last = links.get(numJoins - 1);
        String lastLeftExchange = queryId + "-J" + numJoins + "-L";
        String lastRightExchange = queryId + "-J" + numJoins + "-R";
        // 单 join：左交换发送方 = T0 来源发送方；多 join：发送方 = numWorkers 个中间层
        int lastLeftSenders = (numJoins == 1) ? src.firstSenders() : numWorkers;
        for (int w = 0; w < numWorkers; w++) {
            String workerId = workers.get(w).info().workerId();
            FragmentSpec.ExchangeInStep leftIn = new FragmentSpec.ExchangeInStep(
                    lastLeftExchange, n, lastLeftSenders, layout.ownedMask(workerId));
            FragmentSpec.ExchangeInStep rightIn = new FragmentSpec.ExchangeInStep(
                    lastRightExchange, n, src.rightSenderCounts()[numJoins], layout.ownedMask(workerId));
            FragmentSpec.JoinStep joinStep = new FragmentSpec.JoinStep(
                    last.leftKeys(), last.rightKeys(), last.joinType(), memoryLimit, n, last.algorithm(),
                    declaredFieldsFor(last, sourceAt(sources, numJoins)),
                    leftFieldsForChain(numJoins, firstCatalog, firstSchema, firstTable, firstColumns,
                            firstProbe, links, sources))
                    .withOnFilters(last.onLeftFilter(), last.onRightFilter());
            // 外连接同名列消歧：必须在按分组键重哈希之前套用（分组键可能引用 __jk_<col>_<k>）。
            if (outputAliases != null && !outputAliases.isEmpty()) {
                joinStep = joinStep.withOutputAliases(outputAliases);
            }
            FragmentSpec.PartitionStep nextPartition = new FragmentSpec.PartitionStep(
                    aggExchange, groupKeys, aggParts, ownerWorkerIds, aggPerPartitionExchanges);
            // ★GROUP BY 表达式派生键：join 输出上先物化派生列，再按派生键重哈希（分组键是派生名）。
            // ★多维聚合展开只挂最末层：join 链 / 基表扫描都只做一次，展开后按 (维度…, gid) 重哈希
            FragmentSpec.MiddleJoinConsumer lastJoin = new FragmentSpec.MiddleJoinConsumer(
                    fragmentId(queryId, "JMG", numJoins, w), workerId,
                    leftIn, rightIn, joinStep, nextPartition);
            if (!gkComputed.isEmpty()) {
                lastJoin = lastJoin.withNextComputed(gkComputed);
            }
            // join 输出行级过滤：过滤看到完整宽行（含 __jk_* 别名），且在展开 / 重哈希之前执行
            if (joinFilter != null && !joinFilter.isBlank()) {
                lastJoin = lastJoin.withFilterAfterJoin(joinFilter);
            }
            fragments.add(expand == null ? lastJoin : lastJoin.withExpand(expand));
        }

        // 3. 中间层 MiddleJoinConsumer（join#(N-1) → join#1 逆序）：join#k 输出按下一层左键重哈希推走
        for (int k = numJoins - 1; k >= 1; k--) {
            JoinLink link = links.get(k - 1);
            JoinLink next = links.get(k);
            String leftExchange = queryId + "-J" + k + "-L";
            String rightExchange = queryId + "-J" + k + "-R";
            String nextLeftExchange = queryId + "-J" + (k + 1) + "-L";
            int leftSenders = (k == 1) ? src.firstSenders() : numWorkers;
            int rightSenders = src.rightSenderCounts()[k];
            for (int w = 0; w < numWorkers; w++) {
                String workerId = workers.get(w).info().workerId();
                FragmentSpec.ExchangeInStep leftIn = new FragmentSpec.ExchangeInStep(
                        leftExchange, n, leftSenders, layout.ownedMask(workerId));
                FragmentSpec.ExchangeInStep rightIn = new FragmentSpec.ExchangeInStep(
                        rightExchange, n, rightSenders, layout.ownedMask(workerId));
                FragmentSpec.JoinStep joinStep = new FragmentSpec.JoinStep(
                        link.leftKeys(), link.rightKeys(), link.joinType(), memoryLimit, n, link.algorithm(),
                        declaredFieldsFor(link, sourceAt(sources, k)),
                        leftFieldsForChain(k, firstCatalog, firstSchema, firstTable, firstColumns,
                                firstProbe, links, sources))
                        .withOnFilters(link.onLeftFilter(), link.onRightFilter())
                        .withOutputAliases(link.outputAliases());
                // ★左分区键：普通哈希 join = leftKeys；末层 CROSS 无 join 键 ⇒ 左表全列打散
                FragmentSpec.PartitionStep nextPartition = new FragmentSpec.PartitionStep(
                        nextLeftExchange, next.leftPartitionKeys(), n, ownerWorkerIds);
                fragments.add(new FragmentSpec.MiddleJoinConsumer(
                        fragmentId(queryId, "MJ", k, w), workerId, leftIn, rightIn, joinStep, nextPartition));
            }
        }

        // 4. 各层来源（build(右) 先于 probe(左)）：基表 Producer / 派生源流水线（子查询 / CTE）
        emitJoinSources(fragments, queryId, links, sources, src, firstCatalog, firstLeftKeys,
                layout, workers, numWorkers, n, ownerWorkerIds, memoryLimit);

        // 回传 Master 的 terminal consumer 数 = aggParts（全局聚合压缩后只有 1 个 AggregateConsumer）
        return new JoinChainStage(fragments, aggParts, layout.ownerWorkerIds());
    }

    /**
     * 规划一个<b>join → 二次 shuffle 聚合 → 窗口</b>的执行舞台（聚合 + 窗口两级<b>全下沉 Worker</b>）：
     * 聚合段与 {@link #planJoinAggregation} 完全一致（join 链中间层重哈希 + 基表 Producer + 最末层
     * {@code MiddleJoinConsumer} 按<b>分组键</b>重哈希进每分区聚合交换），唯一差异在聚合终点 —— 不再
     * 回传 Master：每分区一个<b>非终端</b> {@code MiddleAggregateConsumer} 本地聚合后按<b>窗口
     * PARTITION BY</b>再重哈希推一个窗口交换，由每 Worker 一个终端 {@code WindowConsumer} 收齐 →
     * 本地窗口排序 + 逐行计算 → 回传 Master（或带 sink 就地写走，数据不回 Master）。
     *
     * <pre>
     * 扫描 T0/T1/... ─► Partition(join 键) ─► [中间 join 层重哈希] ─► 最末层 join
     *     └─► Partition(分组键) ─► MiddleAggregateConsumer(聚合) ─► Partition(窗口键) ─► WindowConsumer ─► Master/sink
     * </pre>
     *
     * <p><b>正确性</b>：分组键与窗口键各自经同一 round-robin owner 映射哈希 → 每个分组落唯一桶做完整
     * 聚合、每个窗口键落唯一桶做本地排序即该键完整窗口（co-partitioning 不变量），Master 零合并。
     * 全局窗口（空 PARTITION BY）：空键哈希恒 0 → 全落 pid 0 → worker 0 单分区全局排序（已知边界，
     * 全局排序本质不可并行，与既有 {@code planWindowChain} 语义一致）。</p>
     *
     * <p><b>派发顺序（反死锁）</b>：① 每 Worker WindowConsumer（注册窗口交换读端）→ ② 每分区
     * MiddleAggregateConsumer（注册聚合交换读端，输出重哈希推窗口交换）→ ③ 最末层 join 的
     * MiddleJoinConsumer（注册 join 交换读端）→ ④ 中间层逆序 → ⑤ 基表 Producers（build 先 probe）。</p>
     *
     * <p><b>单组形态</b>：直接使用调用方持有的 {@link FragmentSpec.WindowStep}，不做
     * {@code (partitionBy, orderBy, ascending, functions)} 拆解再重建 —— 拆解会静默丢掉
     * {@code filter} / {@code computed} / {@code outputColumns}（Planner 窗口过滤下推把
     * {@code WHERE rk <= N} 写进 {@code step.filter()}，重建则下推失效；表达式键的合成列同样丢失）。
     */
    public static JoinChainStage planJoinAggregateWindow(String queryId, List<WorkerRegistration> workers,
                                                         int numPartitions,
                                                         String firstCatalog, String firstSchema, String firstTable,
                                                         List<String> firstLeftKeys, DojaoConnector firstProbe,
                                                         String firstFilter,
                                                         List<JoinLink> links, long memoryLimit,
                                                         List<String> groupKeys, List<AggregationSpec> aggregations,
                                                         List<CaseProjection> caseProjections,
                                                         List<String> firstColumns,
                                                         FragmentSpec.WindowStep windowStep,
                                                         String havingFilter,
                                                         List<GroupKeyExpression> groupKeyExpressions) {
        return planJoinAggregateWindow(queryId, workers, numPartitions, firstCatalog, firstSchema,
                firstTable, firstLeftKeys, firstProbe, firstFilter, links, memoryLimit, groupKeys,
                aggregations, caseProjections, firstColumns, windowStep, havingFilter,
                groupKeyExpressions, null, null);
    }

    /** {@link #planJoinAggregateWindow} + <b>二次 shuffle 聚合尾</b>（末组窗口输出按分组键重哈希）。 */
    public static JoinChainStage planJoinAggregateWindow(String queryId, List<WorkerRegistration> workers,
                                                         int numPartitions,
                                                         String firstCatalog, String firstSchema, String firstTable,
                                                         List<String> firstLeftKeys, DojaoConnector firstProbe,
                                                         String firstFilter,
                                                         List<JoinLink> links, long memoryLimit,
                                                         List<String> groupKeys, List<AggregationSpec> aggregations,
                                                         List<CaseProjection> caseProjections,
                                                         List<String> firstColumns,
                                                         FragmentSpec.WindowStep windowStep,
                                                         String havingFilter,
                                                         List<GroupKeyExpression> groupKeyExpressions,
                                                         FragmentSpec.AggregateStep tailAggregate,
                                                         String tailFilter) {
        // 分区数按舞台归一（其余字段整步透传，filter/computed/outputColumns 不丢）。
        int n = Math.max(1, numPartitions);
        FragmentSpec.WindowStep step = windowStep.numPartitions() == n
                ? windowStep : windowStep.withNumPartitions(n);
        return planJoinAggregateWindowCore(queryId, workers, numPartitions,
                firstCatalog, firstSchema, firstTable, firstLeftKeys, firstProbe, firstFilter,
                links, memoryLimit, groupKeys, aggregations, caseProjections,
                List.of(step), List.of(queryId + "-AW"), firstColumns, havingFilter,
                groupKeyExpressions, null, tailAggregate, tailFilter);
    }

    /**
     * 规划一个<b>多窗口分组</b>的「join → 聚合 → 窗口链」舞台：聚合结果留在 Worker，依次经过各组
     * 窗口，组间按下一组键重分区（不回传 Master）。
     *
     * <pre>
     * 扫描 T0/T1/... ─► Partition(join 键) ─► [中间 join 层] ─► 最末层 join ─► Partition(分组键)
     *     ─► MiddleAggregateConsumer(聚合) ─► Partition(窗口#0 键) ─► 窗口#0
     *     ─► Partition(窗口#1 键) ─► 窗口#1 ─► … ─► 末窗口回传 Master/sink
     * </pre>
     *
     * <p><b>派发顺序（反死锁）</b>：① 终端 WindowConsumer → ② 中间窗口层逆序 → ③ 每分区
     * MiddleAggregateConsumer → ④ 最末层 join → ⑤ 中间 join 层逆序 → ⑥ 基表 Producers。</p>
     */
    public static JoinChainStage planJoinAggregateWindowChain(String queryId,
                                                              List<WorkerRegistration> workers,
                                                              int numPartitions,
                                                              String firstCatalog, String firstSchema,
                                                              String firstTable,
                                                              List<String> firstLeftKeys, DojaoConnector firstProbe,
                                                              String firstFilter,
                                                              List<JoinLink> links, long memoryLimit,
                                                              List<String> groupKeys,
                                                              List<AggregationSpec> aggregations,
                                                              List<CaseProjection> caseProjections,
                                                              List<String> firstColumns,
                                                              List<FragmentSpec.WindowStep> windowSteps) {
        return planJoinAggregateWindowChain(queryId, workers, numPartitions, firstCatalog, firstSchema,
                firstTable, firstLeftKeys, firstProbe, firstFilter, links, memoryLimit, groupKeys,
                aggregations, caseProjections, firstColumns, windowSteps, null, List.of(), null, null);
    }

    /** {@link #planJoinAggregateWindowChain} + HAVING 下沉 + GROUP BY 表达式派生键。 */
    public static JoinChainStage planJoinAggregateWindowChain(String queryId,
                                                              List<WorkerRegistration> workers,
                                                              int numPartitions,
                                                              String firstCatalog, String firstSchema,
                                                              String firstTable,
                                                              List<String> firstLeftKeys, DojaoConnector firstProbe,
                                                              String firstFilter,
                                                              List<JoinLink> links, long memoryLimit,
                                                              List<String> groupKeys,
                                                              List<AggregationSpec> aggregations,
                                                              List<CaseProjection> caseProjections,
                                                              List<String> firstColumns,
                                                              List<FragmentSpec.WindowStep> windowSteps,
                                                              String havingFilter,
                                                              List<GroupKeyExpression> groupKeyExpressions) {
        return planJoinAggregateWindowChain(queryId, workers, numPartitions, firstCatalog, firstSchema,
                firstTable, firstLeftKeys, firstProbe, firstFilter, links, memoryLimit, groupKeys,
                aggregations, caseProjections, firstColumns, windowSteps, havingFilter,
                groupKeyExpressions, null, null);
    }

    /** {@link #planJoinAggregateWindowChain} + <b>二次 shuffle 聚合尾</b>（末组窗口输出按分组键重哈希）。 */
    public static JoinChainStage planJoinAggregateWindowChain(String queryId,
                                                              List<WorkerRegistration> workers,
                                                              int numPartitions,
                                                              String firstCatalog, String firstSchema,
                                                              String firstTable,
                                                              List<String> firstLeftKeys, DojaoConnector firstProbe,
                                                              String firstFilter,
                                                              List<JoinLink> links, long memoryLimit,
                                                              List<String> groupKeys,
                                                              List<AggregationSpec> aggregations,
                                                              List<CaseProjection> caseProjections,
                                                              List<String> firstColumns,
                                                              List<FragmentSpec.WindowStep> windowSteps,
                                                              String havingFilter,
                                                              List<GroupKeyExpression> groupKeyExpressions,
                                                              FragmentSpec.AggregateStep tailAggregate,
                                                              String tailFilter) {
        if (windowSteps == null || windowSteps.isEmpty()) {
            throw new IllegalArgumentException("planJoinAggregateWindowChain: windowSteps 不能为空");
        }
        List<String> exchanges = new ArrayList<>(windowSteps.size());
        for (int i = 0; i < windowSteps.size(); i++) exchanges.add(queryId + "-AW" + i);
        return planJoinAggregateWindowCore(queryId, workers, numPartitions,
                firstCatalog, firstSchema, firstTable, firstLeftKeys, firstProbe, firstFilter,
                links, memoryLimit, groupKeys, aggregations, caseProjections,
                windowSteps, exchanges, firstColumns, havingFilter, groupKeyExpressions, null,
                tailAggregate, tailFilter);
    }

    private static JoinChainStage planJoinAggregateWindowCore(String queryId,
                                                              List<WorkerRegistration> workers,
                                                              int numPartitions,
                                                              String firstCatalog, String firstSchema,
                                                              String firstTable,
                                                              List<String> firstLeftKeys, DojaoConnector firstProbe,
                                                              String firstFilter,
                                                              List<JoinLink> links, long memoryLimit,
                                                              List<String> groupKeys,
                                                              List<AggregationSpec> aggregations,
                                                              List<CaseProjection> caseProjections,
                                                              List<FragmentSpec.WindowStep> windowSteps,
                                                              List<String> windowExchangeIds,
                                                              List<String> firstColumns,
                                                              String havingFilter,
                                                              List<GroupKeyExpression> groupKeyExpressions,
                                                              List<DerivedSource> sources,
                                                              FragmentSpec.AggregateStep tailAggregate,
                                                              String tailFilter) {
        PartitionLayout layout = PartitionLayout.roundRobin(workers, numPartitions);
        int n = layout.numPartitions();
        int numWorkers = workers.size();
        int numJoins = links.size();
        int stepsCount = windowSteps.size();
        List<String> ownerWorkerIds = layout.ownerWorkerIdsList();
        List<GroupKeyExpression> gkComputed = groupKeyExpressions == null ? List.of() : groupKeyExpressions;

        // 基表切片 / 派生源切片（同 planJoinAggregation）：T0（首个 probe）与 T1..T(N)（各 join 的 build 右表）
        JoinSourcePlan src = planJoinSources(links, sources, firstProbe, firstCatalog, firstSchema,
                firstTable, firstColumns, firstFilter, n);

        // ★全局聚合（无分组键）压缩到单分区（同 planJoinAggregation）：空键哈希恒 0，
        //  否则其余聚合消费者各补一行 count=0/sum=NULL 假数据流入窗口段。
        int aggParts = groupKeys.isEmpty() ? 1 : n;

        // 聚合交换（每分区独立）+ 窗口交换（每组一个）
        String aggExchange = queryId + "-JAGG";
        List<String> aggPerPartitionExchanges = new ArrayList<>(aggParts);
        for (int p = 0; p < aggParts; p++) {
            aggPerPartitionExchanges.add(aggExchange + "#" + p);
        }
        List<FragmentSpec.AggregationDto> dtos = aggregations.stream()
                .map(FragmentSpec.AggregationDto::of).toList();
        List<CaseProjection> projs = caseProjections == null ? List.of() : caseProjections;

        List<FragmentSpec> fragments = new ArrayList<>();

        // 二次 shuffle 聚合尾：末组窗口改成中间层（窗口输出按分组键重哈希），聚合终端先派发
        //（每个分组整组落唯一分区 → 该分区 AggregateConsumer 的完整聚合即最终结果）。
        AggregationTail tail = tailAggregate == null ? null
                : planAggregationTail(queryId, workers, n, tailAggregate.keyColumns(), tailAggregate,
                        "JAWAGG", "JAWAG", numWorkers);
        if (tail != null) {
            fragments.addAll(tail.terminals());
        }

        // 1. 末组窗口：每 Worker 一个终端 WindowConsumer（先派发，注册窗口交换读端）→ 回传 Master /
        //    就地写。窗口交换发送方 = 前一层（首组为 aggParts 个 MiddleAggregateConsumer，其余为 Worker 数）。
        //    带聚合尾时改为中间层：本地窗口输出按分组键重哈希推聚合交换（不回传 Master）。
        for (int w = 0; w < numWorkers; w++) {
            String workerId = workers.get(w).info().workerId();
            FragmentSpec.ExchangeInStep in = new FragmentSpec.ExchangeInStep(
                    windowExchangeIds.get(stepsCount - 1), n,
                    stepsCount == 1 ? aggParts : numWorkers, layout.ownedMask(workerId));
            fragments.add(tail == null
                    ? new FragmentSpec.WindowConsumer(fragmentId(queryId, "AWC", w), workerId,
                            in, windowSteps.get(stepsCount - 1))
                    : appendTailFilter(new FragmentSpec.MiddleWindowConsumer(
                            fragmentId(queryId, "AWC", w), workerId,
                            in, windowSteps.get(stepsCount - 1), tail.partitionStep()), tailFilter));
        }

        // 2. 中间窗口层（逆序）：own 桶 → 本地窗口 → 按下一组键重哈希。
        for (int i = stepsCount - 2; i >= 0; i--) {
            FragmentSpec.PartitionStep next = new FragmentSpec.PartitionStep(
                    windowExchangeIds.get(i + 1), windowSteps.get(i + 1).partitionBy(), n, ownerWorkerIds);
            for (int w = 0; w < numWorkers; w++) {
                String workerId = workers.get(w).info().workerId();
                fragments.add(new FragmentSpec.MiddleWindowConsumer(
                        fragmentId(queryId, "MW", i, w), workerId,
                        new FragmentSpec.ExchangeInStep(windowExchangeIds.get(i), n,
                                i == 0 ? aggParts : numWorkers, layout.ownedMask(workerId)),
                        windowSteps.get(i), next)
                        .withNextComputed(windowSteps.get(i + 1).computed()));
            }
        }

        // 3. 每分区一个 MiddleAggregateConsumer（派发 ownerOf(p)，注册聚合交换读端）：own 桶 → 本地
        //    聚合 →(HAVING 过滤)→ 按首组窗口键重哈希推窗口交换（不回传 Master）。
        //    聚合交换发送方 = numWorkers 个最末层 join。
        FragmentSpec.AggregateStep aggStep = new FragmentSpec.AggregateStep(
                groupKeys, dtos, projs, memoryLimit, aggParts);
        for (int p = 0; p < aggParts; p++) {
            String workerId = layout.ownerOf(p);
            boolean[] owned = new boolean[aggParts];
            owned[p] = true;
            fragments.add(new FragmentSpec.MiddleAggregateConsumer(fragmentId(queryId, "MAW", p), workerId,
                    new FragmentSpec.ExchangeInStep(aggExchange + "#" + p, aggParts, numWorkers, owned),
                    aggStep,
                    new FragmentSpec.PartitionStep(windowExchangeIds.get(0),
                            windowSteps.get(0).partitionBy(), n, ownerWorkerIds),
                    havingFilter, windowSteps.get(0).computed()));
        }

        // 4. 最末层 join（join#N）→ MiddleJoinConsumer：join 输出按分组键重哈希 → 推聚合交换（不回传 Master）
        JoinLink last = links.get(numJoins - 1);
        String lastLeftExchange = queryId + "-J" + numJoins + "-L";
        String lastRightExchange = queryId + "-J" + numJoins + "-R";
        int lastLeftSenders = (numJoins == 1) ? src.firstSenders() : numWorkers;
        for (int w = 0; w < numWorkers; w++) {
            String workerId = workers.get(w).info().workerId();
            FragmentSpec.ExchangeInStep leftIn = new FragmentSpec.ExchangeInStep(
                    lastLeftExchange, n, lastLeftSenders, layout.ownedMask(workerId));
            FragmentSpec.ExchangeInStep rightIn = new FragmentSpec.ExchangeInStep(
                    lastRightExchange, n, src.rightSenderCounts()[numJoins], layout.ownedMask(workerId));
            FragmentSpec.JoinStep joinStep = new FragmentSpec.JoinStep(
                    last.leftKeys(), last.rightKeys(), last.joinType(), memoryLimit, n, last.algorithm(),
                    declaredFieldsFor(last, sourceAt(sources, numJoins)),
                    leftFieldsForChain(numJoins, firstCatalog, firstSchema, firstTable, firstColumns,
                            firstProbe, links, sources))
                    .withOnFilters(last.onLeftFilter(), last.onRightFilter());
            FragmentSpec.PartitionStep nextPartition = new FragmentSpec.PartitionStep(
                    aggExchange, groupKeys, aggParts, ownerWorkerIds, aggPerPartitionExchanges);
            FragmentSpec.MiddleJoinConsumer lastJoin = new FragmentSpec.MiddleJoinConsumer(
                    fragmentId(queryId, "JMG", numJoins, w), workerId, leftIn, rightIn, joinStep, nextPartition);
            if (!gkComputed.isEmpty()) {
                lastJoin = lastJoin.withNextComputed(gkComputed);
            }
            fragments.add(lastJoin);
        }

        // 5. 中间层 MiddleJoinConsumer（join#(N-1) → join#1 逆序）：join#k 输出按下一层左键重哈希推走
        for (int k = numJoins - 1; k >= 1; k--) {
            JoinLink link = links.get(k - 1);
            JoinLink next = links.get(k);
            String leftExchange = queryId + "-J" + k + "-L";
            String rightExchange = queryId + "-J" + k + "-R";
            String nextLeftExchange = queryId + "-J" + (k + 1) + "-L";
            int leftSenders = (k == 1) ? src.firstSenders() : numWorkers;
            int rightSenders = src.rightSenderCounts()[k];
            for (int w = 0; w < numWorkers; w++) {
                String workerId = workers.get(w).info().workerId();
                FragmentSpec.ExchangeInStep leftIn = new FragmentSpec.ExchangeInStep(
                        leftExchange, n, leftSenders, layout.ownedMask(workerId));
                FragmentSpec.ExchangeInStep rightIn = new FragmentSpec.ExchangeInStep(
                        rightExchange, n, rightSenders, layout.ownedMask(workerId));
                FragmentSpec.JoinStep joinStep = new FragmentSpec.JoinStep(
                        link.leftKeys(), link.rightKeys(), link.joinType(), memoryLimit, n, link.algorithm(),
                        declaredFieldsFor(link, sourceAt(sources, k)),
                        leftFieldsForChain(k, firstCatalog, firstSchema, firstTable, firstColumns,
                                firstProbe, links, sources))
                        .withOnFilters(link.onLeftFilter(), link.onRightFilter())
                        .withOutputAliases(link.outputAliases());
                FragmentSpec.PartitionStep nextPartition = new FragmentSpec.PartitionStep(
                        nextLeftExchange, next.leftPartitionKeys(), n, ownerWorkerIds);
                fragments.add(new FragmentSpec.MiddleJoinConsumer(
                        fragmentId(queryId, "MJ", k, w), workerId, leftIn, rightIn, joinStep, nextPartition));
            }
        }

        // 6. 各层来源（build(右) 先于 probe(左)）：基表 Producer / 派生源流水线（子查询 / CTE）
        emitJoinSources(fragments, queryId, links, sources, src, firstCatalog, firstLeftKeys,
                layout, workers, numWorkers, n, ownerWorkerIds, memoryLimit);

        // 回传 Master 的 terminal consumer 数 = numWorkers（每 Worker 一个 WindowConsumer）；
        // 带聚合尾时 = 聚合终端数（窗口终端已改为中间层，不回传）。
        return new JoinChainStage(fragments, tail == null ? numWorkers : tail.finalConsumerCount(),
                layout.ownerWorkerIds());
    }

    /**
     * 规划一个 GROUP BY 聚合的分布式执行舞台（单交换）：扫表 → 按聚合 key 哈希分区 →
     * 归属 Worker 本地聚合 → 回传 Master。owner 映射与同查询其他 shuffle 完全一致。
     *
     * <p><b>每分区一个消费者</b>（消费端并行度 = 分区数，不与 Worker 数绑定）：分区 pid 的
     * AggregateConsumer 派发到 {@code layout.ownerOf(pid)}、只收自己这一个桶（单 bit 归属掩码，
     * 其余桶构造即结束、零内存），每分区独立交换标识（{@code exchange + "#" + pid}）。这样
     * 分区数据量自始至终贯穿同一并行度 —— 上游开几个分区，聚合评估就有几个并行消费者
     * （collect-evaluate 型每分区独立调 sidecar，Python 进程数跟分区数据走，而非跟 Worker 数走）。</p>
     *
     * <p><b>{@code scanParallelism} 与 {@code numPartitions} 刻意分开</b>：切片数是<b>扫描</b>的
     * 并行度，桶数是<b>聚合</b>的并行度，两者不必相等。全局聚合（无分组键）的行哈希恒为 0 ⇒
     * 只会有 0 号桶收到数据，此时把 {@code numPartitions} 压到 1（见 Planner）能免掉 n-1 个
     * 收不到任何数据、却仍要逐个派发并等 {@code partitionEnd} 的空消费者（实测 8 消费者 / 3 Worker
     * 下这段空转尾巴约 6.7s）；但扫描仍应按真实并行度切片 —— 若跟着压到 1，切片数也退化成 1，
     * 读又变回单线程串行。</p>
     */
    public static DistributedStage planAggregation(String queryId, List<WorkerRegistration> workers,
                                                   int numPartitions, int scanParallelism,
                                                   ReadRequest baseRequest,
                                                   List<String> keyColumns, List<AggregationSpec> aggregations,
                                                   List<CaseProjection> caseProjections,
                                                   List<GroupKeyExpression> groupKeyExpressions,
                                                   long memoryLimit, DojaoConnector probe) {
        return planAggregation(queryId, workers, numPartitions, scanParallelism, baseRequest, keyColumns,
                aggregations, caseProjections, groupKeyExpressions, memoryLimit, probe, null, null);
    }

    /**
     * 带多维聚合展开的形态：{@code expand} 非空时每个 Producer 在扫描（与 GROUP BY 派生列）之后、
     * 按分组键哈希分区之前插一层 {@code ExpandOperator} —— 表只扫一次，各维度组合由放大后的行
     * 在聚合端分开（{@code __grouping_id} 是分组键的一部分）。
     */
    public static DistributedStage planAggregation(String queryId, List<WorkerRegistration> workers,
                                                   int numPartitions, int scanParallelism,
                                                   ReadRequest baseRequest,
                                                   List<String> keyColumns, List<AggregationSpec> aggregations,
                                                   List<CaseProjection> caseProjections,
                                                   List<GroupKeyExpression> groupKeyExpressions,
                                                   long memoryLimit, DojaoConnector probe,
                                                   FragmentSpec.ExpandStep expand) {
        return planAggregation(queryId, workers, numPartitions, scanParallelism, baseRequest, keyColumns,
                aggregations, caseProjections, groupKeyExpressions, memoryLimit, probe, null, expand);
    }

    /** 带二级聚合（外层全局聚合下沉）的完整形态；{@code followUp == null} 等价于不带二级聚合。 */
    public static DistributedStage planAggregation(String queryId, List<WorkerRegistration> workers,
                                                   int numPartitions, int scanParallelism,
                                                   ReadRequest baseRequest,
                                                   List<String> keyColumns, List<AggregationSpec> aggregations,
                                                   List<CaseProjection> caseProjections,
                                                   List<GroupKeyExpression> groupKeyExpressions,
                                                   long memoryLimit, DojaoConnector probe,
                                                   FragmentSpec.AggregateStep followUp) {
        return planAggregation(queryId, workers, numPartitions, scanParallelism, baseRequest, keyColumns,
                aggregations, caseProjections, groupKeyExpressions, memoryLimit, probe, followUp, null);
    }

    /** 完整形态：二级聚合 + 多维聚合展开。 */
    public static DistributedStage planAggregation(String queryId, List<WorkerRegistration> workers,
                                                   int numPartitions, int scanParallelism,
                                                   ReadRequest baseRequest,
                                                   List<String> keyColumns, List<AggregationSpec> aggregations,
                                                   List<CaseProjection> caseProjections,
                                                   List<GroupKeyExpression> groupKeyExpressions,
                                                   long memoryLimit, DojaoConnector probe,
                                                   FragmentSpec.AggregateStep followUp,
                                                   FragmentSpec.ExpandStep expand) {
        PartitionLayout layout = PartitionLayout.roundRobin(workers, numPartitions);
        int n = layout.numPartitions();
        String exchange = queryId + "-AGG";
        // 每分区独立交换标识：发送端按桶路由到对应分区的独立接收端（consumer 与 partition 一一对应）
        List<String> perPartitionExchanges = new ArrayList<>(n);
        for (int p = 0; p < n; p++) {
            perPartitionExchanges.add(exchange + "#" + p);
        }

        // 切片按「扫描并行度」规划，不按桶数：桶数可能被压到 1（全局聚合），但数据仍要多路并行读。
        // 消费者侧的 numSenders 取 slices.size()，与此处必须一致。
        List<ScanSlice> slices = planSlices(probe, baseRequest, scanParallelism);
        List<FragmentSpec> producers = new ArrayList<>();
        // 生产者落点：桶数 > 1 时生产者写「全部桶」，落哪台都有远程份，按 Worker 轮转铺开读并行度即可；
        // 桶数 = 1（全局聚合）时全部行只进 0 号桶，生产者落「非归属 Worker」= 整片数据跨进程走 Flight
        // （发送侧逐格 transferTo + 接收侧 copyPage，实测比同机 LocalExchangeChannel 零拷贝慢约 5×）
        // —— 故与唯一消费者同机，读并行度照样按切片数保留（同机多片段 = 多线程读）。
        String soleOwner = n == 1 ? layout.ownerOf(0) : null;
        for (int i = 0; i < slices.size(); i++) {
            String w = soleOwner != null ? soleOwner : workers.get(i % workers.size()).info().workerId();
            FragmentSpec.Producer producer = new FragmentSpec.Producer(fragmentId(queryId, "PA", i), w,
                    new FragmentSpec.ScanStep(baseRequest.catalog(), slices.get(i)),
                    new FragmentSpec.PartitionStep(exchange, keyColumns, n,
                            layout.ownerWorkerIdsList(), perPartitionExchanges),
                    groupKeyExpressions);
            producers.add(expand == null ? producer : producer.withExpand(expand));
        }

        List<FragmentSpec> consumers = new ArrayList<>();
        for (int p = 0; p < n; p++) {
            String workerId = layout.ownerOf(p);
            // 单分区归属掩码：该消费者只收自己这个分区（其余桶立即结束、零内存）
            boolean[] owned = new boolean[n];
            owned[p] = true;
            List<FragmentSpec.AggregationDto> dtos = aggregations.stream()
                    .map(FragmentSpec.AggregationDto::of).toList();
            FragmentSpec.AggregateConsumer consumer = new FragmentSpec.AggregateConsumer(
                    fragmentId(queryId, "CA", p), workerId,
                    new FragmentSpec.ExchangeInStep(exchange + "#" + p, n, slices.size(), owned),
                    new FragmentSpec.AggregateStep(keyColumns, dtos, caseProjections, memoryLimit, n));
            // 二级聚合（外层全局聚合下沉）：紧随本地聚合输出执行，每分区只回传 1 行 partial。
            // ★numPartitions 必须与本地聚合一致：二级聚合按上游页的 pid 分槽，槽数组小了越界。
            if (followUp != null) {
                consumer = consumer.withFollowUp(followUp.numPartitions() == n ? followUp
                        : followUp.withNumPartitions(n));
            }
            consumers.add(consumer);
        }
        // 每分区一个 AggregateConsumer，全部终端回传。
        return new DistributedStage(layout.ownerWorkerIds(), consumers, producers, consumers.size());
    }

    /**
     * 规划一个<b>裸表聚合 → 窗口</b>的执行舞台（聚合 + 窗口两级<b>全下沉 Worker</b>）：聚合段与
     * {@link #planAggregation} 一致（扫表 → 按分组键哈希分区 → 每分区独立聚合交换），唯一差异在
     * 聚合终点 —— 不再回传 Master：每分区一个<b>非终端</b> {@code MiddleAggregateConsumer} 本地
     * 聚合后按<b>窗口 PARTITION BY</b>再重哈希推一个窗口交换，由每 Worker 一个终端
     * {@code WindowConsumer} 收齐 → 本地窗口排序 + 逐行计算 → 回传 Master（或带 sink 就地写走）。
     *
     * <pre>
     * 扫表(WHERE) ─► Partition(分组键) ─► MiddleAggregateConsumer(聚合) ─► Partition(窗口键) ─► WindowConsumer ─► Master/sink
     * </pre>
     *
     * <p><b>正确性</b>：分组键与窗口键各自经同一 round-robin owner 映射哈希 → 每个分组落唯一桶做完整
     * 聚合、每个窗口键落唯一桶做本地排序即该键完整窗口（co-partitioning 不变量），Master 零合并。
     * 全局窗口（空 PARTITION BY）：空键哈希恒 0 → 全落 pid 0 → worker 0 单分区全局排序（已知边界）。</p>
     *
     * <p><b>派发顺序（反死锁）</b>：① 每 Worker WindowConsumer（注册窗口交换读端）→ ② 每分区
     * MiddleAggregateConsumer（注册聚合交换读端，输出重哈希推窗口交换）→ ③ 基表 Producers。</p>
     *
     * <p><b>单组形态</b>：直接使用调用方持有的 {@link FragmentSpec.WindowStep}，不做
     * {@code (partitionBy, orderBy, ascending, functions)} 拆解再重建 —— 拆解会静默丢掉
     * {@code filter} / {@code computed} / {@code outputColumns}（Planner 窗口过滤下推把
     * {@code WHERE rk <= N} 写进 {@code step.filter()}，重建则下推失效；表达式键的合成列同样丢失）。
     */
    public static JoinChainStage planAggregateWindow(String queryId, List<WorkerRegistration> workers,
                                                     int numPartitions, ReadRequest baseRequest,
                                                     List<String> keyColumns, List<AggregationSpec> aggregations,
                                                     List<CaseProjection> caseProjections, long memoryLimit,
                                                     DojaoConnector probe,
                                                     FragmentSpec.WindowStep windowStep,
                                                     String havingFilter,
                                                     List<GroupKeyExpression> groupKeyExpressions) {
        return planAggregateWindow(queryId, workers, numPartitions, baseRequest, keyColumns, aggregations,
                caseProjections, memoryLimit, probe, windowStep, havingFilter, groupKeyExpressions,
                null, null);
    }

    /** {@link #planAggregateWindow} + <b>二次 shuffle 聚合尾</b>（窗口输出之上的终态聚合留在 Worker）。 */
    public static JoinChainStage planAggregateWindow(String queryId, List<WorkerRegistration> workers,
                                                     int numPartitions, ReadRequest baseRequest,
                                                     List<String> keyColumns, List<AggregationSpec> aggregations,
                                                     List<CaseProjection> caseProjections, long memoryLimit,
                                                     DojaoConnector probe,
                                                     FragmentSpec.WindowStep windowStep,
                                                     String havingFilter,
                                                     List<GroupKeyExpression> groupKeyExpressions,
                                                     FragmentSpec.AggregateStep tailAggregate,
                                                     String tailFilter) {
        // 分区数按舞台归一（其余字段整步透传，filter/computed/outputColumns 不丢）。
        int n = Math.max(1, numPartitions);
        FragmentSpec.WindowStep step = windowStep.numPartitions() == n
                ? windowStep : windowStep.withNumPartitions(n);
        return planAggregateWindowCore(queryId, workers, numPartitions, baseRequest,
                keyColumns, aggregations, caseProjections, memoryLimit, probe,
                List.of(step), List.of(queryId + "-AW"), havingFilter, groupKeyExpressions,
                tailAggregate, tailFilter);
    }

    /**
     * 规划一个<b>多窗口分组</b>的「裸表聚合 → 窗口链」舞台：聚合结果不落 Master，在 Worker 上
     * 依次经过各组窗口，组间按下一组键重分区。
     *
     * <pre>
     * 扫表 ─► Partition(分组键) ─► MiddleAggregateConsumer(聚合) ─► Partition(窗口#0 键) ─► 窗口#0
     *      ─► Partition(窗口#1 键) ─► 窗口#1 ─► … ─► 末窗口回传 Master/sink
     * </pre>
     *
     * <p><b>派发顺序（反死锁）</b>：① 终端 WindowConsumer → ② 中间窗口层逆序 → ③ 每分区
     * MiddleAggregateConsumer → ④ 基表 Producers。</p>
     */
    public static JoinChainStage planAggregateWindowChain(String queryId, List<WorkerRegistration> workers,
                                                          int numPartitions, ReadRequest baseRequest,
                                                          List<String> keyColumns, List<AggregationSpec> aggregations,
                                                          List<CaseProjection> caseProjections, long memoryLimit,
                                                          DojaoConnector probe,
                                                          List<FragmentSpec.WindowStep> windowSteps) {
        return planAggregateWindowChain(queryId, workers, numPartitions, baseRequest, keyColumns,
                aggregations, caseProjections, memoryLimit, probe, windowSteps, null, List.of(), null, null);
    }

    /** {@link #planAggregateWindowChain} + HAVING 下沉 + GROUP BY 表达式派生键。 */
    public static JoinChainStage planAggregateWindowChain(String queryId, List<WorkerRegistration> workers,
                                                          int numPartitions, ReadRequest baseRequest,
                                                          List<String> keyColumns, List<AggregationSpec> aggregations,
                                                          List<CaseProjection> caseProjections, long memoryLimit,
                                                          DojaoConnector probe,
                                                          List<FragmentSpec.WindowStep> windowSteps,
                                                          String havingFilter,
                                                          List<GroupKeyExpression> groupKeyExpressions) {
        return planAggregateWindowChain(queryId, workers, numPartitions, baseRequest, keyColumns,
                aggregations, caseProjections, memoryLimit, probe, windowSteps, havingFilter,
                groupKeyExpressions, null, null);
    }

    /** {@link #planAggregateWindowChain} + <b>二次 shuffle 聚合尾</b>（末组窗口输出按分组键重哈希）。 */
    public static JoinChainStage planAggregateWindowChain(String queryId, List<WorkerRegistration> workers,
                                                          int numPartitions, ReadRequest baseRequest,
                                                          List<String> keyColumns, List<AggregationSpec> aggregations,
                                                          List<CaseProjection> caseProjections, long memoryLimit,
                                                          DojaoConnector probe,
                                                          List<FragmentSpec.WindowStep> windowSteps,
                                                          String havingFilter,
                                                          List<GroupKeyExpression> groupKeyExpressions,
                                                          FragmentSpec.AggregateStep tailAggregate,
                                                          String tailFilter) {
        if (windowSteps == null || windowSteps.isEmpty()) {
            throw new IllegalArgumentException("planAggregateWindowChain: windowSteps 不能为空");
        }
        List<String> exchanges = new ArrayList<>(windowSteps.size());
        for (int i = 0; i < windowSteps.size(); i++) exchanges.add(queryId + "-AW" + i);
        return planAggregateWindowCore(queryId, workers, numPartitions, baseRequest,
                keyColumns, aggregations, caseProjections, memoryLimit, probe, windowSteps, exchanges,
                havingFilter, groupKeyExpressions, tailAggregate, tailFilter);
    }

    private static JoinChainStage planAggregateWindowCore(String queryId, List<WorkerRegistration> workers,
                                                          int numPartitions, ReadRequest baseRequest,
                                                          List<String> keyColumns, List<AggregationSpec> aggregations,
                                                          List<CaseProjection> caseProjections, long memoryLimit,
                                                          DojaoConnector probe,
                                                          List<FragmentSpec.WindowStep> windowSteps,
                                                          List<String> windowExchangeIds,
                                                          String havingFilter,
                                                          List<GroupKeyExpression> groupKeyExpressions,
                                                          FragmentSpec.AggregateStep tailAggregate,
                                                          String tailFilter) {
        PartitionLayout layout = PartitionLayout.roundRobin(workers, numPartitions);
        int n = layout.numPartitions();
        int numWorkers = workers.size();
        int k = windowSteps.size();
        List<String> ownerWorkerIds = layout.ownerWorkerIdsList();
        String aggExchange = queryId + "-AGG";
        // 每分区独立聚合交换（镜像 planAggregation）：发送端按桶路由到对应分区的独立接收端
        List<String> perPartitionExchanges = new ArrayList<>(n);
        for (int p = 0; p < n; p++) {
            perPartitionExchanges.add(aggExchange + "#" + p);
        }
        List<FragmentSpec.AggregationDto> dtos = aggregations.stream()
                .map(FragmentSpec.AggregationDto::of).toList();
        List<CaseProjection> projs = caseProjections == null ? List.of() : caseProjections;

        List<ScanSlice> slices = planSlices(probe, baseRequest, n);
        List<FragmentSpec> fragments = new ArrayList<>();

        // 二次 shuffle 聚合尾：末组窗口改成中间层（窗口输出按分组键重哈希），聚合终端先派发
        //（每个分组整组落唯一分区 → 该分区 AggregateConsumer 的完整聚合即最终结果）。
        AggregationTail tail = tailAggregate == null ? null
                : planAggregationTail(queryId, workers, n, tailAggregate.keyColumns(), tailAggregate,
                        "AWAGG", "AWAG", numWorkers);
        if (tail != null) {
            fragments.addAll(tail.terminals());
        }

        // 1. 末组窗口：每 Worker 一个终端 WindowConsumer（先派发，注册窗口交换读端）→ 回传 Master /
        //    就地写。窗口交换发送方 = 前一层（首组为 n 个 MiddleAggregateConsumer，其余为 Worker 数）。
        //    带聚合尾时改为中间层：本地窗口输出按分组键重哈希推聚合交换（不回传 Master）。
        for (int w = 0; w < numWorkers; w++) {
            String workerId = workers.get(w).info().workerId();
            FragmentSpec.ExchangeInStep in = new FragmentSpec.ExchangeInStep(
                    windowExchangeIds.get(k - 1), n, k == 1 ? n : numWorkers,
                    layout.ownedMask(workerId));
            fragments.add(tail == null
                    ? new FragmentSpec.WindowConsumer(fragmentId(queryId, "AWC", w), workerId,
                            in, windowSteps.get(k - 1))
                    : appendTailFilter(new FragmentSpec.MiddleWindowConsumer(
                            fragmentId(queryId, "AWC", w), workerId,
                            in, windowSteps.get(k - 1), tail.partitionStep()), tailFilter));
        }

        // 2. 中间窗口层（逆序）：own 桶 → 本地窗口 → 按下一组键重哈希。
        for (int i = k - 2; i >= 0; i--) {
            FragmentSpec.PartitionStep next = new FragmentSpec.PartitionStep(
                    windowExchangeIds.get(i + 1), windowSteps.get(i + 1).partitionBy(), n, ownerWorkerIds);
            for (int w = 0; w < numWorkers; w++) {
                String workerId = workers.get(w).info().workerId();
                fragments.add(new FragmentSpec.MiddleWindowConsumer(
                        fragmentId(queryId, "MW", i, w), workerId,
                        new FragmentSpec.ExchangeInStep(windowExchangeIds.get(i), n,
                                i == 0 ? n : numWorkers, layout.ownedMask(workerId)),
                        windowSteps.get(i), next)
                        .withNextComputed(windowSteps.get(i + 1).computed()));
            }
        }

        // 3. 每分区一个 MiddleAggregateConsumer（派发 ownerOf(p)）：own 桶 → 本地聚合 →
        //    按首组窗口键重哈希推窗口交换（不回传 Master）。单桶归属掩码 + 独立交换标识（镜像 planAggregation）。
        FragmentSpec.AggregateStep aggStep = new FragmentSpec.AggregateStep(keyColumns, dtos, projs, memoryLimit, n);
        for (int p = 0; p < n; p++) {
            String workerId = layout.ownerOf(p);
            boolean[] owned = new boolean[n];
            owned[p] = true;
            fragments.add(new FragmentSpec.MiddleAggregateConsumer(fragmentId(queryId, "MAW", p), workerId,
                    new FragmentSpec.ExchangeInStep(aggExchange + "#" + p, n, slices.size(), owned),
                    aggStep,
                    new FragmentSpec.PartitionStep(windowExchangeIds.get(0),
                            windowSteps.get(0).partitionBy(), n, ownerWorkerIds),
                    havingFilter, windowSteps.get(0).computed()));
        }

        // 4. 基表 Producers（后派发）：扫切片 → [GROUP BY 表达式派生列] → 按分组键哈希分区
        //    → 推聚合交换（路由到每分区独立接收端）
        for (int i = 0; i < slices.size(); i++) {
            String w = workers.get(i % numWorkers).info().workerId();
            fragments.add(new FragmentSpec.Producer(fragmentId(queryId, "PA", i), w,
                    new FragmentSpec.ScanStep(baseRequest.catalog(), slices.get(i)),
                    new FragmentSpec.PartitionStep(aggExchange, keyColumns, n, ownerWorkerIds,
                            perPartitionExchanges),
                    groupKeyExpressions == null ? List.of() : groupKeyExpressions));
        }

        // 回传 Master 的 terminal consumer 数 = numWorkers（每 Worker 一个 WindowConsumer）；
        // 带聚合尾时 = 聚合终端数（窗口终端已改为中间层，不回传）。
        return new JoinChainStage(fragments, tail == null ? numWorkers : tail.finalConsumerCount(),
                layout.ownerWorkerIds());
    }

    /**
     * 规划一个 <b>UNION distinct 的去重舞台</b>（Master 侧全列去重的分布式化，消除最后一处
     * Master 单机聚合）：<b>无 Producer 片段</b> —— 发送方恒为 Master。Master 端 UnionAllOperator
     * 把两腿对齐成统一规范列名后，由 DistributedUnionDistinctOperator 按全部输出列哈希分区，经
     * Master→Worker 数据直推把每个桶路由到对应分区的独立接收端；接收端 = 每分区一个
     * {@link FragmentSpec.AggregateConsumer}（空聚合 = 全列 DISTINCT，每组一行），本地去重后回传 Master。
     *
     * <pre>
     *  两腿扫描 ─► Master UnionAll（列名对齐, pid=0）─► 按全列哈希分区 ─(Master 直推)─►
     *     每分区 AggregateConsumer（空聚合 = DISTINCT）─► Master
     * </pre>
     *
     * <p><b>正确性</b>：同一元组按全列哈希恒落唯一桶 → 唯一 AggregateConsumer 本地去重即该元组
     * 的完整去重，各分区去重结果并集 = 全局 distinct（co-partitioning 不变量）。Master 不持有
     * 去重态，只在数据路径上做无状态路由转发（有界在途批缓冲）。</p>
     *
     * <p><b>每分区一个消费者</b>（镜像 {@link #planAggregation}）：分区 p 的数据经交换
     * {@code exchange + "#" + p} 路由到 {@code ownerOf(p)}，只收自己这一个桶（单 bit 归属掩码）；
     * {@code numSenders = 1} = Master 泵是唯一发送方（收齐它一个 complete 即 partitionEnd）。</p>
     *
     * @param queryId       所属查询（exchangeId / fragmentId 前缀，查询间隔离）
     * @param workers       参与 Worker（健康节点，非空）
     * @param numPartitions 哈希分区数（应 ≥ worker 数）
     * @param keyColumns    全部输出列（UNION distinct 的逐行去重键 = 规范 union 输出列）
     * @param memoryLimit   每个 AggregateConsumer 的溢写内存预算
     */
    public static UnionDistinctStage planUnionDistinct(String queryId, List<WorkerRegistration> workers,
                                                       int numPartitions, List<String> keyColumns,
                                                       long memoryLimit) {
        PartitionLayout layout = PartitionLayout.roundRobin(workers, numPartitions);
        int n = layout.numPartitions();
        String exchange = queryId + "-UD";
        // 每分区独立交换标识（镜像 planAggregation）：Master 泵按桶路由到对应分区的独立接收端
        List<String> perPartitionExchanges = new ArrayList<>(n);
        for (int p = 0; p < n; p++) {
            perPartitionExchanges.add(exchange + "#" + p);
        }

        List<FragmentSpec> fragments = new ArrayList<>();
        // 空聚合 = DISTINCT：以全部输出列作分组键、聚合列为空，即"每组一行"（NULL 视为同一组）
        FragmentSpec.AggregateStep aggStep =
                new FragmentSpec.AggregateStep(keyColumns, List.of(), memoryLimit, n);
        for (int p = 0; p < n; p++) {
            String workerId = layout.ownerOf(p);
            boolean[] owned = new boolean[n];
            owned[p] = true;
            fragments.add(new FragmentSpec.AggregateConsumer(fragmentId(queryId, "UD", p), workerId,
                    new FragmentSpec.ExchangeInStep(exchange + "#" + p, n, /*numSenders=*/1, owned),
                    aggStep));
        }
        return new UnionDistinctStage(fragments, n, layout.ownerWorkerIds(), perPartitionExchanges);
    }

    /**
     * 通用<b>二次 shuffle 聚合尾</b>（任何分布式载体通用）：载体终端输出按 GROUP BY 键重哈希进
     * 一个每分区独立的聚合交换，由每分区一个 {@link FragmentSpec.AggregateConsumer} 做<b>终态</b>
     * 聚合后回传 Master。与 {@code planJoinAggregation} 的聚合尾段同一套机制（每分区独立交换标识
     * + 单桶归属掩码），区别只在交换 / 片段标识前缀，避免同一查询内撞名。
     *
     * <p><b>正确性</b>：分组键经同一 round-robin owner 映射哈希 → 每个分组落唯一桶 → 唯一
     * {@code AggregateConsumer} 本地完整聚合即该分组最终结果（co-partitioning 不变量），
     * Master 零合并。对不可 partial 合并的聚合（collect* / avg / count(distinct)）同样成立。</p>
     *
     * <p><b>全局聚合</b>（{@code groupKeys} 空）压缩到单分区：空键哈希恒 0，只会有 0 号桶收到
     * 数据；若按 n 个分区派发，其余分区收到 0 行会补空行假数据。</p>
     *
     * @param numSenders 上游会向聚合交换 complete 的发送方数（= 载体终端片段数）
     */
    public static AggregationTail planAggregationTail(String queryId, List<WorkerRegistration> workers,
                                                      int numPartitions, List<String> groupKeys,
                                                      FragmentSpec.AggregateStep aggregate,
                                                      String exchangeTag, String fragmentTag,
                                                      int numSenders) {
        PartitionLayout layout = PartitionLayout.roundRobin(workers, numPartitions);
        int n = layout.numPartitions();
        int aggParts = groupKeys.isEmpty() ? 1 : n;
        String aggExchange = queryId + "-" + exchangeTag;
        List<String> perPartitionExchanges = new ArrayList<>(aggParts);
        for (int p = 0; p < aggParts; p++) {
            perPartitionExchanges.add(aggExchange + "#" + p);
        }
        FragmentSpec.AggregateStep step = aggregate.numPartitions() == aggParts
                ? aggregate : aggregate.withNumPartitions(aggParts);
        List<FragmentSpec> terminals = new ArrayList<>(aggParts);
        for (int p = 0; p < aggParts; p++) {
            boolean[] owned = new boolean[aggParts];
            owned[p] = true;
            terminals.add(new FragmentSpec.AggregateConsumer(fragmentId(queryId, fragmentTag, p),
                    layout.ownerOf(p),
                    new FragmentSpec.ExchangeInStep(aggExchange + "#" + p, aggParts, numSenders, owned),
                    step));
        }
        FragmentSpec.PartitionStep partitionStep = new FragmentSpec.PartitionStep(
                aggExchange, List.copyOf(groupKeys), aggParts,
                layout.ownerWorkerIdsList(), perPartitionExchanges);
        return new AggregationTail(partitionStep, List.copyOf(terminals), aggParts);
    }

    /**
     * 规划一个<b>多窗口分组链</b>的分布式执行舞台（裸表扫描源）：
     *
     * <pre>
     * 扫表 ─► Partition(窗口#0 键) ─► 窗口#0 ─► Partition(窗口#1 键) ─► 窗口#1
     *      ─► ... ─► 末窗口回传 Master/sink
     * </pre>
     *
     * <p>每个窗口分组都是独立的一次重分区 + Worker 本地排序；相邻分组之间只付一次交换，
     * 数据不回 Master。配置在 {@code windowSteps} 里，顺序即 SELECT 中首次出现顺序。</p>
     *
     * <p><b>派发顺序（反死锁）</b>：① 终端 WindowConsumer → ② 中间窗口层逆序 → ③ 扫描 Producers。</p>
     */
    public static DistributedStage planWindowChain(String queryId, List<WorkerRegistration> workers,
                                                   int numPartitions, ReadRequest baseRequest,
                                                   List<FragmentSpec.WindowStep> windowSteps,
                                                   DojaoConnector probe) {
        return planWindowChain(queryId, workers, numPartitions, baseRequest, windowSteps, probe,
                null, null, null);
    }

    /**
     * {@link #planWindowChain} + <b>二次 shuffle 聚合尾</b>（外层聚合不可 partial 合并 / 分组键
     * 不覆盖末组窗口分区键时的通用兜底）：
     *
     * <pre>
     *  扫表 ─► Partition(窗口键) ─► [中间窗口层…] ─► 末组窗口（改为 MiddleWindowConsumer）
     *       ─► Partition(分组键) ─► 每分区 AggregateConsumer（终态聚合）─► Master
     * </pre>
     *
     * <p>末组窗口不再直接回传 Master：窗口输出按 <b>GROUP BY 键</b>重哈希进聚合交换，每个分组整组
     * 落在唯一分区，{@code AggregateConsumer} 本地聚合即<b>最终结果</b>（不是 partial），Master 零
     * 合并。因此 {@code collect_ordered_list} / {@code collect_map} / {@code avg} /
     * {@code count(distinct)} 等不可合并聚合同样正确；数据流全程留在 Worker。</p>
     *
     * <p>派发顺序：① 聚合终端（注册聚合交换读端）→ ② 末组窗口中间层 → ③ 中间窗口层逆序 →
     * ④ 扫描 Producers。</p>
     *
     * @param tailAggregate 二次聚合（{@code keyColumns} = GROUP BY 键；空键 = 全局聚合压缩到单分区）；
     *                      null = 旧行为（末组窗口直接回传 Master）
     * @param tailComputed  分组键表达式合成列（末组窗口输出上、重哈希前物化；可空）
     * @param tailFilter    窗口输出行级过滤（窗口计算之后、重哈希之前执行；可空）
     */
    public static DistributedStage planWindowChain(String queryId, List<WorkerRegistration> workers,
                                                   int numPartitions, ReadRequest baseRequest,
                                                   List<FragmentSpec.WindowStep> windowSteps,
                                                   DojaoConnector probe,
                                                   FragmentSpec.AggregateStep tailAggregate,
                                                   List<GroupKeyExpression> tailComputed,
                                                   String tailFilter) {
        if (windowSteps == null || windowSteps.isEmpty()) {
            throw new IllegalArgumentException("planWindowChain: windowSteps 不能为空");
        }
        PartitionLayout layout = PartitionLayout.roundRobin(workers, numPartitions);
        int n = layout.numPartitions();
        int numWorkers = workers.size();
        // 整步透传，但分区数按舞台归一：Worker 槽数组必须与交换分区数一致。
        List<FragmentSpec.WindowStep> ws = new ArrayList<>(windowSteps.size());
        for (FragmentSpec.WindowStep s : windowSteps) {
            ws.add(s.numPartitions() == n ? s : s.withNumPartitions(n));
        }
        int k = ws.size();

        List<ScanSlice> slices = planSlices(probe, baseRequest, n);

        List<FragmentSpec> consumers = new ArrayList<>();
        // 二次 shuffle 聚合尾：末组窗口改成中间层（窗口输出按分组键重哈希），聚合终端先派发
        //（每个分组整组落唯一分区 → 该分区 AggregateConsumer 的完整聚合即最终结果）。
        AggregationTail tail = tailAggregate == null ? null
                : planAggregationTail(queryId, workers, n, tailAggregate.keyColumns(), tailAggregate,
                        "WAGG", "WAG", numWorkers);
        if (tail != null) {
            consumers.addAll(tail.terminals());
        }
        // 末窗口：终端，每 Worker 一个（带聚合尾时改为中间层 + 重分区）
        for (int w = 0; w < numWorkers; w++) {
            String workerId = workers.get(w).info().workerId();
            FragmentSpec.ExchangeInStep in = new FragmentSpec.ExchangeInStep(
                    windowExchange(queryId, k - 1), n,
                    k == 1 ? slices.size() : numWorkers, layout.ownedMask(workerId));
            if (tail == null) {
                consumers.add(new FragmentSpec.WindowConsumer(fragmentId(queryId, "CW", w), workerId,
                        in, ws.get(k - 1)));
            } else {
                consumers.add(appendTailFilter(new FragmentSpec.MiddleWindowConsumer(
                        fragmentId(queryId, "CW", w), workerId,
                        in, ws.get(k - 1), tail.partitionStep())
                        .withNextComputed(tailComputed == null ? List.of() : tailComputed), tailFilter));
            }
        }
        // 中间窗口层（逆序）：own 桶 → 本地窗口 → 按下一组键重哈希
        for (int i = k - 2; i >= 0; i--) {
            FragmentSpec.PartitionStep next = new FragmentSpec.PartitionStep(
                    windowExchange(queryId, i + 1), ws.get(i + 1).partitionBy(),
                    n, layout.ownerWorkerIdsList());
            for (int w = 0; w < numWorkers; w++) {
                String workerId = workers.get(w).info().workerId();
                consumers.add(new FragmentSpec.MiddleWindowConsumer(
                        fragmentId(queryId, "MW", i, w), workerId,
                        new FragmentSpec.ExchangeInStep(windowExchange(queryId, i), n,
                                i == 0 ? slices.size() : numWorkers, layout.ownedMask(workerId)),
                        ws.get(i), next)
                        .withNextComputed(ws.get(i + 1).computed()));
            }
        }

        List<FragmentSpec> producers = new ArrayList<>();
        for (int i = 0; i < slices.size(); i++) {
            String w = workers.get(i % numWorkers).info().workerId();
            producers.add(new FragmentSpec.Producer(fragmentId(queryId, "PW", i), w,
                    new FragmentSpec.ScanStep(baseRequest.catalog(), slices.get(i)),
                    new FragmentSpec.PartitionStep(windowExchange(queryId, 0),
                            ws.get(0).partitionBy(), n, layout.ownerWorkerIdsList()),
                    // 首组窗口键含表达式：扫描端在哈希分区前物化合成列
                    ws.get(0).computed()));
        }
        // 只有终端片段（CW* WindowConsumer 或聚合尾 WAG*）上报 FragmentFinished；中间层不回传。
        return new DistributedStage(layout.ownerWorkerIds(), consumers, producers,
                tail == null ? numWorkers : tail.finalConsumerCount());
    }

    /**
     * 规划一个 <b>UNION ALL 之上的多窗口分组链</b>的分布式执行舞台（<b>无 Producer 片段</b>）：
     *
     * <pre>
     *  Master UnionAll（列名对齐）─► 按窗口#0 键哈希分区 ─(Master 直推)─► 窗口#0
     *      ─► Partition(窗口#1 键) ─► 窗口#1 ─► ... ─► 末窗口回传 Master/sink
     * </pre>
     *
     * <p>与 {@link #planWindowChain} 的接收端结构完全同构（终端 WindowConsumer / 中间窗口层逆序 /
     * 可选二次 shuffle 聚合尾），区别只在发送端：不是扫描切片 Producer，而是 Master 泵按首组键
     * 哈希直推 —— 首组交换的发送方数 = 1（Master 泵是唯一发送方）。</p>
     *
     * <p><b>派发顺序（反死锁）</b>：① 聚合尾终端 → ② 终端 WindowConsumer → ③ 中间窗口层逆序 →
     * ④（调用方）开 Master 泵推送。泵须在接收端全部派发后启动（接收端先注册读端）。</p>
     *
     * @param tailAggregate 二次聚合（{@code keyColumns} = GROUP BY 键；空键 = 全局聚合压缩到单分区）；
     *                      null = 末组窗口直接回传
     * @param tailFilter    窗口输出行级过滤（窗口计算之后、重哈希之前执行；可空）
     */
    public static UnionWindowStage planUnionWindowChain(String queryId, List<WorkerRegistration> workers,
                                                        int numPartitions,
                                                        List<FragmentSpec.WindowStep> windowSteps,
                                                        FragmentSpec.AggregateStep tailAggregate,
                                                        String tailFilter) {
        if (windowSteps == null || windowSteps.isEmpty()) {
            throw new IllegalArgumentException("planUnionWindowChain: windowSteps 不能为空");
        }
        PartitionLayout layout = PartitionLayout.roundRobin(workers, numPartitions);
        int n = layout.numPartitions();
        int numWorkers = workers.size();
        List<FragmentSpec.WindowStep> ws = new ArrayList<>(windowSteps.size());
        for (FragmentSpec.WindowStep s : windowSteps) {
            ws.add(s.numPartitions() == n ? s : s.withNumPartitions(n));
        }
        int k = ws.size();

        List<FragmentSpec> consumers = new ArrayList<>();
        // 二次 shuffle 聚合尾：末组窗口改成中间层（窗口输出按分组键重哈希），聚合终端先派发
        //（每个分组整组落唯一分区 → 该分区 AggregateConsumer 的完整聚合即最终结果）。
        AggregationTail tail = tailAggregate == null ? null
                : planAggregationTail(queryId, workers, n, tailAggregate.keyColumns(), tailAggregate,
                        "UWG", "UWC", numWorkers);
        if (tail != null) {
            consumers.addAll(tail.terminals());
        }
        // 末窗口：终端，每 Worker 一个（带聚合尾时改为中间层 + 重分区）。
        // 首组交换的发送方 = 唯一 Master 泵；后续各组 = 前一中间层的每 Worker 发送方。
        for (int w = 0; w < numWorkers; w++) {
            String workerId = workers.get(w).info().workerId();
            FragmentSpec.ExchangeInStep in = new FragmentSpec.ExchangeInStep(
                    windowExchange(queryId, k - 1), n,
                    k == 1 ? 1 : numWorkers, layout.ownedMask(workerId));
            if (tail == null) {
                consumers.add(new FragmentSpec.WindowConsumer(fragmentId(queryId, "UCW", w), workerId,
                        in, ws.get(k - 1)));
            } else {
                consumers.add(appendTailFilter(new FragmentSpec.MiddleWindowConsumer(
                        fragmentId(queryId, "UCW", w), workerId,
                        in, ws.get(k - 1), tail.partitionStep()), tailFilter));
            }
        }
        // 中间窗口层（逆序）：own 桶 → 本地窗口 → 按下一组键重哈希
        for (int i = k - 2; i >= 0; i--) {
            FragmentSpec.PartitionStep next = new FragmentSpec.PartitionStep(
                    windowExchange(queryId, i + 1), ws.get(i + 1).partitionBy(),
                    n, layout.ownerWorkerIdsList());
            for (int w = 0; w < numWorkers; w++) {
                String workerId = workers.get(w).info().workerId();
                consumers.add(new FragmentSpec.MiddleWindowConsumer(
                        fragmentId(queryId, "UMW", i, w), workerId,
                        new FragmentSpec.ExchangeInStep(windowExchange(queryId, i), n,
                                i == 0 ? 1 : numWorkers, layout.ownedMask(workerId)),
                        ws.get(i), next)
                        .withNextComputed(ws.get(i + 1).computed()));
            }
        }

        // Master 泵：按首组窗口键（或合成列）哈希 → 各桶路由到归属 Worker 的窗口交换。
        // 各桶共用同一交换标识（每 Worker 一个窗口消费者，按 owned 掩码收自己的桶）。
        FragmentSpec.PartitionStep pumpStep = new FragmentSpec.PartitionStep(
                windowExchange(queryId, 0), ws.get(0).partitionBy(), n,
                layout.ownerWorkerIdsList(),
                Collections.nCopies(n, windowExchange(queryId, 0)));
        // 只有终端片段（UCW* WindowConsumer 或聚合尾 UWC*）上报 FragmentFinished；中间层不回传。
        return new UnionWindowStage(List.copyOf(consumers), pumpStep,
                tail == null ? numWorkers : tail.finalConsumerCount());
    }

    /**
     * 把窗口后置过滤追加为终端 {@code MiddleWindowConsumer} 的后置投影阶段（窗口计算之后、
     * 按分组键重哈希之前执行；{@code null} / 空串原样返回）。
     *
     * <p>窗口链 → Filter → 聚合下沉用：外层 WHERE 引用基表列时不能推到窗口之前（会改变
     * {@code row_number} 等函数的语义），只能挂在终端窗口片段上。过滤先于重哈希还能减少交换量。</p>
     */
    private static FragmentSpec.MiddleWindowConsumer appendTailFilter(
            FragmentSpec.MiddleWindowConsumer c, String filter) {
        if (filter == null || filter.isBlank()) return c;
        List<FragmentSpec.ProjectionStage> stages = new ArrayList<>(c.postStages());
        stages.add(new FragmentSpec.ProjectionStage(List.of(), filter, List.of()));
        return c.withPostStages(stages, c.outputColumns());
    }

    /**
     * 规划一个<b>派生表分布式 join</b>（派生表 = 单表 GROUP BY，可作 join 的<b>任一 SQL 侧</b>）的执行舞台。
     * 派生表一侧整条链路 —— 扫派生基表（含内层 WHERE 下推）→ 按分组键分区 → 每分区本地聚合 →
     * （派生内层 HAVING：聚合输出行级过滤）→ 按派生表 join 键重哈希分区 —— <b>全部留在 Worker</b>，
     * 只有最终 join 输出回传 Master（唯一一次跨 Master 的数据）。SQL 另一侧 = 裸表（peer），
     * 扫表 → 按 peer join 键分区 → 进同一 join。
     *
     * <pre>
     *  扫 派生基表(WHERE) ─► Partition(分组键) ─► 本地聚合 ─(HAVING)─► Partition(派生 join 键) ─┐
     *                                                                                   ├─► 每 Worker 本地 join ─► Master
     *  扫 peer 表(WHERE) ────► Partition(peer join 键) ────────────────────────────────────┘
     * </pre>
     *
     * <p>两关系按 <b>SQL 顺序</b>进 HashJoinOperator 的两个通道（SQL 左 → operator 左 / probe，
     * SQL 右 → operator 右 / build）：join 键顺序、输出列顺序、LEFT/RIGHT/FULL 空值扩展语义全部
     * 与单机一致 —— 派生表在 LEFT 或 RIGHT 只改变它落在哪个通道、交换名取哪侧（{@code -DL} /
     * {@code -DR} 固定 = SQL 左 / SQL 右侧关系的最终流，{@code derivedOnLeft} 决定派生流在哪个名字上）。</p>
     *
     * <p>全部 shuffle 共用同一 round-robin owner 映射（co-partitioning 不变量）：join 键 == 分组键时
     * 聚合后的重哈希是<b>恒等</b>（每行哈希回原分区，全走本地自桶、零跨机）；跨键时是真实 re-shuffle
     * —— 统一模型覆盖两种情形。派生表一侧的 join 键须为该派生体输出列（分组键或聚合输出列），由调用方校验。</p>
     *
     * <p><b>派发顺序（反死锁）</b>：① 最终 join Consumer（注册左右读端）→ ② MiddleAggregateConsumer
     * 按分区（同步注册各聚合交换读端，聚合结果重哈希推派生流）→ ③ 喂 join build 侧的 Producer 先于
     * probe 侧 —— 派生流是 build 侧（派生在 SQL 右）时先派生基表后 peer 表，peer 表是 build 侧
     * （派生在 SQL 左）时反之 —— join 先 build 完再 probe，无阻塞死锁。</p>
     *
     * @param queryId          所属查询（exchangeId / fragmentId 前缀，查询间隔离）
     * @param workers          参与 Worker（健康节点，非空）
     * @param numPartitions    哈希分区数（应 ≥ worker 数）
     * @param derivedOnLeft    true → 派生表是 SQL 左侧关系（operator probe 侧）；false → SQL 右侧（build 侧）
     * @param innerRequest     派生表基表扫描请求（已列裁剪 + 派生内层 WHERE 下推）
     * @param innerKeys        派生表聚合分组键（= 派生基表分区键）
     * @param aggregations     派生表聚合函数（AggregationSpec，输出列名 = 派生体输出列）
     * @param innerProbe       派生基表探针连接器（分区规划用）
     * @param derivedJoinKeys  派生表一侧的 join 键（ON 条件中引用派生体输出的列）
     * @param havingFilter     派生内层 HAVING 谓词（已做聚合→输出列名替换、列 ∈ 聚合输出，可 null）
     * @param peerCatalog      peer（裸表）侧 catalog / schema / table
     * @param peerKeys         peer 表 join 键
     * @param peerProbe        peer 表探针连接器
     * @param peerFilter       peer 表单表 WHERE 下推谓词（已去限定符，可 null）
     * @param joinType         最终 join 类型（INNER / LEFT / RIGHT / FULL）
     * @param memoryLimit      每个溢写算子的内存预算
     * @param caseProjections  派生内层聚合输入的 CASE/IF 派生列投影（DA 头先算派生列再聚合，可空）
     * @param peerColumns      peer 表扫描列集（已按查询引用裁剪，收窄 DR 切片输出避免回传多余列）
     * @param joinAlgorithm    最终 join 在 Worker 上的算法（HASH fail-fast；SORT_MERGE 可溢写）
     */
    public static JoinChainStage planDerivedJoin(String queryId, List<WorkerRegistration> workers, int numPartitions,
                                                 boolean derivedOnLeft,
                                                 ReadRequest innerRequest, List<String> innerKeys,
                                                 List<AggregationSpec> aggregations,
                                                 List<CaseProjection> caseProjections, DojaoConnector innerProbe,
                                                 List<String> derivedJoinKeys, String havingFilter,
                                                 String peerCatalog, String peerSchema, String peerTable,
                                                 List<String> peerKeys, List<String> peerColumns,
                                                 DojaoConnector peerProbe, String peerFilter,
                                                 JoinType joinType, long memoryLimit,
                                                 List<DerivedProjection> projections, DerivedWindow window,
                                                 FragmentSpec.JoinAlgorithm joinAlgorithm) {
        return planDerivedJoin(queryId, workers, numPartitions, derivedOnLeft,
                innerRequest, innerKeys, aggregations, caseProjections, innerProbe,
                derivedJoinKeys, havingFilter, peerCatalog, peerSchema, peerTable, peerKeys, peerColumns,
                peerProbe, peerFilter, joinType, memoryLimit, projections, window, joinAlgorithm, List.of());
    }

    /**
     * 派生表 join + <b>窗口分组链</b>：最终 join 输出按首组窗口键重分区后依次跑各组窗口，
     * 组间数据不回 Master。窗口链的编排与 {@link #planJoinChain} 的窗口段完全同构
     * （首组 == join 键时零二次交换、否则 MiddleJoinConsumer 重分区起步；读端先派发）。
     */
    public static JoinChainStage planDerivedJoin(String queryId, List<WorkerRegistration> workers, int numPartitions,
                                                 boolean derivedOnLeft,
                                                 ReadRequest innerRequest, List<String> innerKeys,
                                                 List<AggregationSpec> aggregations,
                                                 List<CaseProjection> caseProjections, DojaoConnector innerProbe,
                                                 List<String> derivedJoinKeys, String havingFilter,
                                                 String peerCatalog, String peerSchema, String peerTable,
                                                 List<String> peerKeys, List<String> peerColumns,
                                                 DojaoConnector peerProbe, String peerFilter,
                                                 JoinType joinType, long memoryLimit,
                                                 List<DerivedProjection> projections, DerivedWindow window,
                                                 FragmentSpec.JoinAlgorithm joinAlgorithm,
                                                 List<FragmentSpec.WindowStep> windowChain) {
        return planDerivedJoin(queryId, workers, numPartitions, derivedOnLeft,
                innerRequest, innerKeys, aggregations, caseProjections, innerProbe,
                derivedJoinKeys, havingFilter, peerCatalog, peerSchema, peerTable, peerKeys, peerColumns,
                peerProbe, peerFilter, joinType, memoryLimit, projections, window, joinAlgorithm,
                windowChain, List.of());
    }

    /** 同 {@link #planDerivedJoin}(…, windowChain) + 外连接同名列消歧别名。 */
    public static JoinChainStage planDerivedJoin(String queryId, List<WorkerRegistration> workers, int numPartitions,
                                                 boolean derivedOnLeft,
                                                 ReadRequest innerRequest, List<String> innerKeys,
                                                 List<AggregationSpec> aggregations,
                                                 List<CaseProjection> caseProjections, DojaoConnector innerProbe,
                                                 List<String> derivedJoinKeys, String havingFilter,
                                                 String peerCatalog, String peerSchema, String peerTable,
                                                 List<String> peerKeys, List<String> peerColumns,
                                                 DojaoConnector peerProbe, String peerFilter,
                                                 JoinType joinType, long memoryLimit,
                                                 List<DerivedProjection> projections, DerivedWindow window,
                                                 FragmentSpec.JoinAlgorithm joinAlgorithm,
                                                 List<FragmentSpec.WindowStep> windowChain,
                                                 List<FragmentSpec.JoinAlias> outputAliases) {
        return planDerivedJoin(queryId, workers, numPartitions, derivedOnLeft,
                innerRequest, innerKeys, aggregations, caseProjections, innerProbe,
                derivedJoinKeys, havingFilter, peerCatalog, peerSchema, peerTable, peerKeys, peerColumns,
                peerProbe, peerFilter, joinType, memoryLimit, projections, window, joinAlgorithm,
                windowChain, outputAliases, List.of(), List.of());
    }

    /**
     * 同 {@link #planDerivedJoin}(…, outputAliases) + <b>两级聚合派生体</b>
     * （{@code outerKeys}/{@code outerAggregations} 非空 ⇒ DA 中间层在内层聚合后再跑外层聚合）。
     */
    public static JoinChainStage planDerivedJoin(String queryId, List<WorkerRegistration> workers, int numPartitions,
                                                 boolean derivedOnLeft,
                                                 ReadRequest innerRequest, List<String> innerKeys,
                                                 List<AggregationSpec> aggregations,
                                                 List<CaseProjection> caseProjections, DojaoConnector innerProbe,
                                                 List<String> derivedJoinKeys, String havingFilter,
                                                 String peerCatalog, String peerSchema, String peerTable,
                                                 List<String> peerKeys, List<String> peerColumns,
                                                 DojaoConnector peerProbe, String peerFilter,
                                                 JoinType joinType, long memoryLimit,
                                                 List<DerivedProjection> projections, DerivedWindow window,
                                                 FragmentSpec.JoinAlgorithm joinAlgorithm,
                                                 List<FragmentSpec.WindowStep> windowChain,
                                                 List<FragmentSpec.JoinAlias> outputAliases,
                                                 List<String> outerKeys,
                                                 List<AggregationSpec> outerAggregations) {
        return planDerivedJoin(queryId, workers, numPartitions, derivedOnLeft,
                innerRequest, innerKeys, aggregations, caseProjections, innerProbe,
                derivedJoinKeys, havingFilter, peerCatalog, peerSchema, peerTable, peerKeys, peerColumns,
                peerProbe, peerFilter, joinType, memoryLimit, projections, window, joinAlgorithm,
                windowChain, outputAliases, outerKeys, outerAggregations, null);
    }

    /**
     * 同上一重载 + <b>投影型派生源的声明输出列</b>（{@code projectionOutputColumns}）：非空时
     * 派生基表 Producer 在物化派生列后裁回这些列（派生关系的对外 schema），声明列也随之收窄 ——
     * 不裁剪会让基表扫描列泄漏进 join 页（重名列 → 下游按名解析取错列）。
     */
    public static JoinChainStage planDerivedJoin(String queryId, List<WorkerRegistration> workers, int numPartitions,
                                                 boolean derivedOnLeft,
                                                 ReadRequest innerRequest, List<String> innerKeys,
                                                 List<AggregationSpec> aggregations,
                                                 List<CaseProjection> caseProjections, DojaoConnector innerProbe,
                                                 List<String> derivedJoinKeys, String havingFilter,
                                                 String peerCatalog, String peerSchema, String peerTable,
                                                 List<String> peerKeys, List<String> peerColumns,
                                                 DojaoConnector peerProbe, String peerFilter,
                                                 JoinType joinType, long memoryLimit,
                                                 List<DerivedProjection> projections, DerivedWindow window,
                                                 FragmentSpec.JoinAlgorithm joinAlgorithm,
                                                 List<FragmentSpec.WindowStep> windowChain,
                                                 List<FragmentSpec.JoinAlias> outputAliases,
                                                 List<String> outerKeys,
                                                 List<AggregationSpec> outerAggregations,
                                                 List<String> projectionOutputColumns) {
        return planDerivedJoin(queryId, workers, numPartitions, derivedOnLeft,
                innerRequest, innerKeys, aggregations, caseProjections, innerProbe,
                derivedJoinKeys, havingFilter, peerCatalog, peerSchema, peerTable, peerKeys, peerColumns,
                peerProbe, peerFilter, joinType, memoryLimit, projections, window, joinAlgorithm,
                windowChain, outputAliases, outerKeys, outerAggregations, projectionOutputColumns, List.of());
    }

    /**
     * 同上一重载 + <b>多层投影阶段</b>（{@code projectionStages}，A2）：派生表内层是「若干层
     * 纯投影/过滤」的嵌套链、且行级内联（{@link com.dojao.core.planner.Planner} 的表达式内联）
     * 表达不了时，各层按序压进同一个派生基表 Producer 片段：层内 filter 在表达物化前求值、
     * 层间<b>零 shuffle</b>（阶段顺序 = 子查询层序，内层先跑）。
     */
    public static JoinChainStage planDerivedJoin(String queryId, List<WorkerRegistration> workers, int numPartitions,
                                                 boolean derivedOnLeft,
                                                 ReadRequest innerRequest, List<String> innerKeys,
                                                 List<AggregationSpec> aggregations,
                                                 List<CaseProjection> caseProjections, DojaoConnector innerProbe,
                                                 List<String> derivedJoinKeys, String havingFilter,
                                                 String peerCatalog, String peerSchema, String peerTable,
                                                 List<String> peerKeys, List<String> peerColumns,
                                                 DojaoConnector peerProbe, String peerFilter,
                                                 JoinType joinType, long memoryLimit,
                                                 List<DerivedProjection> projections, DerivedWindow window,
                                                 FragmentSpec.JoinAlgorithm joinAlgorithm,
                                                 List<FragmentSpec.WindowStep> windowChain,
                                                 List<FragmentSpec.JoinAlias> outputAliases,
                                                 List<String> outerKeys,
                                                 List<AggregationSpec> outerAggregations,
                                                 List<String> projectionOutputColumns,
                                                 List<FragmentSpec.ProjectionStage> projectionStages) {
        PartitionLayout layout = PartitionLayout.roundRobin(workers, numPartitions);
        int n = layout.numPartitions();
        int numWorkers = workers.size();
        List<String> ownerWorkerIds = layout.ownerWorkerIdsList();

        String aggExchange = queryId + "-DAGG";
        String windowExchange = queryId + "-DWIN";
        // -DL / -DR 恒 = SQL 左侧 / 右侧关系的最终 join 流；派生表在哪个 SQL 侧，派生流就占哪个名
        String leftExchange = queryId + "-DL";
        String rightExchange = queryId + "-DR";
        String derivedExchange = derivedOnLeft ? leftExchange : rightExchange;
        String peerExchange = derivedOnLeft ? rightExchange : leftExchange;
        // 派生聚合每分区独立交换（镜像 planAggregation）：发送端按桶路由到对应分区的独立接收端
        List<String> aggPerPartitionExchanges = new ArrayList<>(n);
        List<String> winPerPartition = new ArrayList<>(n);
        for (int p = 0; p < n; p++) {
            aggPerPartitionExchanges.add(aggExchange + "#" + p);
            winPerPartition.add(windowExchange + "#" + p);
        }

        List<ScanSlice> innerSlices = planSlices(innerProbe, innerRequest, n);
        // 投影型派生源（无聚合，逐行表达式投影）→ 派生流由普通 Producer 直接写；
        // 聚合型 → n 个 MiddleAggregateConsumer 各对全部桶发一次 complete。发送方数由此决定。
        boolean projectionSource = projections != null && !projections.isEmpty();
        boolean stageSource = projectionStages != null && !projectionStages.isEmpty();
        boolean windowSource = window != null;
        // 纯裸列投影（逐行表达式为空：大小写别名折叠回物理列名后 projections 为空）——
        // 无聚合 / 分组键 / 窗口 / CASE 派生列，与投影型同通道；不认会掉进聚合通道产出 0 列页。
        boolean bareProjection = !windowSource
                && (projections == null || projections.isEmpty())
                && !stageSource
                && (aggregations == null || aggregations.isEmpty())
                && (innerKeys == null || innerKeys.isEmpty())
                && (caseProjections == null || caseProjections.isEmpty());
        // 「无聚合中间层」三类：单层派生列（projections）、多层投影阶段链（stages）、纯裸列投影
        boolean projectionLike = projectionSource || stageSource || bareProjection;
        // peer 扫描按查询已裁剪的列集收窄：join 输出物理宽度 = 左通道 + 右通道（各为裁剪后流），
        // 恰好等于 outCols —— 避免回传全量 peer 行（查询只引用少数列时省带宽，列序/宽度不漂移）。
        ReadRequest peerBase = ReadRequest.of(peerCatalog, peerSchema, peerTable);
        List<ScanSlice> peerSlices = planSlices(peerProbe,
                withFilter(peerColumns == null || peerColumns.isEmpty()
                        ? peerBase
                        : peerProbe.pruneColumns(peerBase, peerColumns), peerFilter), n);

        List<FragmentSpec> fragments = new ArrayList<>();
        List<FragmentSpec.AggregationDto> dtos = aggregations.stream()
                .map(FragmentSpec.AggregationDto::of).toList();
        // SUM(CASE WHEN ...) 等聚合输入的 CASE/IF 派生列：DA 头本地先逐行算派生列再聚合（与单机一致）
        List<CaseProjection> projs = caseProjections == null ? List.of() : caseProjections;

        // build 侧（SQL 右）声明列：派生流没有连接器，只能按「分组键 + 聚合输出」反推；peer 直接查元数据。
        // 二者都不可得 → null（Worker 退回「收到过右页才知道类型」的旧行为）。
        List<Field> derivedFields = windowSource
                ? windowSideFields(innerProbe, innerRequest, window)
                : projectionLike
                    ? (stageSource
                        ? projectionStageSideFields(innerProbe, innerRequest, projectionStages,
                                projectionOutputColumns)
                        : projectionSideFields(innerProbe, innerRequest,
                                projections == null ? List.of() : projections, projectionOutputColumns))
                    : derivedSideFields(innerProbe, innerRequest, innerKeys, aggregations, projs,
                            outerKeys, outerAggregations);
        // 声明列必须与上面的裁剪后扫描一致（否则空 build 桶退回声明值时列数与实收页不同 → 下游越界）
        List<Field> peerFields = rightFieldsOf(peerProbe, peerCatalog, peerSchema, peerTable, peerColumns);
        List<Field> buildFields = derivedOnLeft ? peerFields : derivedFields;

        // 0. 窗口链（join 之后）：末组窗口 = 终端（每 Worker 一个），中间窗口层逆序派发
        //    —— 读端先于写端（最终 join 消费者）注册，避免写阻塞读的死锁。
        boolean hasWindow = windowChain != null && !windowChain.isEmpty();
        int windowCount = hasWindow ? windowChain.size() : 0;
        boolean windowSameKey = false;
        if (hasWindow) {
            List<String> firstPart = windowChain.get(0).partitionBy();
            windowSameKey = firstPart.equals(derivedJoinKeys) || firstPart.equals(peerKeys);
            int windowStart = windowSameKey ? 1 : 0;
            if (windowStart < windowCount) {
                for (int w = 0; w < numWorkers; w++) {
                    String workerId = workers.get(w).info().workerId();
                    fragments.add(new FragmentSpec.WindowConsumer(
                            fragmentId(queryId, "JWC", w), workerId,
                            new FragmentSpec.ExchangeInStep(windowExchange(queryId, windowCount - 1),
                                    n, numWorkers, layout.ownedMask(workerId)),
                            windowChain.get(windowCount - 1)));
                }
                for (int i = windowCount - 2; i >= windowStart; i--) {
                    FragmentSpec.PartitionStep next = new FragmentSpec.PartitionStep(
                            windowExchange(queryId, i + 1), windowChain.get(i + 1).partitionBy(),
                            n, ownerWorkerIds);
                    for (int w = 0; w < numWorkers; w++) {
                        String workerId = workers.get(w).info().workerId();
                        fragments.add(new FragmentSpec.MiddleWindowConsumer(
                                fragmentId(queryId, "JWM", i, w), workerId,
                                new FragmentSpec.ExchangeInStep(windowExchange(queryId, i),
                                        n, numWorkers, layout.ownedMask(workerId)),
                                windowChain.get(i), next)
                                .withNextComputed(windowChain.get(i + 1).computed()));
                    }
                }
            }
        }

        // 1. 最终 join Consumer（每 Worker 一个，回传 Master）：SQL 左/右两关系的流 → 本地 join。
        //    派生流发送方 = n 个 MiddleAggregateConsumer（各对全部桶发 complete）或 #基表切片 Producer；
        //    peer 流发送方 = #peer 切片 Producer。
        int derivedSenderCount = projectionLike ? innerSlices.size() : n;
        for (int w = 0; w < numWorkers; w++) {
            String workerId = workers.get(w).info().workerId();
            FragmentSpec.ExchangeInStep derivedIn =
                    new FragmentSpec.ExchangeInStep(derivedExchange, n, derivedSenderCount,
                            layout.ownedMask(workerId));
            FragmentSpec.ExchangeInStep peerIn =
                    new FragmentSpec.ExchangeInStep(peerExchange, n, peerSlices.size(), layout.ownedMask(workerId));
            FragmentSpec.ExchangeInStep leftIn = derivedOnLeft ? derivedIn : peerIn;
            FragmentSpec.ExchangeInStep rightIn = derivedOnLeft ? peerIn : derivedIn;
            List<String> leftKeys = derivedOnLeft ? derivedJoinKeys : peerKeys;
            List<String> rightKeys = derivedOnLeft ? peerKeys : derivedJoinKeys;
            FragmentSpec.JoinStep joinStep = new FragmentSpec.JoinStep(leftKeys, rightKeys, joinType,
                    memoryLimit, n,
                    joinAlgorithm == null ? FragmentSpec.JoinAlgorithm.HASH : joinAlgorithm,
                    buildFields,
                    derivedOnLeft ? derivedFields : peerFields)
                    .withOutputAliases(outputAliases);
            String id = fragmentId(queryId, "DC", w);
            if (hasWindow) {
                if (windowSameKey) {
                    FragmentSpec.ChainedJoinConsumer cj = new FragmentSpec.ChainedJoinConsumer(
                            id, workerId, leftIn, rightIn, joinStep, windowChain.get(0));
                    if (windowCount > 1) {
                        cj = cj.withNextPartition(new FragmentSpec.PartitionStep(
                                windowExchange(queryId, 1), windowChain.get(1).partitionBy(),
                                n, ownerWorkerIds), windowChain.get(1).computed());
                    }
                    fragments.add(cj);
                } else {
                    fragments.add(new FragmentSpec.MiddleJoinConsumer(
                            id, workerId, leftIn, rightIn, joinStep,
                            new FragmentSpec.PartitionStep(windowExchange(queryId, 0),
                                    windowChain.get(0).partitionBy(), n, ownerWorkerIds))
                            .withNextComputed(windowChain.get(0).computed()));
                }
            } else {
                fragments.add(new FragmentSpec.Consumer(id, workerId, leftIn, rightIn, joinStep));
            }
        }

        // 2. 派生流中间层：聚合型 → MiddleAggregateConsumer（每分区一个，派发 ownerOf(p)：own 桶 →
        //    [CASE 派生列] → 本地聚合 → (HAVING 过滤) → 按派生 join 键重哈希 → 推派生流）。
        //    投影型 → 无聚合层，派生基表 Producer 直接写派生流（见第 3 步）。
        if (windowSource) {
            // 窗口型 → MiddleWindowConsumer（每分区一个，派发 ownerOf(p)：own 桶 → 本地窗口 →
            //   按派生 join 键重哈希 → 推派生流）。发送方数 = n（各对全部桶发一次 complete）。
            FragmentSpec.WindowStep windowStep = new FragmentSpec.WindowStep(
                    window.partitionBy(), window.orderBy(), window.ascending(),
                    window.functions(), memoryLimit, n);
            for (int p = 0; p < n; p++) {
                String workerId = layout.ownerOf(p);
                boolean[] owned = new boolean[n];
                owned[p] = true;
                fragments.add(new FragmentSpec.MiddleWindowConsumer(fragmentId(queryId, "DW", p), workerId,
                        new FragmentSpec.ExchangeInStep(windowExchange + "#" + p, n, innerSlices.size(), owned),
                        windowStep,
                        new FragmentSpec.PartitionStep(derivedExchange, derivedJoinKeys, n, ownerWorkerIds))
                        .withPostStages(window.postStages(), window.outputColumns()));
            }
        } else if (!projectionLike) {
            FragmentSpec.AggregateStep aggStep =
                    new FragmentSpec.AggregateStep(innerKeys, dtos, projs, memoryLimit, n);
            // 两级聚合派生体：内层聚合之后再跑外层聚合（两级分组键相同 ⇒ 分区内终态）。
            FragmentSpec.AggregateStep followUp = null;
            if (outerAggregations != null && !outerAggregations.isEmpty()) {
                List<FragmentSpec.AggregationDto> outerDtos = outerAggregations.stream()
                        .map(FragmentSpec.AggregationDto::of).toList();
                followUp = new FragmentSpec.AggregateStep(outerKeys, outerDtos, List.of(), memoryLimit, n);
            }
            for (int p = 0; p < n; p++) {
                String workerId = layout.ownerOf(p);
                boolean[] owned = new boolean[n];
                owned[p] = true;
                FragmentSpec.MiddleAggregateConsumer consumer = new FragmentSpec.MiddleAggregateConsumer(
                        fragmentId(queryId, "DA", p), workerId,
                        new FragmentSpec.ExchangeInStep(aggExchange + "#" + p, n, innerSlices.size(), owned),
                        aggStep,
                        new FragmentSpec.PartitionStep(derivedExchange, derivedJoinKeys, n, ownerWorkerIds),
                        havingFilter);
                fragments.add(followUp == null ? consumer : consumer.withFollowUp(followUp));
            }
        }

        // 3. Producer（先 build 侧后 probe 侧，反死锁）：
        //    派生在 SQL 右（派生流 = build）→ 派生基表（喂聚合 → DA → build）先、peer 表（probe）后；
        //    派生在 SQL 左（peer = build）→ peer 表先、派生基表（probe 链最深处）后。
        List<FragmentSpec> peerProducers = new ArrayList<>(peerSlices.size());
        for (int i = 0; i < peerSlices.size(); i++) {
            String w = workers.get(i % numWorkers).info().workerId();
            peerProducers.add(new FragmentSpec.Producer(fragmentId(queryId, "DR", i), w,
                    new FragmentSpec.ScanStep(peerCatalog, peerSlices.get(i)),
                    new FragmentSpec.PartitionStep(peerExchange, peerKeys, n, ownerWorkerIds)));
        }
        List<FragmentSpec> innerProducers = new ArrayList<>(innerSlices.size());
        List<GroupKeyExpression> projExprs = new ArrayList<>();
        if (projectionSource) {
            // 投影型：扫基表 → [逐行投影派生列]（Producer 侧、哈希分区之前）→ 直接按派生 join 键分区
            for (DerivedProjection p : projections) {
                projExprs.add(new GroupKeyExpression(p.column(), p.exprText()));
            }
        }
        for (int i = 0; i < innerSlices.size(); i++) {
            String w = workers.get(i % numWorkers).info().workerId();
            FragmentSpec.PartitionStep ps = projectionLike
                    ? new FragmentSpec.PartitionStep(derivedExchange, derivedJoinKeys, n, ownerWorkerIds)
                    : windowSource
                        ? new FragmentSpec.PartitionStep(windowExchange, window.partitionBy(), n, ownerWorkerIds,
                                winPerPartition)
                        : new FragmentSpec.PartitionStep(aggExchange, innerKeys, n, ownerWorkerIds,
                                aggPerPartitionExchanges);
            // 投影型：外层 WHERE 下推到派生关系、引用派生别名时，派生列物化后、分区前逐行过滤
            // （havingFilter 在投影形态下承载的正是这道「投影后过滤」，聚合形态仍走 MiddleAggregateConsumer）
            // A2 多层投影阶段：各层 filter/表达式在同一个 Producer 内按序执行，层间零 shuffle；
            // 窗口型的前置阶段同理（窗口输入在本地算好再按 PARTITION BY 重分区）。
            List<FragmentSpec.ProjectionStage> stages = stageSource
                    ? projectionStages
                    : windowSource ? window.preStages() : List.of();
            List<String> producerTrim = windowSource
                    ? window.producerOutputColumns()
                    : projectionLike ? projectionOutputColumns : null;
            innerProducers.add(new FragmentSpec.Producer(fragmentId(queryId, "DIG", i), w,
                    new FragmentSpec.ScanStep(innerRequest.catalog(), innerSlices.get(i)), ps, projExprs,
                    projectionLike ? havingFilter : null)
                    .withOutputColumns(producerTrim)
                    .withProjectionStages(stages));
        }
        fragments.addAll(derivedOnLeft ? peerProducers : innerProducers);
        fragments.addAll(derivedOnLeft ? innerProducers : peerProducers);

        return new JoinChainStage(fragments, numWorkers, layout.ownerWorkerIds());
    }

    /**
     * 给<b>终端 Consumer</b>附加分布式写目标（{@code sink}）：Producer / MiddleJoinConsumer /
     * MiddleAggregateConsumer 等非终端片段原样返回（它们的数据本就留在 Worker 侧流向下一层，
     * 只有最终回传 Master 的 Consumer 才可能改走 runAndSink 就地写走）。
     */
    public static List<FragmentSpec> attachSink(List<FragmentSpec> fragments, FragmentSpec.SinkStep sink) {
        if (sink == null) {
            return fragments;
        }
        List<FragmentSpec> out = new ArrayList<>(fragments.size());
        for (FragmentSpec f : fragments) {
            out.add(switch (f) {
                case FragmentSpec.Consumer c -> c.withSink(sink);
                case FragmentSpec.AggregateConsumer a -> a.withSink(sink);
                case FragmentSpec.WindowConsumer w -> w.withSink(sink);
                // 非终端链（nextPartition != null）输出继续流向下一窗口交换 → 不能就地写走
                case FragmentSpec.ChainedJoinConsumer cj -> cj.terminal() ? cj.withSink(sink) : cj;
                default -> f;
            });
        }
        return out;
    }

    /**
     * 给<b>终端 Consumer</b>附加片内 top-N 截断尾（{@code tail}，ORDER BY+LIMIT 下推）：
     * Producer / Middle* 等非终端片段原样返回（只有最终回传 Master 的 Consumer 才在本地排序
     * + 截断后回传候选集）。sink 与 tail 独立叠加（{@code withSink} 保留 tail、{@code withTail}
     * 保留 sink）。
     */
    public static List<FragmentSpec> attachTail(List<FragmentSpec> fragments, FragmentSpec.SortLimitStep tail) {
        if (tail == null) {
            return fragments;
        }
        List<FragmentSpec> out = new ArrayList<>(fragments.size());
        for (FragmentSpec f : fragments) {
            out.add(switch (f) {
                case FragmentSpec.Consumer c -> c.withTail(tail);
                case FragmentSpec.AggregateConsumer a -> a.withTail(tail);
                case FragmentSpec.WindowConsumer w -> w.withTail(tail);
                // 非终端链（nextPartition != null）不向 Master 回传 → 不能挂片内 top-N 尾
                case FragmentSpec.ChainedJoinConsumer cj -> cj.terminal() ? cj.withTail(tail) : cj;
                default -> f;
            });
        }
        return out;
    }

    /**
     * 给<b>终端窗口片段</b>附加二级聚合（外层全局聚合下沉到窗口链终端）：窗口链末端每分区
     * 再跑一次本地全局聚合，只回传 1 行 partial，Master 侧
     * {@link com.dojao.core.operator.PartialAggregationMergeOperator} 合并。
     *
     * <p>覆盖两种终端形态：{@link FragmentSpec.WindowConsumer}（窗口链重分区终端）与
     * {@link FragmentSpec.ChainedJoinConsumer}（窗口键 == join 键的零交换终端，join 与窗口同一片段）。
     * 中间层片段（Middle*）与 Producer 原样返回。</p>
     */
    public static List<FragmentSpec> attachPartialAggregate(List<FragmentSpec> fragments,
                                                            FragmentSpec.AggregateStep step) {
        if (step == null) {
            return fragments;
        }
        List<FragmentSpec> out = new ArrayList<>(fragments.size());
        for (FragmentSpec f : fragments) {
            out.add(switch (f) {
                case FragmentSpec.WindowConsumer w -> w.withPartialFollowUp(step);
                // 窗口链终端与 join 同 key（零交换）：join + 窗口压在同一片段（ChainedJoinConsumer）。
                // 只对窗口 followUp 的终端链追加，聚合 followUp 的二级聚合由 planChainedJoin 自带。
                case FragmentSpec.ChainedJoinConsumer cj ->
                        cj.terminal() && cj.followUp() instanceof FragmentSpec.WindowStep
                                ? cj.withPartialFollowUp(step) : cj;
                // 裸 join 终端（无窗口链）：join（+过滤）输出就地聚合（协分区由 Planner 保证）。
                case FragmentSpec.Consumer c -> c.withPartialFollowUp(step);
                default -> f;
            });
        }
        return out;
    }

    /**
     * 给<b>终端 join 片段</b>附加行级过滤（join 之上的 Filter 下沉）：本地 join 输出先过滤，
     * 再走二级聚合 / 回传。只有 {@link FragmentSpec.Consumer}（裸 join 终端）支持；
     * 其它片段原样返回（Planner 已按形状保证只会命中该形态）。
     */
    public static List<FragmentSpec> attachJoinFilter(List<FragmentSpec> fragments, String filter) {
        if (filter == null || filter.isBlank()) {
            return fragments;
        }
        List<FragmentSpec> out = new ArrayList<>(fragments.size());
        for (FragmentSpec f : fragments) {
            out.add(switch (f) {
                case FragmentSpec.Consumer c -> c.withFilterAfterJoin(filter);
                default -> f;
            });
        }
        return out;
    }

    /**
     * 规划切片：连接器说是几个片就派几个片；说"分不了"（空）→ 退化为单切片整表扫描。
     *
     * <p><b>绝不按 Worker 数截断切片。</b>少派一个切片 = 少读一份数据，且是静默的（查询照常
     * FINISHED，只是结果少行）。切片数超过 Worker 数时由调用方 round-robin 摊开（
     * {@code workers.get(i % workers.size())}），一个 Worker 顺序跑多个切片。</p>
     */
    private static List<ScanSlice> planSlices(DojaoConnector probe, ReadRequest base, int parallelism) {
        List<ScanSlice> slices = probe.planSplits(base, Math.max(1, parallelism));
        return slices.isEmpty() ? List.of(ScanSlice.whole(base)) : slices;
    }

    /** 单表 WHERE 下推谓词注入读取请求（null / 空 → 原样返回）。 */
    private static ReadRequest withFilter(ReadRequest req, String filter) {
        return filter == null || filter.isBlank() ? req : req.withFilter(filter);
    }

    private static String fragmentId(String queryId, String role, int idx) {
        return queryId + "-" + role + idx;
    }

    /** 多 join 链：role 带 join 层号（{@code MJ2_0} = join#2 的 0 号 Worker）。 */
    private static String fragmentId(String queryId, String role, int a, int b) {
        return queryId + "-" + role + a + "_" + b;
    }
}
