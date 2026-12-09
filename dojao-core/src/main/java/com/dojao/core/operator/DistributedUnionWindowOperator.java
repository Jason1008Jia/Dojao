package com.dojao.core.operator;

import com.dojao.core.runtime.master.StageScheduler;
import com.dojao.core.runtime.master.WorkerRegistration;
import com.dojao.core.runtime.worker.ExchangeChannel;
import com.dojao.core.runtime.worker.WorkerGateway;
import org.apache.arrow.vector.types.pojo.Field;

import java.util.ArrayList;
import java.util.List;

/**
 * 分布式 UNION ALL 之上的窗口链算子（Master 侧）—— 把「UNION ALL 结果上的窗口函数」
 * （{@code row_number / rank / lag / sum() over(...)} 等）从 Master 单机
 * {@code WindowSort + WindowFunction} 挪到 Worker：{@link UnionAllOperator} 子树仍在 Master 侧
 * 流式拼接（两腿列名对齐），随后按首组窗口 PARTITION BY 键哈希分区、经 Master→Worker 数据直推
 * 推到每 Worker 的窗口交换；接收端 = 每 Worker 一个 {@link FragmentSpec.WindowConsumer}
 * （组间再按下一组窗口键重分区，全程留在 Worker），窗口排序 / 计算 / 溢写都发生在 Worker。
 *
 * <pre>
 *  两腿扫描 ─► Master UnionAll（列名对齐）─► 按窗口#0 键哈希分区 ─(Master 直推)─►
 *     每 Worker WindowConsumer ─► [中间窗口层重分区…] ─► 末组窗口 ─► Master
 * </pre>
 *
 * <p><b>正确性</b>：同一 PARTITION BY 键值按哈希恒落唯一桶 → 唯一 Worker 收到该分区全部行，
 * Worker 内排序 + 逐行计算即该分区完整结果（co-partitioning 不变量），各 Worker 输出并集 =
 * 全局正确结果。窗口键表达式（{@code __win_key_N}）由 pump 前的
 * {@link ExpressionProjectOperator} 在 Master 侧物化（发送端不变量）。</p>
 *
 * <p>窗口输出之上的二次 shuffle 聚合尾（外层聚合下沉）与扫描源窗口链同构：
 * {@code terminalReshuffleAggregate} 交给 {@link StageScheduler#planUnionWindowChain}
 * 把末组窗口改为中间层、按分组键重哈希进每分区 AggregateConsumer。</p>
 *
 * <p><b>单分发线程</b>：pump 用 {@code numDistributors=1} —— {@link UnionAllOperator#doNext}
 * 有状态（emitChild / carried / firstPages）非线程安全，多线程并发拉取会竞态。</p>
 *
 * @author jiaxin
 * @version 1.0
 * @date 2026/12/4
 */
public class DistributedUnionWindowOperator extends AbstractDistributedOperator
        implements WindowChainCarrier {

    /** Master 端对齐后的 UNION ALL 单流（窗口链上游，可能还包着纯投影 / 过滤包装）。 */
    private final Operator child;
    /** 窗口分组链（顺序即执行顺序；可被 tryExtendWindowChain 追加，故用可变副本）。 */
    private List<FragmentSpec.WindowStep> windowSteps;

    /** Master→Worker 数据直推通道（派发后打开，closeProbes 释放）。 */
    private volatile ExchangeChannel exchangeChannel;
    /** 后台 pump 线程：跑 HashPartitionOperator 把 UnionAll 输出按首组窗口键推给各 Worker。 */
    private volatile Thread pumpThread;

    public DistributedUnionWindowOperator(String queryId, Operator child,
                                          List<FragmentSpec.WindowStep> windowSteps,
                                          int numPartitions, WorkerGateway gateway,
                                          List<WorkerRegistration> workers) {
        super("DistributedUnionWindow", queryId, numPartitions, gateway, workers);
        if (windowSteps == null || windowSteps.isEmpty()) {
            throw new IllegalArgumentException("windowSteps 不能为空");
        }
        this.child = child;
        this.windowSteps = new ArrayList<>(windowSteps);
    }

    @Override
    public List<ScanColumn> scanColumnSets() {
        // UNION 两腿扫描在 Master 侧的 child 子树内 —— 本算子不直接派发任何基表扫描
        return List.of();
    }

    @Override
    protected int dispatchStage() throws Exception {
        StageScheduler.UnionWindowStage stage = StageScheduler.planUnionWindowChain(
                queryId, workers, numPartitions, windowSteps,
                terminalReshuffleAggregate, terminalTailFilter);

        // 先派发全部 Consumer（终端窗口 + 聚合尾终端 + 中间窗口层，同步注册各交换读端），
        // 再起 pump 推送 —— Master 泵 push 前所有接收端就绪（无竞态）。
        for (FragmentSpec consumer : withTerminal(stage.consumers())) {   // 分布式写 SinkStep + top-N 截断尾
            dispatch(consumer);
        }

        ExchangeChannel channel = gateway.exchangeChannel();
        if (channel == null) {
            throw new IllegalStateException("网关不支持 Master→Worker 数据推送（exchangeChannel 返回 null）");
        }
        this.exchangeChannel = channel;

        FragmentSpec.PartitionStep pumpStep = stage.pumpStep();
        List<GroupKeyExpression> computed = windowSteps.get(0).computed();
        Thread pump = new Thread(() -> pump(pumpStep, computed, channel),
                "master-unionwindow-" + queryId);
        pump.setDaemon(true);
        this.pumpThread = pump;
        pump.start();

        return stage.finalConsumerCount();
    }

    /** pump 线程体：首组窗口键表达式合成列先在 Master 物化，再哈希分区直推各 Worker。 */
    private void pump(FragmentSpec.PartitionStep pumpStep, List<GroupKeyExpression> computed,
                      ExchangeChannel channel) {
        Operator feed = null;
        boolean wrapped = false;
        HashPartitionOperator part = null;
        try {
            feed = child;
            if (computed != null && !computed.isEmpty()) {
                feed = new ExpressionProjectOperator(child, computed);
                wrapped = true;
            }
            part = new HashPartitionOperator(feed, pumpStep.keyColumns(), pumpStep.numPartitions(),
                    /*numDistributors=*/1, channel,
                    pumpStep.ownerWorkerIds().toArray(new String[0]),
                    pumpStep.exchangeIds().toArray(new String[0]),
                    /*selfWorkerId=*/"master");
            part.open();
            part.awaitDistributedDone();   // 等全部分发线程完成并已 complete 所有桶
            if (part.distributorFailure() != null) {
                recordFailure(new RuntimeException("DistributedUnionWindow 分发失败: "
                        + part.distributorFailure(), part.distributorFailure()));
            }
        } catch (Throwable t) {
            recordFailure(t);   // doNext 侧 fail-fast
        } finally {
            if (part != null) {
                try {
                    part.close();   // 关闭分发线程 + 上游（含窗口键合成列投影与 UnionAll 子树）
                } catch (Throwable ignored) {
                }
            } else if (wrapped) {
                try {
                    feed.close();
                } catch (Throwable ignored) {
                }
            }
        }
    }

    @Override
    protected void closeProbes() {
        // 1. 停 pump：正常完成时 pump 已自然退出（awaitDistributedDone 返回）；中断兜底提前关闭
        Thread p = pumpThread;
        if (p != null && p != Thread.currentThread()) {
            p.interrupt();
            try {
                p.join(3_000);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
            }
        }
        // 2. 释放 Master→Worker 交换通道（停 flusher + 关到各 Worker 的 FlightClient，幂等）
        ExchangeChannel ch = exchangeChannel;
        if (ch != null) {
            exchangeChannel = null;
            try {
                gateway.releaseExchangeChannel(ch);
            } catch (Throwable ignored) {
            }
        }
    }

    /** 本算子支持在窗口输出之上追加二次 shuffle 聚合尾（见基类同名方法）。 */
    @Override
    public boolean supportsReshuffleAggregate() {
        return true;
    }

    @Override
    public List<FragmentSpec.WindowStep> windowSteps() {
        return windowSteps;
    }

    @Override
    public void replaceWindowSteps(List<FragmentSpec.WindowStep> steps) {
        if (steps == null || steps.isEmpty()) return;
        this.windowSteps = new ArrayList<>(steps);
    }

    @Override
    public List<Field> outputFields() {
        // UNION 输出的窗口输入列类型只存在于运行期数据页（UnionAll 对齐后的 Arrow schema）——
        // CTAS 在 Planner 侧按「推导失败 → 回退 Master 写」处理。
        throw new UnsupportedOperationException(
                "CTAS/INSERT OVERWRITE 无法静态推导 UNION ALL 之上窗口的输出列类型："
                        + "输入列类型仅在运行期数据页上");
    }
}
