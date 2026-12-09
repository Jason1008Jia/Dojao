package com.dojao.core.operator;

import com.dojao.core.runtime.master.StageScheduler;
import com.dojao.core.runtime.master.WorkerRegistration;
import com.dojao.core.runtime.worker.ExchangeChannel;
import com.dojao.core.runtime.worker.WorkerGateway;
import org.apache.arrow.vector.types.pojo.Field;

import java.util.List;

/**
 * 分布式 UNION ALL 之上的聚合算子（Master 侧）—— 把「UNION ALL 结果上的 GROUP BY」从 Master
 * 单机 {@code HashAggregation} 挪到 Worker：{@link UnionAllOperator} 子树仍在 Master 侧流式拼接
 * （两腿列名对齐），随后按分组键哈希分区、经 Master→Worker 数据直推把<b>每个分组整组</b>路由到
 * 唯一分区的独立接收端；接收端 = 每分区一个 {@link FragmentSpec.AggregateConsumer}
 * （<b>终态</b>聚合，非 partial），聚合哈希表建在 Worker（内存可测可溢写），只有最终分组结果
 * 回传 Master。
 *
 * <pre>
 *  两腿扫描 ─► Master UnionAll（列名对齐）─► 按分组键哈希分区 ─(Master 直推)─►
 *     每分区 AggregateConsumer（终态聚合）─► Master
 * </pre>
 *
 * <p><b>正确性</b>：同一分组按分组键哈希恒落唯一桶 → 唯一 AggregateConsumer 本地完整聚合即该
 * 分组最终结果（co-partitioning 不变量），各分区结果并集 = 全局分组聚合。因此
 * {@code collect_*} / {@code avg} / {@code count(distinct)} 等不可 partial 合并的聚合同样正确；
 * Master 不持有聚合态，只在数据路径上做无状态路由转发（有界在途批缓冲）。全局聚合（无分组键）
 * 由 {@code planAggregationTail} 压缩到单分区。</p>
 *
 * <p><b>单分发线程</b>：pump 用 {@code numDistributors=1} —— {@link UnionAllOperator#doNext}
 * 有状态（emitChild / carried / firstPages）非线程安全，多线程并发拉取会竞态。</p>
 *
 * @author jiaxin
 * @version 1.0
 * @date 2026/12/4
 */
public class DistributedUnionAggregationOperator extends AbstractDistributedOperator {

    /** Master 端对齐后的 UNION ALL 单流（两腿列名在此统一，pid 归 0）。 */
    private final Operator child;
    /** 终态聚合描述（分组键 + 聚合规格 + CASE 派生列；分区数按本舞台归一）。 */
    private final FragmentSpec.AggregateStep aggregate;

    /** Master→Worker 数据直推通道（派发后打开，closeProbes 释放）。 */
    private volatile ExchangeChannel exchangeChannel;
    /** 后台 pump 线程：跑 HashPartitionOperator 把 UnionAll 输出推给各分区接收端。 */
    private volatile Thread pumpThread;

    public DistributedUnionAggregationOperator(String queryId, Operator child,
                                               FragmentSpec.AggregateStep aggregate,
                                               int numPartitions, WorkerGateway gateway,
                                               List<WorkerRegistration> workers) {
        super("DistributedUnionAggregation", queryId, numPartitions, gateway, workers);
        this.child = child;
        this.aggregate = aggregate;
    }

    @Override
    public List<ScanColumn> scanColumnSets() {
        // UNION 两腿扫描在 Master 侧的 child 子树内 —— 本算子不直接派发任何基表扫描
        return List.of();
    }

    @Override
    protected int dispatchStage() throws Exception {
        StageScheduler.AggregationTail tail = StageScheduler.planAggregationTail(
                queryId, workers, numPartitions, aggregate.keyColumns(), aggregate,
                "UAGGM", "UAGG", /*numSenders=*/1);

        // 先派发全部每分区 AggregateConsumer（同步注册各 Worker 的 ShuffleReader 接收端），
        // 再起 pump 推送 —— Master 泵 push 前所有接收端就绪（无竞态）。
        for (FragmentSpec consumer : withTerminal(tail.terminals())) {   // 分布式写 SinkStep + top-N 截断尾
            dispatch(consumer);
        }

        ExchangeChannel channel = gateway.exchangeChannel();
        if (channel == null) {
            throw new IllegalStateException("网关不支持 Master→Worker 数据推送（exchangeChannel 返回 null）");
        }
        this.exchangeChannel = channel;

        FragmentSpec.PartitionStep pumpStep = tail.partitionStep();
        // 全局聚合压缩到单分区时 ownerWorkerIds 仍是全布局长度 → 按实际桶数截断（桶 pid 从 0 起）。
        String[] owners = pumpStep.ownerWorkerIds().stream()
                .limit(pumpStep.numPartitions()).toArray(String[]::new);
        String[] exchanges = pumpStep.exchangeIds().toArray(new String[0]);
        Thread pump = new Thread(() -> pump(pumpStep, owners, exchanges, channel),
                "master-unionagg-" + queryId);
        pump.setDaemon(true);
        this.pumpThread = pump;
        pump.start();

        return tail.finalConsumerCount();
    }

    /** pump 线程体：HashPartitionOperator 分布式形态（发送方 = Master），等全部分发完成后收尾。 */
    private void pump(FragmentSpec.PartitionStep pumpStep, String[] owners, String[] exchanges,
                      ExchangeChannel channel) {
        HashPartitionOperator part = null;
        try {
            part = new HashPartitionOperator(child, pumpStep.keyColumns(), pumpStep.numPartitions(),
                    /*numDistributors=*/1, channel, owners, exchanges, /*selfWorkerId=*/"master");
            part.open();
            part.awaitDistributedDone();   // 等全部分发线程完成并已 complete 所有桶
            if (part.distributorFailure() != null) {
                recordFailure(new RuntimeException("DistributedUnionAggregation 分发失败: "
                        + part.distributorFailure(), part.distributorFailure()));
            }
        } catch (Throwable t) {
            recordFailure(t);   // doNext 侧 fail-fast
        } finally {
            if (part != null) {
                try {
                    part.close();   // 关闭分发线程 + 上游 UnionAll（含两腿扫描）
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

    /** 终端聚合规格（PlanAudit 统计聚合阶段数用）。 */
    public FragmentSpec.AggregateStep aggregateStep() {
        return aggregate;
    }

    @Override
    public List<Field> outputFields() {
        // UNION 输出的分组键列类型只存在于运行期数据页（UnionAll 对齐后的 Arrow schema），
        // Master 派发前没有静态元数据可推导 —— CTAS 在 Planner 侧按「推导失败 → 回退 Master 写」处理。
        throw new UnsupportedOperationException(
                "CTAS/INSERT OVERWRITE 无法静态推导 UNION ALL 之上聚合的输出列类型："
                        + "分组键类型仅在运行期数据页上");
    }
}
