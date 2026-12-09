package com.dojao.core.operator;

import com.dojao.common.data.Page;
import com.dojao.common.memory.NodeMemory;
import com.dojao.core.config.ResourceConfig;
import com.dojao.spi.util.NestedTypeSupport;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.*;
import org.apache.arrow.vector.ipc.ArrowFileReader;
import org.apache.arrow.vector.ipc.ArrowFileWriter;
import org.apache.arrow.vector.holders.NullableTimeStampMicroTZHolder;
import org.apache.arrow.vector.holders.NullableTimeStampMilliTZHolder;
import org.apache.arrow.vector.holders.NullableTimeStampNanoTZHolder;
import org.apache.arrow.vector.holders.NullableTimeStampSecTZHolder;
import org.apache.arrow.vector.ipc.message.ArrowBlock;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.arrow.vector.util.TransferPair;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.LongConsumer;

/**
 * 异步溢写算子基类 —— 抽取 {@link HashAggregationOperator} 和
 * {@link WindowSortOperator} 共有管线。每个分区默认 3 个卡槽轮转，单槽预算过小时自动降为 2 槽
 * （见 {@link #selectSlotCount()}）。
 *
 * <h3>子类需实现的差异点</h3>
 * <ol>
 *   <li>{@link #createSlot(BufferAllocator)} — 创建槽位</li>
 *   <li>{@link #addRow(Slot, Page, int)} — 单行数据写入槽位（accumulate 或 append）</li>
 *   <li>{@link #mergeAndOutput(PartitionState, int)} — Phase 2 溢写归并 + 输出</li>
 *   <li>{@link #outputMemory(PartitionState, int)} — Phase 2 内存路径输出</li>
 *   <li>{@link #()} — 分组键列名</li>
 *   <li>{@link #resolveGroupKeyFields(Schema)} — 从 schema 解析键字段</li>
 * </ol>
 *
 * @param <S> 槽位类型（AggregationHashTable 或 RowAccumulator）
 * @author jiaxin
 * @version 1.0
 * @date 2026/7/22
 */
public abstract class AbstractSpillableOperator<S extends Slot>
        extends AbstractMeasurableOperator implements OperatorMemoryHandle, MergeProgress {

    protected static final Logger log = LoggerFactory.getLogger(AbstractSpillableOperator.class);

    // ==================== 常量 ====================

    /** 聚合算子 Phase 2 每批聚合的 key 数（query.agg.perBatchKeys 可配）：collect-evaluate 每批交付给 Python 的 key 数。 */
    protected static final int AGG_PER_BATCH_KEYS = ResourceConfig.aggPerBatchKeys();
    /** 默认卡槽数（也是设计峰值口径：{@code SLOT_COUNT × memoryLimit × spillRatio}）。 */
    protected static final int SLOT_COUNT = 3;
    /**
     * 自适应后的最小卡槽数：一槽接收、一槽异步写。再少就退化成同步溢写的流水线。
     *
     * <p>降为 2 槽时单槽预算放大 {@code SLOT_COUNT / MIN_SLOT_COUNT = 1.5} 倍，
     * 保证 {@code 槽数 × 单槽预算} 与 3 槽设计峰值一致。</p>
     */
    protected static final int MIN_SLOT_COUNT = 2;

    /**
     * 分配器水位兜底阈值（占 {@code query.direct.limit} 的比例）：超过即先把各分区在收槽位
     * 同步溢写完再收新页。80% 与 {@code computeSlotBytesThreshold} 的峰值封顶同源 ——
     * 单槽阈值的设计峰值本就不该越过它，越过说明「异步溢写来不及」（见 spillAllPartitionsOnPressure）。
     */
    private static final double SPILL_ALLOC_HIGH_WATERMARK = 0.80;
    /** 溢写/拉取批次不在此处定义：聚合用 query.agg.spill.perBatchKeys，窗口用 query.window.spill.perBatchRows（写）与 query.window.spill.fetchPerKeys（读），各子类独立。 */
    protected static final int DEFAULT_PARTITIONS = 4;
    /**
     * Phase 2 输出中转队列容量（页数）。有界 ⇒ 生产者（归并任务）满了阻塞 = 背压传到下游，
     * 峰值内存 = 容量 × 页大小，<b>与结果总行数无关</b>。
     */
    private static final int OUTPUT_QUEUE_CAPACITY = 8;

    /** 同 JVM 内算子实例序号，配合 PID 保证溢写目录跨进程、跨实例唯一。 */
    private static final AtomicLong INSTANCE_SEQUENCE = new AtomicLong();

    /** 已打过「计划预算超本地上限」告警的算子类型（每类只打一次，避免逐实例刷屏）。 */
    private static final Set<String> BUDGET_CLAMP_WARNED = ConcurrentHashMap.newKeySet();

    /**
     * 归并进度 tick（{@link MergeProgress}）：Phase 2 每推进一步自增。心跳线程据此判断「不吐页但仍在
     * 归并」的算子未挂起 —— 否则长归并（远超上游收页结束）会被 Master 结果看门狗误杀。
     */
    private final AtomicLong mergeTicks = new AtomicLong();

    /** 溢写根目录轮转游标：query.spill.dir 配了多目录时，逐个实例摊到不同盘。 */
    private static final AtomicInteger SPILL_ROOT_SEQUENCE = new AtomicInteger();

    // ==================== 实例字段 ====================

    protected Operator upstream;
    protected final long memoryLimit;
    /**
     * 单分区单槽溢写阈值（见 {@link #computeSlotBytesThreshold()}）。<b>可变</b>：FragmentExecutor
     * 在 {@link #doOpen()} 前按本片段真正会收到数据的 shuffle 桶数 {@link #setBudgetPartitions(int)} 重算 ——
     * 只持有 1 个桶的片段不该按布局分区数（如 24）摊薄预算。
     */
    protected volatile long slotBytesThreshold;
    /**
     * 摊薄阈值所用的桶数（默认 = 布局分区数 {@link #numPartitions}）。真实分发时由调度层按
     * {@code ExchangeInStep.owned()} 设为该片段实际拥有的桶数，最低 1。
     */
    protected volatile int budgetPartitions;
    /**
     * 本实例每分区的卡槽数（3 或 2，见 {@link #selectSlotCount()}）。分区在首次累积时按此创建，
     * 故 {@link #setBudgetPartitions(int)} 必须在 {@code open()} 之前调用。
     */
    protected volatile int slotCount = SLOT_COUNT;
    private boolean slotChoiceLogged;
    protected final BufferAllocator allocator;
    protected final int numPartitions;

    @SuppressWarnings("unchecked")
    protected PartitionState<S>[] partitions;

    protected Schema inputSchema;
    protected List<Field> groupKeyFields;
    protected List<String> groupKeyColumns;

    protected boolean upstreamExhausted;
    /**
     * Phase 2 是否已启动（旧字段 {@code mergePhaseDone} 的「已跑完」语义在流式改造后不再成立 ——
     * 归并边跑边吐页，不能等「全部完成」才认为 Phase 2 结束，见 {@link #doNext()}）。
     */
    protected boolean phase2Started;
    /**
     * Phase 2 输出页的<b>有界</b>中转队列。归并任务（生产者）{@link #emitPage} 入队，消费者
     * （{@link #doNext()}）并发排空；队列满则生产者阻塞 ⇒ 峰值内存 = 队列容量 × 页大小，与结果
     * 总行数无关。
     *
     * <p><b>为什么必须改</b>：旧实现是无界 {@code ConcurrentLinkedQueue}，且「全部分区归并完才吐
     * 第一页」（{@code f.get(120s)}）⇒ 整个结果集（可上亿行）整份停在算子堆外内存里，释放与下游
     * 消费速度脱钩，正是 worker 内存不释放、机器被拖死的根因。</p>
     */
    protected final BlockingQueue<Page> outputQueue;
    /** Phase 2 仍在跑的归并任务数（归零且队列排空 = 真 EOF）。 */
    private final AtomicInteger phase2Remaining = new AtomicInteger();
    /** 首个分区归并失败（fail-fast：绝不静默当成功吐残缺结果）。 */
    private final AtomicReference<Throwable> phase2Failure = new AtomicReference<>();
    /**
     * Phase 2 生产者<b>被背压挡住</b>的累计时长（{@link #emitPage} 里 {@code offer} 超时的部分）。
     * 排障用：该值占 Phase 2 大头 ⇒ 瓶颈在<b>下游消费</b>（结果回传链路），不在读/归并本身；
     * 该值很小而 Phase 2 仍很慢 ⇒ 瓶颈在本算子的归并/磁盘。默认不打印（仅 &gt;0 时于 {@code doClose} 打一行）。
     */
    private final AtomicLong emitBlockNanos = new AtomicLong();
    /** 已关闭标记：生产者 / 消费者的阻塞等待据此退出（取消 / 失败后无人排空队列）。 */
    protected volatile boolean closed;
    protected ExecutorService spillExecutor;

    /**
     * Phase 2 分区归并线程池（每次 Phase 2 新建、提交完立即 shutdown；保留引用供 {@link #doClose()} 收尾）。
     *
     * <p><b>为什么必须留字段</b>：取消路径下 {@link #doNext()} 在 {@code outputQueue.poll()} 收到
     * {@code InterruptedException} 就立刻抛出返回，<b>已提交的归并任务还在跑</b>；而调用方
     * （{@code FragmentExecutor.runAndStream}）的 finally 紧接着调 {@code close()} —— 后者靠
     * {@code closed} 立旗 + {@code shutdownNow()} 收拢这些任务。若此时直接清空
     * 槽位状态（{@code groupStates} / {@code keyVectors}）并关掉分配器，正在跑的
     * {@code buildOutputBatches} 就会读空列表 → {@code Index 125238 out of bounds for length 0}
     * （实测集群日志），半成品批次 / 已入队的页无人回收 → Arrow 泄漏（{@code Memory was leaked by query}）。</p>
     */
    private volatile ExecutorService phase2Executor;

    /**
     * 子类置 true：Phase 2 各分区<b>并行归并</b>，但「吐页」阶段按活跃分区升序<b>串行</b>。
     *
     * <p>为什么需要：下游 {@link WindowFunctionOperator} 依据「相邻行的 PARTITION BY 键」识别分区边界。
     * 同一工人持有多个 shuffle 桶时，多分区 WindowSort 并发吐出的页若交错，下游会把同一分区误判成
     * 多次分区切换 → 静默算错 RANK / 累计帧。聚合类下游不按相邻行感知分区，保持并行即可。</p>
     */
    protected boolean orderedEmit;

    /** Phase 2 有序输出门（{@link #orderedEmit} 开启时创建；null = 无序，可自由交错）。 */
    private volatile EmitGate emitGate;

    /**
     * 当前溢写目录（{@code <root>/<spillDirName>}）。<b>可变</b>：所在盘达到使用率上限时，
     * {@link #spillDirForWrite()} 会换到 {@code query.spill.dir} 里另一块合格的盘（见 {@link SpillDirs}）。
     */
    protected volatile Path spillDir;

    /** 本实例的目录名（{@code <算子类型>-p<PID>-<实例序号>}）；换盘时只换父目录，名字不变。 */
    protected final String spillDirName;

    /** 本实例用过的全部溢写实例子目录（换盘后不止一个）—— 关闭时逐个删干净。 */
    protected final Set<Path> spillDirsUsed = ConcurrentHashMap.newKeySet();

    /** 溢写目录占用采样的最小间隔：监控 300ms 一拍，目录遍历不必每拍都做（且别和溢写 I/O 抢盘）。 */
    private static final long SPILL_DISK_SAMPLE_INTERVAL_NANOS = 1_000_000_000L;
    /** 上次目录占用采样时刻（ns，0 = 从未采过）。 */
    private final AtomicLong lastSpillDiskSampleNanos = new AtomicLong(0L);

    /**
     * 溢写统计转发回调（可空）。包装算子（{@link SortMergeJoinOperator} 汇总两侧
     * {@link JoinSortOperator}）据此把子算子的溢写字节 / 文件数 / 触发次数计入自己的
     * {@link OperatorStats} —— 否则监控注册的是包装算子，它的计数恒 0，而真正的溢写全在子算子里。
     */
    private volatile SpillStatsListener spillStatsListener;

    /** 子算子 → 包装算子的溢写事件转发（默认方法保证只需实现关心的那一个）。 */
    public interface SpillStatsListener {
        void onSpillBytes(long bytes);
        default void onSpillFile() {}
        default void onSpillTrigger() {}
        default void onCompactionBytes(long bytes) {}
    }

    /** 累积超内存预算时的溢写策略（默认 {@link #SPILL} 沿用旧行为）。 */
    public enum SpillPolicy {SPILL, WARN, ERROR}

    /** 本算子实例的溢写策略。默认 SPILL；Planner 对「顶层 ORDER BY 无 LIMIT 的全局排序」设 ERROR/WARN。 */
    protected volatile SpillPolicy spillPolicy = SpillPolicy.SPILL;
    private volatile boolean spillWarned;

    // ==================== 构造函数 ====================

    protected AbstractSpillableOperator(String operatorName, String operatorType, int stages,
                                        Operator upstream, long memoryLimit, int numPartitions) {
        super(operatorName, operatorType, stages);
        this.upstream = upstream;
        // 计划预算由 Master 按 Master 进程的 slot.memory 规划，而分配器上限（query.direct.limit）由
        // 本 Worker 自己的配置决定 —— 两机 conf 不一致时，计划预算会高于本地上限：溢写阈值还在
        // 更外面，算子先撞 Arrow OOM（报 OOM 但阈值从未触发）。构造时按本地反推上限封顶（配置一致
        // 时反推值 = 本地 slot ⇒ 无操作），保证阈值/守卫总是先于分配器硬上限生效。
        long localCap = ResourceConfig.localOperatorBudgetCap();
        if (memoryLimit > localCap && BUDGET_CLAMP_WARNED.add(operatorType)) {
            log.warn("[预算] {} 计划 memoryLimit {} 超过本节点可支撑上限 {}（query.direct.limit={}）——"
                            + "已按本地上限封顶。通常意味着 Master 与 Worker 的内存配置不一致，"
                            + "请核对两机 conf 的 system.<role>.memory / query.slot.memory / query.direct.limit",
                    operatorType, formatBytes(memoryLimit), formatBytes(localCap),
                    formatBytes(ResourceConfig.queryDirectLimit()));
        }
        if (memoryLimit > localCap) {
            memoryLimit = localCap;
        }
        this.memoryLimit = memoryLimit;
        // 单槽阈值 = 算子预算 × 溢写比例 ÷ 桶数（下限见 computeSlotBytesThreshold）：
        // 本算子同时持有 numPartitions 个分区，每个分区若干个槽 —— 预算得<b>摊到各分区</b>，
        // 否则 P 个分区各按「整个算子预算」累积，总占用 = P × 槽数 × 阈值，会先撞「按单分区派生的」
        // 分配器硬上限（query.direct.limit），此时任一单槽都还没到阈值 ⇒ 触发的是 Arrow OOM 而非溢写
        // （表现：row_number() over(partition by …) 直接把 Worker 撑挂）。
        // 真实桶数在分发时由 setBudgetPartitions 修正（只拥有 1 个桶的片段按 1 摊薄）。
        this.numPartitions = numPartitions;
        this.budgetPartitions = Math.max(1, numPartitions);
        selectSlotCount();
        this.slotBytesThreshold = computeSlotBytesThreshold();
        // 实例序号：溢写目录名要按实例唯一（同 JVM 内多个同类算子并发时，目录重名会互相覆盖/误删）。
        // 子分配器的 Arrow 名字由 NodeMemory 内部按序自增，无需外部保证唯一。
        long instanceSeq = INSTANCE_SEQUENCE.incrementAndGet();
        // Arrow 向量走堆外内存：分配器是<b>进程级共享根</b>（NodeMemory）的子分配器 ——
        // 算子有独立上限（query.direct.limit），但全进程堆外总量受节点预算硬约束；超限抛 OOM
        // （查询失败）而非无限增长被内核 OOM-killer 杀进程。类别按算子类型归组（监控可见）。见 NodeMemory。
        this.allocator = NodeMemory.shared()
                .newOperatorAllocator(getStats().getOperatorType(), ResourceConfig.queryDirectLimit());
        @SuppressWarnings("unchecked")
        PartitionState<S>[] pa = (PartitionState<S>[]) new PartitionState[numPartitions];
        this.partitions = pa;
        this.outputQueue = new ArrayBlockingQueue<>(OUTPUT_QUEUE_CAPACITY);
        this.upstreamExhausted = false;
        this.phase2Started = false;
        // 溢写根目录：query.spill.dir（默认 <DOJAO_HOME>/spill），配多个时按实例轮转摊到各块盘。
        // spillDir 必须按实例唯一（PID + 实例序号）：若只按 operatorId（=类型名）建目录，同 JVM 内
        // 多个 HashAggregation/WindowSort 实例会互相覆盖溢写文件，且先关闭者递归删除整个共享目录
        // → 其余实例 Phase 2 写文件 NoSuchFileException。
        List<Path> spillRoots = ResourceConfig.spillDirs();
        Path spillRoot = spillRoots.get(Math.floorMod(SPILL_ROOT_SEQUENCE.getAndIncrement(), spillRoots.size()));
        this.spillDirName = getStats().getOperatorId() + "-p" + ProcessHandle.current().pid()
                + "-" + instanceSeq;
        this.spillDir = spillRoot.resolve(spillDirName);
    }

    /** 更新上游算子引用（列裁剪优化使用，须在 {@link #doOpen()} 前调用）。 */
    public void setUpstream(Operator upstream) { this.upstream = upstream; }

    /**
     * 按本片段<b>实际拥有的 shuffle 桶数</b>重算单槽阈值（须在 {@link #doOpen()} 前调用）。
     *
     * <p>为什么需要：布局分区数（如 {@code query.master.parallelism = 24}）是全局分桶数，
     * 而每个可溢写片段往往只分到其中一部分桶（{@code ExchangeInStep.owned()}）。旧实现按布局
     * 分区数摊薄，只拥 1 个桶的片段也按 24 除 ⇒ 阈值被白白缩小 24 倍。这里按真实桶数摊薄，
     * 只拥 1 个桶的片段拿到完整算子的 {@code memoryLimit × spillRatio}。</p>
     *
     * @param owned 实际拥有（会收到数据）的桶数；≤0 视为不修正
     */
    public void setBudgetPartitions(int owned) {
        if (owned <= 0) return;
        this.budgetPartitions = Math.min(owned, Math.max(1, numPartitions));
        selectSlotCount();
        this.slotBytesThreshold = computeSlotBytesThreshold();
        if (slotCount == MIN_SLOT_COUNT && !slotChoiceLogged) {
            slotChoiceLogged = true;
            log.info("[溢写] {} 卡槽自适应 3 → 2：单桶单槽预算 {} < 下限 {}（owned={}），"
                            + "单槽阈值抬到 {}；设计峰值不变，溢写文件数约少三分之一",
                    getStats().getOperatorId(),
                    formatBytes((long) (memoryLimit * ResourceConfig.spillRatio() / budgetPartitions)),
                    formatBytes(ResourceConfig.spillSlotMinBytes()),
                    budgetPartitions, formatBytes(slotBytesThreshold));
        }
    }

    /**
     * 按单桶单槽目标预算选择卡槽数：低于 {@code query.spill.slot.minBytes} 用 2 槽（否则 3 槽）。
     *
     * <p>为什么不是恒 3 槽：单槽预算十几 MB 时，一次溢写（排序 + 写盘）只要几十~几百毫秒，而攒满
     * 下一槽要几秒 —— 溢写占空比通常 &lt;20%，第 3 槽永远等不到「两写一收」同时发生的场景，
     * 等于白占 1/3 峰值额度。降到 2 槽后单槽预算 ×1.5（{@code SLOT_COUNT / MIN_SLOT_COUNT}），
     * 攒批更快满、但每次写的批次更大 ⇒ 溢写次数与文件数约少 1/3，峰值
     * {@code 槽数 × 单槽预算 × ratio} 与 3 槽设计完全一致。</p>
     *
     * <p>反例（保留 3 槽）：单槽预算本就很大（低并发 / 少桶），或慢盘上写盘时间接近攒批时间 ——
     * 此时确实需要「两槽写、一槽收」的额外缓冲。配置 0 则关闭本自适应，恒用 3 槽。</p>
     */
    private void selectSlotCount() {
        long min = ResourceConfig.spillSlotMinBytes();
        if (min <= 0) {
            slotCount = SLOT_COUNT;
            return;
        }
        int parts = Math.max(1, budgetPartitions);
        long perSlot = (long) (memoryLimit * ResourceConfig.spillRatio() / parts);
        slotCount = perSlot < min ? MIN_SLOT_COUNT : SLOT_COUNT;
    }

    /** 当前单槽阈值（监控/日志可读）。 */
    public long slotBytesThreshold() { return slotBytesThreshold; }

    /**
     * 单分区单槽溢写阈值：{@code 单槽预算 × spillRatio ÷ 桶数}，再抬到
     * {@code query.spill.minPartitionBytes} 下限（下限只抬高，不会压低已更大的 base）。
     *
     * <p>单槽预算 = {@code memoryLimit}（3 槽）或 {@code memoryLimit × 3/2}（2 槽，见
     * {@link #selectSlotCount()}），故设计峰值 {@code 槽数 × 单槽预算 × ratio} 恒等于
     * {@code SLOT_COUNT × memoryLimit × ratio} —— 减槽不降预算，只是把第三槽的额度折进前两槽。</p>
     *
     * <p>抬高下限时必须约束峰值。算子的设计峰值 = {@code 桶数 × 槽数 × 阈值}，硬上限是
     * {@code query.direct.limit}（算子分配器上限，撞上即 Arrow OOM —— 此时任一槽都还没到阈值，
     * 溢写根本不会触发）。两个封顶各管一件事：</p>
     * <ul>
     *   <li><b>峰值封顶</b>：严格边界是 {@code T ≤ direct.limit ÷ (槽数 × 桶数)}；实现再乘
     *       {@code spillRatio}（与 base 同一安全系数）⇒ 峰值最多用掉硬上限的 80%。</li>
     *   <li><b>单槽封顶</b>：一个槽的阈值不得超过算子可用预算 {@code 单槽预算 × spillRatio}。
     *       这一条与峰值无关，只防「单槽比整个算子还能用」的荒谬值。</li>
     * </ul>
     *
     * <p>base 在设计上已满足峰值约束（推导默认配置保证 {@code 3 × memoryLimit × spillRatio ≤ direct.limit}），
     * 所以最终峰值 ≤ {@code max(原设计峰值, 0.8 × direct.limit)}。若手工把 direct.limit 配得
     * 比 {@code 2.4 × slot.memory} 还小，base 本身就会先撞 OOM，下限封顶无能为力。</p>
     */
    private long computeSlotBytesThreshold() {
        int parts = Math.max(1, budgetPartitions);
        double ratio = ResourceConfig.spillRatio();
        long effectiveLimit = slotCount >= SLOT_COUNT
                ? memoryLimit
                : (long) (memoryLimit * (double) SLOT_COUNT / slotCount);
        long threshold = (long) (effectiveLimit * ratio / parts);
        long floor = ResourceConfig.spillMinPartitionBytes();
        if (floor > 0) {
            long cap = (long) (ResourceConfig.queryDirectLimit() * ratio
                    / ((long) slotCount * parts));
            floor = Math.min(floor, cap);
            floor = Math.min(floor, Math.max(1L, (long) (effectiveLimit * ratio)));
            threshold = Math.max(threshold, floor);
        }
        return Math.max(1L, threshold);
    }

    // ==================== 归并进度（MergeProgress） ====================

    /**
     * 归并推进一步：Phase 2 每写完一个输出批 / 每吐出一页 / 每处理完一个 key 批时由子类调用。
     * 多线程安全（Phase 2 分区归并任务并发跑，tick 用原子量）。
     */
    protected void bumpMergeProgress() { mergeTicks.incrementAndGet(); }

    /**
     * 本算子（连同其上游链）的累计归并进度。向上游透传 —— 链式片段（join→窗口/聚合）或
     * 顶层排序尾链里，真正在归并的可能是下游任一个溢写算子，心跳只看链顶即可覆盖全部。
     */
    @Override
    public long mergeProgressTicks() {
        long own = mergeTicks.get();
        Operator up = upstream;
        return up instanceof MergeProgress mp ? own + mp.mergeProgressTicks() : own;
    }

    // ==================== Phase 2 输出（有界中转 + 背压） ====================

    /**
     * 把一页输出放进有界中转队列 —— <b>Phase 2 归并任务（生产者）</b>调用，队列满则阻塞等待消费者
     * 排空（背压）。算子已关闭 / 被取消则丢弃本页并立即释放。
     *
     * <p>与 {@link SortMergeJoinOperator} 的 emit 同构：{@code offer(超时)} + {@code closed}
     * 复查，保证取消路径下生产线程能退出（消费者不再排空时不会无限阻塞）。</p>
     */
    protected void emitPage(Page page) {
        while (!closed) {
            long t0 = System.nanoTime();
            try {
                if (outputQueue.offer(page, 100, TimeUnit.MILLISECONDS)) {
                    emitBlockNanos.addAndGet(System.nanoTime() - t0);
                    return;
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
            // offer 超时 = 队列满 = 下游没排空 ⇒ 这一段就是「背压阻塞」时长
            emitBlockNanos.addAndGet(System.nanoTime() - t0);
        }
        try { page.close(); } catch (Exception ignored) {}
    }

    /**
     * 分区归并失败 → 套上算子级上下文上抛（Error 直通）。
     *
     * <p>旧实现只给一句「Phase 2 分区归并失败」，外层再包成「Operator Limit next failed」——
     * 用户看到的是一整条算子链，<b>看不出失败是哪一类</b>（堆外 OOM / 磁盘写满 / 溢写读回异常），
     * 也就无法判断该调内存、清磁盘还是改 SQL。这里把现场信息直接写进 message。</p>
     */
    private RuntimeException phase2Failed(Throwable t) {
        if (t instanceof Error err) throw err;
        return new Phase2Exception("Phase 2 分区归并失败：" + describePhase2Failure(t), t);
    }

    /**
     * Phase 2 分区归并失败（带现场信息）。
     *
     * <p>单独成型（而不是普通 {@code RuntimeException}）有两个用处：</p>
     * <ul>
     *   <li>{@link AbstractMeasurableOperator#rootCauseSummary} 认得它，把这整条现场信息带进
     *       「Operator Limit next failed: …」外壳 —— 否则上游只把它当普通 cause，退回只显示最深一层；</li>
     *   <li>上层可按类型判断「这是溢写/归并阶段失败」而不用解析字符串（缺陷报告要求保留原始
     *       cause 类型以便降级/重试；原始异常仍完整挂在 {@code getCause()} 上）。</li>
     * </ul>
     */
    public static final class Phase2Exception extends RuntimeException {
        public Phase2Exception(String message, Throwable cause) {
            super(message, cause);
        }
    }

    /**
     * Phase 2 归并失败的现场信息 —— 让「Operator Limit next failed」这类外壳自带可诊断上下文。
     *
     * <p>内容对齐缺陷报告 §7.1 的要求：</p>
     * <ul>
     *   <li><b>算子</b>：类型 + 溢写目录名（{@code <算子>-p<PID>-<序号>}，与 worker 日志里
     *       {@code [溢写] ... 目录 ...} 那行逐字对应，据此定位到具体实例）；</li>
     *   <li><b>溢写量</b>：累计溢写字节 + 已写批次文件数（判断是否走到了溢写路径、溢写了多少）；</li>
     *   <li><b>磁盘</b>：溢写目录 + 剩余/总空间 + 使用率上限（区分「盘满了」与「内存不够」）；</li>
     *   <li><b>根因</b>：异常链最深一层的类型 + 首行 message（完整栈仍在 cause 里）；</li>
     *   <li><b>处置建议</b>：按根因分类给可操作动作，而不是丢给用户一堆算子名。</li>
     * </ul>
     */
    String describePhase2Failure(Throwable t) {
        StringBuilder sb = new StringBuilder();
        sb.append("operator=").append(getStats().getOperatorId())
                .append(", 实例=").append(spillDirName)
                .append(", pid=").append(ProcessHandle.current().pid())
                .append(", spillDir=").append(spillDir)
                .append("（").append(SpillDirs.describeFreeSpace(spillDir))
                .append("，上限 ").append(SpillDirs.describeUsageLimit()).append("）")
                .append(", spillBytes=").append(formatBytes(getStats().getSpilledBytes()))
                .append(", spillFiles=").append(spillFileCount())
                .append(", spillTriggers=").append(getStats().getSpillTriggers())
                .append(", arrow=").append(formatBytes(allocator.getAllocatedMemory()))
                .append('/').append(formatBytes(allocator.getLimit()))
                .append(", 根因=").append(rootCauseSummary(t))
                .append("。").append(failureHint(t));
        return sb.toString();
    }

    /** 本算子各分区已写出的溢写文件总数（含归并重写产生的批次文件）。 */
    private long spillFileCount() {
        long files = 0;
        PartitionState<S>[] pa = partitions;
        if (pa == null) {
            return 0;
        }
        for (PartitionState<S> p : pa) {
            if (p != null) {
                files += p.batchCount.get();
            }
        }
        return files;
    }

    /** 按根因分类给处置建议（各分支都指向「用户能马上做的一件事」）。 */
    private static String failureHint(Throwable t) {
        Throwable root = t;
        for (int depth = 0; root.getCause() != null && root.getCause() != root && depth < 32; depth++) {
            root = root.getCause();
        }
        String msg = root.getMessage() == null ? "" : root.getMessage();
        String cls = root.getClass().getSimpleName();
        if (root instanceof Error || cls.contains("OutOfMemory") || msg.contains("OutOfMemory")
                || msg.contains("Unable to allocate")) {
            return "溢写/归并阶段堆外内存不足（分配失败，不是算错结果）：可调小 "
                    + "query.window.spill.perBatchRows / query.agg.spill.perBatchKeys（单批更小），"
                    + "或调大单算子堆外预算 query.direct.limit；若为 ORDER BY 无 LIMIT 的全量全局排序，"
                    + "优先加 LIMIT 缩小结果集。";
        }
        if (root instanceof SpillDirs.SpillSpaceException
                || msg.contains("No space left on device") || msg.contains("空间不够")) {
            return "溢写磁盘空间不足：清理 spillDir 所在盘，或把 query.spill.dir 指到大盘；"
                    + "若为 ORDER BY 无 LIMIT 的全量全局排序，加 LIMIT 可显著降低溢写量。";
        }
        if (root instanceof java.io.IOException) {
            return "溢写文件读写失败（读回自己写下的溢写段时出错）：请检查 spillDir 的读写权限与盘状态；"
                    + "若为 ORDER BY 无 LIMIT 的全量全局排序，优先加 LIMIT 或缩小数据范围。";
        }
        return "请按「根因」分类处理；若为 ORDER BY 无 LIMIT 的全量全局排序，"
                + "加 LIMIT 或缩小数据范围可规避单分区全量排序。";
    }

    /**
     * 设置累积超内存预算时的策略（须在 {@link #doOpen()} 前调用；默认 {@link SpillPolicy#SPILL}）。
     *
     * <p>Planner 对<b>顶层 ORDER BY 无 LIMIT 的全量全局排序</b>设 ERROR/WARN：此类查询会把整个结果集
     * 收拢到 Master 单点排序，超预算溢写会写满 Master 磁盘、极慢——宁可拒绝并提示加 LIMIT，也不静默溢写。
     * 窗口分区排序 / 哈希聚合 / 带 LIMIT 的 ORDER BY 保持默认 SPILL，不受影响。</p>
     */
    public void setSpillPolicy(SpillPolicy policy) {
        if (policy != null) this.spillPolicy = policy;
    }

    /** 溢写被策略拒绝时的错误文案（含放开的 conf 指引）。 */
    private String describeSpillRejected() {
        return getClass().getSimpleName() + " 累积数据超过内存预算（threshold≈"
                + formatBytes(slotBytesThreshold) + " / memoryLimit=" + formatBytes(memoryLimit)
                + "）但溢写被禁用（spillPolicy=ERROR）。若为顶层 ORDER BY 无 LIMIT 的全量全局排序："
                + "会把整表收拢到 Master 并整表排序，超预算溢写将占满 Master 磁盘、极慢且危险，故默认拒绝。"
                + "请加 LIMIT（如 ORDER BY ... LIMIT n）或缩小数据范围；确需全量排序可在 conf/dojao.conf 设 "
                + "query.sort.topSpillPolicy=warn（告警后溢写）或 spill（静默溢写）。";
    }

    // ==================== 子类抽象方法 ====================

    /** 创建新槽位 */
    protected abstract S createSlot(BufferAllocator allocator);

    /** 单行写入（子类决定是 accumulate 还是 append） */
    protected abstract void addRow(S slot, Page input, int row);

    /** 页前准备（默认 no-op，WindowSort 子类覆盖以初始化 accumulator） */
    protected void prepareSlot(S slot, Page input) {}

    /** 分组键列名 */
    protected abstract List<String> resolveGroupKeyColumns();

    /** 从 schema 解析键字段 */
    protected abstract List<Field> resolveGroupKeyFields(Schema schema);

    /** Phase 2 溢写路径：归并溢写文件 → 输出 */
    protected abstract void mergeAndOutput(PartitionState<S> pa, int pid) throws Exception;

    /** Phase 2 内存路径：从槽位直接输出 */
    protected abstract void outputMemory(PartitionState<S> pa, int pid) throws Exception;

    // ==================== 生命周期 ====================

    /**
     * 取本次溢写的目标目录，并在需要时换盘 —— <b>每次真正写溢写文件前都调用</b>。
     *
     * <p>当前盘使用率合格 → 原样返回（绝大多数情况，代价只有一次 statfs）。超上限
     * （{@code query.spill.disk.maxUsage}，默认 0.8）→ 换 {@code query.spill.dir} 里另一块合格的盘，
     * 换了就打日志并建目录、登记进 {@link #spillDirsUsed}（关闭时连同旧目录一起删）。所有候选盘都
     * 超上限 → 抛 {@link SpillDirs.SpillSpaceException}（查询失败并列出全部候选目录与使用率），
     * 而不是把盘写爆。</p>
     */
    protected Path spillDirForWrite() throws IOException {
        Path dir = spillDir;
        if (SpillDirs.hasRoom(dir)) {
            return dir;
        }
        Path other = SpillDirs.pickUsableDir(dir, spillDirName);
        log.warn("[溢写] {} 当前目录 {} 所在盘已用 {}（上限 {}）→ 换到 {}",
                getStats().getOperatorId(), dir, SpillDirs.describeUsage(dir),
                SpillDirs.describeUsageLimit(), other);
        Files.createDirectories(other);
        spillDirsUsed.add(other);
        SpillDirs.register(other);
        spillDir = other;
        return other;
    }

    @Override
    protected void doOpen() throws Exception {
        upstream.open();
        this.spillExecutor = Executors.newVirtualThreadPerTaskExecutor();
        Files.createDirectories(spillDir);
        spillDirsUsed.add(spillDir);
        // 登记到 JVM 关闭钩子：Ctrl+C / SIGTERM（systemd stop）时钩子会把这些目录删掉
        SpillDirs.register(spillDir);
        // 溢写目录直接打到日志：用户最常问「溢写到哪个盘了」，一目了然（query.spill.dir 可配）
        log.info("[溢写] {} 目录 {}", getStats().getOperatorId(), spillDir);
        this.groupKeyColumns = resolveGroupKeyColumns();
    }

    /**
     * <b>取消检查点</b> —— Phase 1 收页循环与 Phase 2 归并 / 压缩 / 交付循环每轮调用一次。
     *
     * <p>取消只靠线程中断传播，但纯 CPU 循环（K 路归并、多轮压缩、collect 交付、排序拼接）
     * 没有任何阻塞点，中断标记永远不会被读到：{@link #doClose()} 的 {@code shutdownNow()} 只能
     * 「请求」退出，线程照样把整份溢写归并烧完 —— 表现就是任务已停（WebUI Running=0）、
     * 各 Worker CPU 仍 98~99%、堆外内存不释放。这里显式抬头，让取消立刻生效。</p>
     *
     * <p>抛的是 <b>unchecked</b> 的 {@link CancellationException}：子类的归并 / 压缩方法签名各异
     * （{@code throws IOException} / 无 throws），受检异常会把改动扩散到每个私有方法。收口点
     * （{@link #startPhase2()} 的归并任务、{@code JoinSortOperator} 的并行线程）都显式捕获它并
     * 静默收手，<b>不会</b>记成「分区归并失败」。</p>
     */
    protected void checkCancelled() {
        if (closed || Thread.currentThread().isInterrupted()) {
            throw new CancellationException("operator cancelled: " + getStats().getOperatorId());
        }
    }

    @Override
    protected synchronized Page doNext() throws Exception {
        // ====== Phase 1: 消费上游，三缓冲异步溢写 ======
        // synchronized：本算子可能被多线程并发消费（如 HashPartition 的 N 个 distributor
        // 线程共享拉取 → 聚合/窗口累积 + Phase 2 归并 + outputQueue 取页必须串行）。
        // 否则 ensureTransfers 的 keyTransfers.clear()/refill、groupStates.add() 等在并发下
        // 竞争 → IndexOutOfBoundsException（"Index 0 out of bounds for length 0"）。
        // 聚合累积本质串行，锁只让消费线程排队，无死锁（上游 scan 生产线程独立、phase2
        // 任务不重入 next()）。
        while (!upstreamExhausted && outputQueue.isEmpty()) {
            // 取消检查：不能等上游自己发现（它可能把中断吞成 EOF），否则取消后仍会跑完整份
            // Phase 2 溢写归并 —— 这正是「停了任务 CPU 仍 100%」的主要来源。
            checkCancelled();
            Page input = upstream.next();
            if (input.isEOF()) { upstreamExhausted = true; break; }
            recordInput(input);
            // ★accumulatePage 可能抛（例如 prepareSlot 里的嵌套键/窗口键闸门）——失败路径同样要关页，
            //   否则异常退出后这张页永不释放，分配器关闭时报 Memory was leaked。
            try {
                accumulatePage(input);
            } finally {
                input.close();
                releaseInput(input);
            }
        }

        // ====== Phase 2: 分区级并行归并（流式，不在本方法内等完成） ======
        if (upstreamExhausted && !phase2Started) {
            // 取消恰好发生在最后一批之后：绝不再起 Phase 2（否则整份溢写归并会在取消后跑完）。
            checkCancelled();
            startPhase2();
        }

        // 边归并边消费：Phase 2 任务把页 emitPage 进有界队列，这里同时排空 —— 数据「流过」本算子，
        // 峰值内存 = 队列容量 × 页大小，与结果总行数无关（旧实现把整份结果攒在无界队列里）。
        while (true) {
            if (closed) return Page.eof();                                 // 已关闭：尽快收手
            Throwable f = phase2Failure.get();
            if (f != null) throw phase2Failed(f);                          // fail-fast：绝不静默少行
            // 生产者全退（remaining 归零是其最后动作 ⇒ 不会再 emit）且队列已空 = 真 EOF。
            // 放在 poll 之前判：重复 next() 收尾时不必每次白等 100ms。
            if (phase2Started && phase2Remaining.get() == 0 && outputQueue.isEmpty()) return Page.eof();
            Page p;
            try {
                p = outputQueue.poll(100, TimeUnit.MILLISECONDS);
            } catch (InterruptedException ie) {
                // 被取消（Master 收尾 / 反向 cancel）≠ 失败：poll 会清掉中断标记，上层
                // （FragmentExecutor）靠它区分「取消」与「真失败」⇒ 补回标记后原样上抛。
                Thread.currentThread().interrupt();
                throw ie;
            }
            if (p != null) return p;
        }
    }

    /**
     * 启动 Phase 2 分区归并（每个活跃分区一个归并任务）—— <b>不在本方法内等待完成</b>：任务是生产者，
     * 边归并边 {@link #emitPage} 到有界队列，由 {@link #doNext()} 并发排空。
     *
     * <p>失败记入 {@link #phase2Failure}（不吞），由消费者 fail-fast 抛出；每个任务在 finally 里递减
     * {@link #phase2Remaining}，归零且队列排空即真 EOF。</p>
     */
    /**
     * 进入「吐页」阶段前的有序门（仅 {@link #orderedEmit} 开启且活跃分区 &gt; 1 时生效）：
     * 等待前一个活跃分区吐完再开始。归并本身（{@code compactPartition}）在调用之前完成，仍并行。
     *
     * <p>不可中断等待：被取消时补回中断标记并立即返回，由后续阻塞点（{@link #emitPage}）收手；
     * 后继分区由任务 finally 的门 {@code endTurn} 放行，不会死锁。</p>
     */
    protected void beginOutput(int pid) {
        EmitGate g = emitGate;
        if (g != null) g.awaitTurn(pid);
    }

    private void startPhase2() {
        phase2Started = true;
        long t1 = System.currentTimeMillis();
        System.err.printf("[%s] Phase 2: key-level concurrent merge...%n", getClass().getSimpleName());

        for (int pid = 0; pid < partitions.length; pid++) {
            if (partitions[pid] != null) {
                partitions[pid].awaitPendingSpills(pid);
                // 溢写在别的线程跑，异常没人读 Future ⇒ 必须在这里（产出任何页之前）检查并上抛，
                // 否则失败=静默丢数据（查询"成功"但少行）。Phase 2 是唯一产出源头，此处最稳妥。
                partitions[pid].checkSpillFailure();
                bumpMergeProgress();   // 每等完一个分区的落盘 → 归并推进（长溢写期间的心跳存活信号）
            }
        }
        // Phase 1 全部落盘、归并尚未删旧文件 = 可预见的占用高点：补一次无节流采样
        captureSpillDiskPeak();
        // ★与监控同一口径：直接读统计数据（Σ dataFileSize 曾是另一套口径，归并重写后会对不上）。
        long spilledBytes = getStats().getSpilledBytes();
        System.err.printf("[%s] Spilled: %s（分区 %d，触发 %d 次，单槽阈值 %s = memoryLimit %s × ratio %.2f ÷ owned %d，slots %d）%n",
                getClass().getSimpleName(),
                spilledBytes > 0 ? formatBytes(spilledBytes) : "0 (all in-memory)",
                partitions.length, getStats().getSpillTriggers(),
                formatBytes(slotBytesThreshold), formatBytes(memoryLimit),
                ResourceConfig.spillRatio(), budgetPartitions, slotCount);

        int activeCount = 0;
        for (PartitionState<S> pa : partitions) {
            if (pa != null && pa.hasData()) activeCount++;
        }
        int[] activePids = new int[activeCount];
        for (int pid = 0, k = 0; pid < partitions.length; pid++) {
            PartitionState<S> pa = partitions[pid];
            if (pa != null && pa.hasData()) activePids[k++] = pid;
        }
        phase2Remaining.set(activeCount);
        if (activeCount == 0) {
            // 空输入收尾：默认不产出（分组聚合 / 去重 / 排序空输入本就该是空结果）；
            // 全局聚合（无分组键）必须补一行 —— SQL 语义要求它恒返回 1 行。见 emitEmptyInput。
            try {
                emitEmptyInput(0);
            } catch (Throwable e) {
                phase2Failure.compareAndSet(null, e);
            }
            System.err.printf("[%s] Phase 2 started: 0 partitions, %d ms%n",
                    getClass().getSimpleName(), System.currentTimeMillis() - t1);
            return;
        }

        // 有序输出门只在「子类要求 + 多活跃分区」时建立；单分区 / 无序下游不引入任何等待。
        final EmitGate gate = (orderedEmit && activeCount > 1) ? new EmitGate(activePids) : null;
        this.emitGate = gate;

        ExecutorService exec = Executors.newFixedThreadPool(activeCount);
        phase2Executor = exec;
        for (int pid = 0; pid < partitions.length; pid++) {
            final int p = pid;
            PartitionState<S> pa = partitions[pid];
            if (pa == null || !pa.hasData()) continue;
            exec.submit(() -> {
                try {
                    checkCancelled();
                    // 分区任务开跑 → 归并推进。子类在归并循环内还有更细粒度的 bump；
                    // 这里兜住「子类未细分」的实现（如 JoinSortOperator），保证心跳不断档。
                    bumpMergeProgress();
                    if (pa.dataFilePath != null) {
                        flushRemainingSlots(pa, p);
                        mergeAndOutput(pa, p);
                    } else {
                        outputMemory(pa, p);
                    }
                    bumpMergeProgress();
                } catch (InterruptedException ie) {
                    // 被取消（shutdownNow / future.cancel(true)）≠ 失败：不记 failure、不打失败日志，
                    // 恢复中断标记后收手（emitPage 内部吞中断，这里兜住子类归并循环抛出的中断）。
                    Thread.currentThread().interrupt();
                } catch (CancellationException ce) {
                    // checkCancelled() 的收口点：取消 ≠ 失败，静默收手（绝不记 phase2Failure）。
                    Thread.currentThread().interrupt();
                } catch (Throwable e) {
                    System.err.printf("[%s] Partition %d failed: %s%n",
                            getClass().getSimpleName(), p, e.getMessage());
                    phase2Failure.compareAndSet(null, e);
                } finally {
                    // 先放行下一个活跃分区的吐页（失败 / 取消也放行，否则后继永等）
                    if (gate != null) gate.endTurn(p);
                    try { pa.close(); } catch (Exception ignored) {}
                    partitions[p] = null;
                    phase2Remaining.decrementAndGet();   // 最后一个动作：归零即「不会再 emit」
                }
            });
        }
        exec.shutdown();   // 不再接新任务（已提交的照跑）
        System.err.printf("[%s] Phase 2 started: %d partitions, %d ms%n",
                getClass().getSimpleName(), activeCount, System.currentTimeMillis() - t1);
    }

    @Override
    protected void doClose() throws Exception {
        // ★ 先立旗：阻塞在有界队列 emitPage 上的归并任务、以及 doNext() 的 poll 等待都要靠它退出
        //   —— 关闭后无人再排空队列，不立旗生产者会一直等下去（与 SortMergeJoinOperator 同构）。
        closed = true;
        // ★先让「等溢写收尾」的消费线程立刻退出：它们可能正卡在 awaitPendingSpills 的 sleep 循环里，
        //   且本线程不会去中断别人 —— 不立分区取消旗，它们会一直等到溢写自己跑完（取消后仍在烧 CPU）。
        PartitionState<S>[] allPartitions = partitions;
        if (allPartitions != null) {
            for (PartitionState<S> p : allPartitions) {
                if (p != null) p.markCancelled();
            }
        }
        // 排障：Phase 2 有多少时间是「被下游背压挡住」而非自己算/读（见 emitBlockNanos 注释）。
        long blockedMs = emitBlockNanos.get() / 1_000_000;
        if (blockedMs > 0) {
            System.err.printf("[%s] Phase 2 背压阻塞：%dms（生产者等下游排空队列，非本算子在读/归并）%n",
                    getClass().getSimpleName(), blockedMs);
        }
        // ★ 再等 Phase 2 的并行归并任务<b>真正退出</b>（与下面的 spillExecutor 同理，之前只等了溢写、漏了归并）。
        //   取消路径下 doNext 已抛出、归并任务仍在跑；此处若径直 groupStates/keyVectors.clear() +
        //   allocator.close()，正在跑的 buildOutputBatches 会读到空列表
        //   → "Index N out of bounds for length 0"，半成品批次/页泄漏（实测 5.5MB）。故所有状态清理与
        //   allocator.close() 必须排在此之后。
        ExecutorService phase2 = phase2Executor;
        if (phase2 != null) {
            // ★ 先清掉本线程的中断标记再等：取消路径下它<b>恒为真</b>（doNext 抛出前刻意补回的），
            //   而 awaitTermination 底层是 Condition.awaitNanos —— 一见中断标记就立刻抛
            //   InterruptedException，于是「等」退化成「不等」，任务照样被并发清状态（实测复现）。
            boolean interrupted = Thread.interrupted();
            try {
                phase2.shutdownNow();   // 中断仍在跑的归并任务（其分批循环里有中断检查 → 迅速收手）
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
                while (!phase2.awaitTermination(1, TimeUnit.SECONDS)) {
                    if (System.nanoTime() >= deadline) {
                        log.warn("[{}] Phase 2 归并任务 60s 未退出，仍继续关闭（其未回收的批次可能泄漏）",
                                getStats().getOperatorId());
                        break;
                    }
                }
            } catch (InterruptedException ie) {
                // 等待期间又被取消（另一路 interrupt）：不再等待，交给 finally 恢复标记后照常收尾
            } finally {
                if (interrupted) Thread.currentThread().interrupt();
            }
        }
        if (spillExecutor != null) {
            // shutdownNow 会 interrupt 运行中的虚拟线程；溢写各阶段都有中断检查点 ⇒ 几十毫秒内退出。
            // 若 10s 仍未退出，说明卡在不可中断的 I/O / 压缩里 —— 明确告警（此前静默 5s 就继续
            // 关分配器，残留溢写线程继续吃 CPU，且随后的分配会撞已关闭的分配器）。
            spillExecutor.shutdownNow();
            try {
                if (!spillExecutor.awaitTermination(10, TimeUnit.SECONDS)) {
                    log.warn("[溢写] {} 仍有溢写任务 10s 未退出（卡在不可中断的写盘/压缩），"
                                    + "已继续关闭；该任务会在当前文件写完后自行退出",
                            getStats().getOperatorId());
                }
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
            }
        }
        Page p;
        while ((p = outputQueue.poll()) != null) {
            try { p.close(); } catch (Exception ignored) {}
        }
        // 删目录前补一次峰值采样：运行期采样可能恰好错过了最后的占用高点。
        // ★必须在 partition.close() 之前 —— 它会删掉各分区的溢写文件，之后再采样恒为 0。
        captureSpillDiskPeak();
        for (PartitionState<S> pa : partitions) {
            if (pa != null) pa.close();
        }
        upstream.close();
        // 清掉本实例用过的全部溢写目录（换过盘就可能有多个），并从关闭钩子名单摘除 ——
        // 算子自己关干净后，钩子不必再走一遍。
        for (Path dir : List.copyOf(spillDirsUsed)) {
            SpillDirs.deleteRecursively(dir);
            SpillDirs.unregister(dir);
        }
        allocator.close();
    }

    // ==================== Phase 1: 累积 & 溢写 ====================

    /**
     * 分配器水位兜底：占用达到上限 {@value #SPILL_ALLOC_HIGH_WATERMARK} 时，先把各分区
     * <b>在收</b>的槽位全部提交溢写并<b>同步等它们收尾</b>，再继续接收新页。
     *
     * <p>为什么单槽阈值不够：多分区 × 每分区 2~3 槽叠加，各槽都没到阈值，分配器总占用却可能
     * 已经贴住硬上限 —— 此时宽行页的一次拷贝（变长缓冲翻倍扩容）就会直接 Arrow OOM。
     * 线上 {@code row_number() over(partition by …)} 正是这样撑挂的：2 个桶 × 3 槽，
     * 落盘占用 601MB / 上限 681MB，下一张宽行页申请 128MB 失败。</p>
     *
     * <p>策略为 ERROR 的算子（顶层无 LIMIT 全量排序拒绝溢写）不走此路：其语义就是「超预算
     * 必须明确报错而不是静默溢写」，交由 {@link #accumulatePage} 的阈值判定处理。</p>
     */
    private void spillAllPartitionsOnPressure() {
        if (spillPolicy == SpillPolicy.ERROR) return;
        long limit = allocator.getLimit();
        long used = allocator.getAllocatedMemory();
        long watermark = (long) (limit * SPILL_ALLOC_HIGH_WATERMARK);
        if (used < watermark) return;

        int submitted = 0;
        for (int i = 0; i < partitions.length; i++) {
            PartitionState<S> p = partitions[i];
            if (p == null) continue;
            S s = p.activeSlot();
            if (s != null && !s.isEmpty()) {
                noteSpillTrigger();
                p.submitSpill(spillExecutor, this, i);
                submitted++;
            }
            // ★逐个分区「提交 → 等完」而不是一次提交全部：一次性提交会让 N 个溢写线程的写出批
            //   与仍在驻留的槽位叠加，在已经吃紧的分配器上再叠 N 份临时缓冲，反而先把内存打爆。
            //   同时这里也等掉了本分区已在跑的溢写 —— 它们的临时缓冲（排序拷贝 / 写出批）才是
            //   此刻占用的主体。
            p.awaitPendingSpills(i);
            p.checkSpillFailure();
        }
        log.info("[溢写] {} 分配器水位 {} ≥ {}（上限 {}）：同步溢写 {} 个分区的在收槽位后再接收新页",
                getStats().getOperatorId(), formatBytes(used), formatBytes(watermark),
                formatBytes(limit), submitted);
    }

    protected void accumulatePage(Page input) {
        // Worker 级背压：本节点堆外用量吃紧时，先短暂等待（让别的算子溢写把内存还回来）再累积本页。
        // 放在「累积」这个「即将占用更多内存」的入口，绝不放溢写/释放路径（否则无法解除背压）。
        NodeMemory.shared().throttle();

        int pid = input.getPartitionId().orElse(0);

        if (inputSchema == null) {
            inputSchema = input.getRoot().getSchema();
            groupKeyFields = resolveGroupKeyFields(inputSchema);
            // 分组 / 分区 / join 排序键：嵌套列没有定义相等性与排序语义，入口显式拒绝
            NestedTypeSupport.requireSupported(groupKeyFields, getStats().getOperatorId() + " 的分组/排序键");
        }

        ensurePartition(pid);
        PartitionState<S> pa = partitions[pid];
        // 上一轮的异步溢写可能已失败（如磁盘写满）→ 立刻上抛，不再继续吞数据
        pa.checkSpillFailure();

        // 分配器整体吃紧时先把各分区在收 / 在写的数据落盘（详见方法注释），再接收本页
        spillAllPartitionsOnPressure();

        S active = pa.activeSlot();
        if (active == null) {
            active = createSlot(allocator);
            pa.slots.set(pa.activeIdx, active);
        }
        // ★页感知触发：不能只看「当前槽位已超阈值」—— 宽行（单行几 KB 的 JSON 列，10k 行/页
        //   即 60MB+）一张页就能把空槽位推过阈值；等加完再看，槽位 + 拷贝时的变长缓冲翻倍扩容
        //   会先撞分配器硬上限（线上：copyColumnBatch 里申请 128MB → Arrow OOM）。
        //   把「本页预计占用」并入判定：加上本页会推过阈值 → 先把旧槽位交出去溢写，本页进新槽。
        long incomingBytes = input.getSizeInBytes();
        if (!active.isEmpty()
                && active.estimateMemoryBytes() + incomingBytes >= slotBytesThreshold) {
            // 策略门：ERROR → 拒绝溢写直接抛错；WARN → 告警一次后照常溢写；SPILL（默认）→ 静默溢写
            SpillPolicy policy = spillPolicy;
            if (policy == SpillPolicy.ERROR) {
                throw new IllegalStateException(describeSpillRejected());
            }
            if (policy == SpillPolicy.WARN && !spillWarned) {
                spillWarned = true;
                System.err.printf("[%s] ⚠ 累积数据超过内存预算（threshold≈%s）将开始溢写；若为顶层 ORDER BY "
                        + "无 LIMIT 的全量排序，建议加 LIMIT 或缩小数据量，或设 query.sort.topSpillPolicy=error "
                        + "直接拒绝%n", getClass().getSimpleName(), formatBytes(slotBytesThreshold));
            }
            noteSpillTrigger();
            // 每次溢写都打印「本槽实际内存 / 本次阈值」：阈值 = memoryLimit × ratio ÷ owned 桶数，
            // 再受 query.spill.minPartitionBytes 下限与 direct.limit 封顶（见 computeSlotBytesThreshold）。
            long slotBytes = active.estimateMemoryBytes();
            log.info("[溢写] {} 分区 {} 第 {} 次：槽位 {} + 本页 {} ≥ 阈值 {}（owned={}，slots={}，memoryLimit={} × ratio {}）",
                    getStats().getOperatorId(), pid, getStats().getSpillTriggers(),
                    formatBytes(slotBytes), formatBytes(incomingBytes), formatBytes(slotBytesThreshold),
                    budgetPartitions, slotCount, formatBytes(memoryLimit),
                    String.format("%.2f", ResourceConfig.spillRatio()));
            pa.submitSpill(spillExecutor, this, pid);
            pa.awaitIdleSlot();
            pa.checkSpillFailure();
            active = pa.activeSlot();
            if (active == null) {
                active = createSlot(allocator);
                pa.slots.set(pa.activeIdx, active);
            }
        }
        prepareSlot(active, input);
        active.addPage(input);
    }

    /**
     * 空输入收尾钩子：Phase 1 没有累积到任何数据（上游一页都没有 / 页全空）时，在 Phase 2
     * 开跑前调用一次，仅供算子<b>直接 {@link #emitPage}</b> 补出必须存在的收尾行。
     *
     * <p>默认不产出 —— 分组聚合、去重、排序的空输入本就该是空结果。全局聚合（无 GROUP BY）
     * 必须覆盖它产出一行聚合初值：{@code SELECT count(*) FROM 空输入} 的 SQL 语义是
     * <b>恒 1 行 count=0</b>，而不是 0 行。否则 UNION ALL 里某个分支恰好过滤干净时，
     * 该分支的 0 行会凭空消失（表现为「4 分支只回 3 行」）。</p>
     *
     * @param pid 分区号（全局聚合恒 0）
     */
    protected void emitEmptyInput(int pid) throws Exception {
    }

    protected void ensurePartition(int pid) {
        if (partitions[pid] == null) {
            partitions[pid] = new PartitionState<>(slotCount);
        }
    }

    /**
     * 溢写任务的<b>取消检查点</b>：跑在虚拟线程上，只能靠中断标记发现取消
     * （{@code doClose()} 的 {@code shutdownNow()} 会 interrupt 运行中的任务）。
     *
     * <p>排序 / 复制 / 遍历键值都是纯 CPU 大循环，没有阻塞点就永远读不到中断标记 ——
     * 表现正是「任务已 kill，Worker CPU 仍 100% 不回落」。各循环每隔一段调用一次。</p>
     */
    static void checkSpillCancelled() {
        if (Thread.currentThread().isInterrupted()) {
            throw new CancellationException("溢写任务被取消");
        }
    }

    protected void spillSlotSync(PartitionState<S> pa, int slotIdx, S slot, int pid) {
        if (slot.isEmpty()) return;
        if (closed || pa.cancelled) return;   // 已关闭：槽位由 PartitionState.close() 统一释放
        VectorSchemaRoot sorted = null;
        long t0 = System.currentTimeMillis();
        try {
            checkSpillCancelled();
            try {
                sorted = slot.buildSortedSpillRoot();
            } catch (RuntimeException e) {
                // 溢写拷贝撞硬上限：与算子链共用中央 OOM 诊断（叶子/父级/根 + 水位 + 预约全账，
                // 同一 OOM 只打一次），并补充溢写现场（槽位 / 阈值 / memoryLimit）。
                OomDiagnostics.logIfArrowOom("溢写拷贝 " + getStats().getOperatorId()
                        + "（" + getStats().getOperatorType() + "，槽位 " + slotIdx + "，"
                        + slot.rowCount() + " 行；单槽阈值 " + formatBytes(slotBytesThreshold)
                        + "，算子 memoryLimit " + formatBytes(memoryLimit) + "）", e);
                throw e;
            }
            long t1 = System.currentTimeMillis();
            checkSpillCancelled();
            BatchWrite written = writeBatchToArrow(pa, sorted, pid);
            long t2 = System.currentTimeMillis();
            if (maintainSpillIndex()) addToIndex(pa, sorted, written.batchIndex());
            // ★只累加本次文件写入量：直接累加分区累计 dataFileSize 会统计成 Σ(k×file) ≈ O(N²)
            // —— 线上曾出现「磁盘 129MB、监控 10.5GB」。
            accountSpilledBytes(written.bytes());
            // 阶段耗时：溢写线程卡住时，这行之前的时间就是「排序」、之后是「写盘/压缩」的依据
            log.info("[溢写] {} 分区 {} 槽位 {} 落盘完成：{} 行，排序 {}ms，写盘 {}ms",
                    getStats().getOperatorId(), pid, slotIdx, sorted.getRowCount(),
                    t1 - t0, t2 - t1);
        } catch (IOException e) {
            throw new RuntimeException("Failed to write Arrow batch for partition " + pid, e);
        } finally {
            // 无论成败都释放：写失败时 sorted/slot 若不 close 会泄漏 Arrow 缓冲（曾见 40MB 泄漏）
            if (sorted != null) { try { sorted.close(); } catch (Exception ignored) {} }
            try { slot.close(); } catch (Exception ignored) {}
            pa.slots.set(slotIdx, null);
        }
    }

    /**
     * 是否在溢写时维护 {@link PartitionState#index 段索引}。默认 {@code true}（Phase 2 按 key 随机回读）。
     *
     * <p>哈希聚合的<b>非 collect</b> Phase 2 改用「按 key 有序的 K 路归并」（见
     * {@code HashAggregationOperator.mergeAndOutput}）后不再需要该索引 —— 索引是
     * {@code O(去重键数)} 的堆内结构（CHM 条目 + 键对象 + 段容器），在高基数 GROUP BY 下会先于
     * 槽位状态撑爆 JVM 堆。子类覆盖返回 {@code false} 即可跳过建索引，让内存只随「文件数 × 单键状态」增长。</p>
     */
    protected boolean maintainSpillIndex() { return true; }

    void spillSlotAsync(PartitionState<S> pa, int slotIdx, S slot, int pid) {
        spillSlotSync(pa, slotIdx, slot, pid);
    }

    /**
     * 输出批能安全容纳的行数 = <b>所有列 {@code valueCapacity} 的最小值</b>。
     *
     * <p>★不能只取首列：Arrow 分配器按<b>字节数</b>向上取整，再换算回行数时不同类型的容量并不相等
     * （实测 {@code allocateNew(50000)} 后一次 {@code reAlloc}：TINYINT = 116504 行、INT = 127100、
     * BIGINT = 129055、BIT = 131072）。若首列恰好比窄列宽，用首列当统一闸门就会让
     * {@code copyRow} 在窄列上越界（线上 {@code index: 116504, length: 1 (expected: range(0, 116504))}）。</p>
     */
    protected static int minValueCapacity(List<FieldVector> vectors) {
        int min = Integer.MAX_VALUE;
        for (FieldVector v : vectors) min = Math.min(min, v.getValueCapacity());
        return min == Integer.MAX_VALUE ? 0 : min;
    }

    // ==================== Arrow IPC ====================

    /**
     * 一次溢写文件写入结果。
     *
     * @param batchIndex 批次号（分区内递增）
     * @param bytes      本文件实际字节数 —— ★统计口径必须用「本次写入量」，不能用
     *                   {@link PartitionState#dataFileSize} 的累计值（那会让 N 次溢写累加成
     *                   Σ(k×file) ≈ O(N²)）；也不能用「前后累计值相减」——3 槽位流水线允许
     *                   两个溢写线程并发，非原子的 {@code +=} 会丢更新，差值随之失真。
     */
    protected record BatchWrite(int batchIndex, long bytes) { }

    /**
     * 设置溢写字节转发回调（{@code null} = 清除）。仅转发字节；需要文件数 / 触发次数时用
     * {@link #setSpillStatsListener(SpillStatsListener)}。
     *
     * @see #accountSpilledBytes(long)
     */
    public void setSpillBytesListener(LongConsumer listener) {
        this.spillStatsListener = listener == null ? null : listener::accept;
    }

    /** 设置完整溢写统计转发回调（字节 + 文件数 + 触发次数；{@code null} = 清除）。 */
    public void setSpillStatsListener(SpillStatsListener listener) {
        this.spillStatsListener = listener;
    }

    /**
     * 记账一次<b>本次实际写入溢写文件</b>的字节数 —— 所有写盘点（三槽溢写、按批写入、
     * 归并 compaction 重写）都必须经过这里，口径恒为「本次写入量」。
     *
     * <p>转发回调让包装算子把子算子的溢写量汇总进自己的统计（如
     * {@link SortMergeJoinOperator} 的两侧 {@link JoinSortOperator}）。</p>
     */
    protected final void accountSpilledBytes(long bytes) {
        if (bytes <= 0) return;
        addSpilledBytes(bytes);
        SpillStatsListener l = spillStatsListener;
        if (l != null) l.onSpillBytes(bytes);
    }

    /** 记一个溢写文件（本算子 + 转发给包装算子）。 */
    protected final void noteSpillFile() {
        getStats().recordSpillFile();
        SpillStatsListener l = spillStatsListener;
        if (l != null) l.onSpillFile();
    }

    /** 记一次溢写触发（本算子 + 转发给包装算子）。 */
    protected final void noteSpillTrigger() {
        getStats().recordSpillTrigger();
        SpillStatsListener l = spillStatsListener;
        if (l != null) l.onSpillTrigger();
    }

    /**
     * 记一次<b>归并重写</b>字节（本算子 + 转发给包装算子）。这部分字节同时已计入溢写总量
     * （{@link #accountSpilledBytes(long)}），这里只单独拆出来，供监控区分「首次溢写」与
     * 「重写放大」——两者差了 N 倍时（线上 Join 节点曾 6.4GB 数据写 41GB），用户才知道
     * 该调扇入 / 阈值而不是怀疑计数有误。
     */
    protected final void noteCompactionBytes(long bytes) {
        if (bytes <= 0) return;
        getStats().recordCompactionBytes(bytes);
        SpillStatsListener l = spillStatsListener;
        if (l != null) l.onCompactionBytes(bytes);
    }

    /**
     * 归并（compaction / K 路归并）输出文件写完后记账。
     *
     * <p>归并把多个溢写批重写成 key 连续文件，这同样是真实磁盘写入。此前既不进
     * {@link OperatorStats#getSpilledBytes()} 也不更新 {@link PartitionState#dataFileSize} ⇒
     * 大排序 / 窗口场景下监控「溢写总量」明显偏低（归并往往是 I/O 大头）。</p>
     *
     * <p>★必须在文件关闭后调用（{@code Files.size} 才能拿到完整长度），且只记一次。</p>
     */
    protected void accountCompactionFile(PartitionState<S> pa, Path file) {
        if (pa == null || file == null) return;
        try {
            long bytes = Files.size(file);
            noteSpillFile();
            // 并发归并线程共享该字段：同步累加（与 writeBatchToArrow 同口径）。
            synchronized (pa) { pa.dataFileSize += bytes; }
            accountSpilledBytes(bytes);
            // 单独标记「这笔是归并重写」：监控据此把首次溢写与重写放大分开显示
            noteCompactionBytes(bytes);
        } catch (IOException e) {
            log.warn("统计归并输出文件大小失败: {}", file, e);
        }
    }

    /**
     * 采样本算子溢写目录的<b>实际磁盘占用</b>并更新峰值，返回当前峰值（字节）。
     *
     * <p>为什么不用累计写入量代替：同一份数据在归并里会被重写多轮（线上 Join 节点 6.4GB 数据
     * 累计写 41GB），而旧文件消费 / 归并后即删 —— 用户拿 {@code du} 一对就以为「计数不准」。
     * 这里是真实遍历 {@link #spillDirsUsed} 求和，归并删除旧文件后读数会回落，峰值才反映
     * 「任一时刻最多占了这块盘多少」。</p>
     *
     * <p>由遥测采样线程每拍调用；按 {@link #SPILL_DISK_SAMPLE_INTERVAL_NANOS} 节流，
     * 目录多 / 文件多时也不会成为额外 I/O 负担。</p>
     */
    public long sampleSpillDiskBytes() {
        long now = System.nanoTime();
        long last = lastSpillDiskSampleNanos.get();
        long peak = getStats().getPeakSpillDiskBytes();
        if (last != 0L && now - last < SPILL_DISK_SAMPLE_INTERVAL_NANOS) {
            return peak;
        }
        if (!lastSpillDiskSampleNanos.compareAndSet(last, now)) {
            return peak;   // 另一线程刚采过，沿用最新峰值
        }
        try {
            long bytes = currentSpillDiskBytes();
            getStats().recordPeakSpillDiskBytes(bytes);
        } catch (Throwable t) {
            log.debug("[溢写] {} 目录占用采样失败: {}", getStats().getOperatorId(), t.toString());
        }
        return getStats().getPeakSpillDiskBytes();
    }

    /** 本算子全部溢写目录当前在盘上的字节数（换过盘则求和）。 */
    public long currentSpillDiskBytes() {
        long sum = 0L;
        for (Path dir : spillDirsUsed) {
            sum += SpillDirs.dirSizeBytes(dir);
        }
        return sum;
    }

    /**
     * 无节流地记一次目录占用峰值（Phase 1 收尾 / 关闭前调用：这两个时点是可预见的占用高点）。
     *
     * <p>protected：{@link JoinSortOperator} 覆盖了 {@code doNext()} 自己跑 Phase 1/2
     * （不经基类 {@link #startPhase2()}），需在等待溢写落盘后自行调用一次。</p>
     */
    protected void captureSpillDiskPeak() {
        try {
            getStats().recordPeakSpillDiskBytes(currentSpillDiskBytes());
        } catch (Throwable t) {
            log.debug("[溢写] {} 目录占用峰值采样失败: {}", getStats().getOperatorId(), t.toString());
        }
    }

    protected BatchWrite writeBatchToArrow(PartitionState<S> pa, VectorSchemaRoot root, int pid)
            throws IOException {
        int batchIndex = pa.batchCount.getAndIncrement();
        // 每次写溢写文件前查一次所在盘容量（超上限换盘，全超上限抛 SpillSpaceException）
        Path batchFile = spillDirForWrite().resolve("p" + pid + "_b" + batchIndex + ".arrow");
        pa.batchFiles.add(batchFile);
        if (pa.dataFilePath == null) pa.dataFilePath = batchFile;
        long bytes = writeArrowFileBatched(batchFile, root, spillBatchBytes());
        noteSpillFile();
        // 并发溢写线程共享该字段：原子累加，避免一次写入丢失（Phase 2 的 Spilled 汇总口径）。
        synchronized (pa) { pa.dataFileSize += bytes; }
        return new BatchWrite(batchIndex, bytes);
    }

    /**
     * 单个溢写文件内 <b>record batch 的目标字节数</b>；{@code 0} = 整份数据写成一个 batch（旧行为）。
     *
     * <p><b>为什么需要</b>：归并（compaction）时每个源文件必须整批读进内存（{@code loadRecordBatch}），
     * 一个 35 MB 的槽位写成一个 batch 时，110 MB 预算只够同时开 2–3 个源 ⇒ 扇入 3 ⇒ 73 个文件要
     * 归并 5 轮，<b>每轮重写全量</b>（线上 Join 节点 111 GB 溢写里 ~4/5 是这 5 轮重写）。切成 4 MB
     * 小 batch 后扇入能到 8–10，轮数降到 2–3。</p>
     *
     * <p>只有排序类算子（{@link JoinSortOperator} / {@link WindowSortOperator}）覆写；聚合的
     * 「一组一文件」走 {@code loadBatchFromArrow}（只读首个 block），保持单批不变。</p>
     */
    protected long spillBatchBytes() {
        return 0L;
    }

    /**
     * 写一个单批 Arrow IPC 文件并返回实际字节数。
     *
     * <p>写失败（磁盘满 / 中途异常）时也必须关掉 writer 与文件句柄：
     * 溢写是高频路径，任何一次泄漏的 handle 都会在长时间查询里累积到 fd 上限。</p>
     */
    public static long writeArrowFile(Path file, VectorSchemaRoot root) throws IOException {
        try (FileChannel ch = FileChannel.open(file, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
             ArrowFileWriter w = SpillCompression.writer(root, ch)) {
            w.writeBatch();
        }
        return Files.size(file);
    }

    /**
     * 按 {@code maxBatchBytes} 把一个页切成若干 record batch 写进<b>同一个</b> Arrow IPC 文件。
     *
     * <p>{@code maxBatchBytes <= 0} 或数据本身不超限 → 等价于 {@link #writeArrowFile}（单批）。
     * 切批只影响「一个 batch 多大」，文件语义不变（读侧 {@code getRecordBlocks()} 逐块读）。</p>
     */
    static long writeArrowFileBatched(Path file, VectorSchemaRoot root, long maxBatchBytes)
            throws IOException {
        int rows = root.getRowCount();
        long size = 0L;
        for (FieldVector v : root.getFieldVectors()) size += v.getBufferSize();
        if (maxBatchBytes <= 0L || rows <= 1 || size <= maxBatchBytes) {
            return writeArrowFile(file, root);
        }
        int perBatch = (int) Math.max(1L, maxBatchBytes * (long) rows / Math.max(1L, size));
        if (perBatch >= rows) {
            return writeArrowFile(file, root);
        }
        List<Field> fields = root.getSchema().getFields();
        BufferAllocator alloc = root.getFieldVectors().get(0).getAllocator();
        List<FieldVector> dstVecs = new ArrayList<>(fields.size());
        for (Field f : fields) {
            FieldVector v = f.createVector(alloc);
            v.setInitialCapacity(perBatch);
            v.allocateNew();
            dstVecs.add(v);
        }
        VectorSchemaRoot dst = new VectorSchemaRoot(new ArrayList<>(fields), dstVecs, 0);
        try {
            try (FileChannel ch = FileChannel.open(file, StandardOpenOption.CREATE,
                    StandardOpenOption.WRITE);
                 ArrowFileWriter w = SpillCompression.writer(dst, ch)) {
                for (int from = 0; from < rows; from += perBatch) {
                    int len = Math.min(perBatch, rows - from);
                    for (int c = 0; c < dstVecs.size(); c++) {
                        RowAccumulator.copyColumnBatch(root.getVector(c), dstVecs.get(c), from, 0, len);
                    }
                    dst.setRowCount(len);
                    w.writeBatch();
                }
            }
        } finally {
            dst.close();
        }
        return Files.size(file);
    }

    protected VectorSchemaRoot loadBatchFromArrow(PartitionState<S> pa, int batchIndex, int pid)
            throws IOException {
        Path batchFile = pa.batchFiles.get(batchIndex);
        FileChannel ch = FileChannel.open(batchFile, StandardOpenOption.READ);
        ArrowFileReader reader = null;
        VectorSchemaRoot loaded = null;
        List<FieldVector> copied = new ArrayList<>();
        boolean ok = false;
        try {
            reader = SpillCompression.reader(ch, allocator);
            List<ArrowBlock> blocks = reader.getRecordBlocks();
            if (blocks.isEmpty()) return null;
            reader.loadRecordBatch(blocks.getFirst());
            loaded = reader.getVectorSchemaRoot();
            int rc = loaded.getRowCount();
            for (int col = 0; col < loaded.getFieldVectors().size(); col++) {
                FieldVector src = loaded.getVector(col);
                FieldVector dst = src.getField().createVector(allocator);
                dst.setInitialCapacity(rc);
                dst.allocateNew();
                RowAccumulator.copyColumnBatch(src, dst, 0, 0, rc);
                dst.setValueCount(rc);
                copied.add(dst);
            }
            Schema schema = loaded.getSchema();
            reader.close();
            reader = null;
            loaded.close();
            loaded = null;
            ok = true;
            return new VectorSchemaRoot(schema.getFields(), copied, rc);
        } finally {
            // 异常路径：已分配到查询分配器上的列 + reader/源批 + 文件句柄全部归还，
            // 否则一次读盘失败就会把整批 buffer 永久挂在查询 allocator 上直到查询结束。
            if (!ok) {
                for (FieldVector v : copied) {
                    try { v.close(); } catch (Throwable ignored) { }
                }
            }
            if (reader != null) { try { reader.close(); } catch (Throwable ignored) { } }
            if (loaded != null) { try { loaded.close(); } catch (Throwable ignored) { } }
            try { ch.close(); } catch (Throwable ignored) { }
        }
    }

    // ==================== 索引 ====================

    protected void addToIndex(PartitionState<S> pa, VectorSchemaRoot sorted, int batchIndex) {
        int rc = sorted.getRowCount();
        if (rc == 0) return;
        int segStart = 0;
        Object segKey = buildKeyFromSpill(sorted, 0);
        for (int r = 1; r < rc; r++) {
            Object cur = buildKeyFromSpill(sorted, r);
            if (!keysEqual(segKey, cur)) {
                addSegment(pa, segKey, new Segment(batchIndex, segStart, r));
                segStart = r;
                segKey = cur;
            }
        }
        addSegment(pa, segKey, new Segment(batchIndex, segStart, rc));
    }

    /**
     * 追加一个 key 的段索引 —— <b>可能被两个并发的溢写线程同时调用</b>（同一个 key 出现在两个槽位）。
     *
     * <p>用 {@link SegmentList}（整型平行数组 + {@code synchronized} 追加）而非每 key 一个
     * {@code CopyOnWriteArrayList}：后者在高基数分组下会退化出与行数同阶的容器/段对象，索引内存
     * 反超数据本身（详见 {@link SegmentList} 类注释）。{@code computeIfAbsent} 对同一 key 原子，
     * 只会存一个实例。</p>
     */
    private static void addSegment(PartitionState<?> pa, Object key, Segment seg) {
        List<Segment> list = pa.index.computeIfAbsent(key, k -> new SegmentList());
        ((SegmentList) list).addSegment(seg.batchIndex(), seg.startRow(), seg.endRow());
    }

    protected Object buildKeyFromSpill(VectorSchemaRoot sorted, int row) {
        List<String> keyCols = groupKeyColumns;
        if (keyCols.size() == 1) {
            FieldVector vec = sorted.getVector(0);
            if (vec.isNull(row)) return null;
            return toKeyValue(vec.getObject(row));
        }
        Object[] vals = new Object[keyCols.size()];
        for (int i = 0; i < keyCols.size(); i++) {
            FieldVector vec = sorted.getVector(i);
            vals[i] = vec.isNull(row) ? null : toKeyValue(vec.getObject(row));
        }
        return Arrays.asList(vals);
    }

    protected boolean keysEqual(Object a, Object b) {
        if (a == null && b == null) return true;
        if (a == null || b == null) return false;
        if (a instanceof List<?> la && b instanceof List<?> lb) {
            if (la.size() != lb.size()) return false;
            for (int i = 0; i < la.size(); i++) {
                Object va = la.get(i), vb = lb.get(i);
                if (va == null && vb == null) continue;
                if (va == null || vb == null) return false;
                if (!va.equals(vb)) return false;
            }
            return true;
        }
        return a.equals(b);
    }

    protected void flushRemainingSlots(PartitionState<S> pa, int pid) {
        for (int s = 0; s < pa.slots.size(); s++) {
            S slot = pa.slots.get(s);
            if (slot != null && !slot.isEmpty()) {
                spillSlotSync(pa, s, slot, pid);
            }
        }
    }

    // ==================== 工具方法 ====================

    protected static Object toKeyValue(Object raw) {
        if (raw == null) return null;
        if (raw instanceof byte[] b) return new String(b, StandardCharsets.UTF_8);
        return raw;
    }

    @SuppressWarnings({"rawtypes", "unchecked"})
    protected void sortKeys(List<Object> keys) {
        keys.sort((a, b) -> {
            if (a == null && b == null) return 0;
            if (a == null) return -1;
            if (b == null) return 1;
            if (a instanceof List<?> la && b instanceof List<?> lb) return ArrowComparators.compareLists(la, lb);
            if (a instanceof Comparable ca && b instanceof Comparable cb) return ca.compareTo(cb);
            return a.toString().compareTo(b.toString());
        });
    }

    /**
     * 把一个 Java 值写入任意 Arrow 向量（写不进去就置 NULL 兜底）。
     *
     * <p>★MIN/MAX 的状态值现在与输入列同型（时间戳 / 日期 / 时间 / 字符串 / 布尔 / Decimal /
     * 二进制 / Duration），溢写与结果输出都要能写回对应向量。日期时间在 Arrow 里以 epoch 为单位
     * 存储（{@code getObject} 用 UTC 还原成 {@code LocalDateTime}），这里按 UTC 反向换算。</p>
     */
    protected static void setVectorValue(FieldVector vec, int row, Object val) {
        if (val == null) { vec.setNull(row); return; }
        switch (vec) {
            // ★数值列除 Number 外也接受数字字符串：窗口函数三参默认值写 '0' / '-1' 时
            //   规划层按字面量保留成 String，强转会 ClassCastException ⇒ 被调用方兜成 NULL。
            case BigIntVector v -> v.setSafe(row, toLongValue(val));
            case IntVector v -> v.setSafe(row, (int) toLongValue(val));
            case SmallIntVector v -> v.setSafe(row, (int) toLongValue(val));
            case TinyIntVector v -> v.setSafe(row, (int) toLongValue(val));
            case Float8Vector v -> v.setSafe(row, toDoubleValue(val, v));
            case Float4Vector v -> v.setSafe(row, (float) toDoubleValue(val, v));
            case BitVector v -> v.setSafe(row, toBit(val));
            // ★ Arrow 15 的 DecimalVector.setSafe 要求 BigDecimal 的 scale 与向量声明严格相等
            //   （否则抛 UnsupportedOperationException）⇒ 写入前按向量 scale 归一。
            case DecimalVector v -> v.setSafe(row, toBigDecimal(val, v.getScale()));
            case VarCharVector v -> v.setSafe(row, toBytes(val));
            case VarBinaryVector v -> v.setSafe(row, toBytes(val));
            case DateDayVector v -> v.setSafe(row, toEpochDay(val, v));
            case DateMilliVector v -> v.setSafe(row, toEpochMilli(val));
            case TimeSecVector v -> v.setSafe(row, toSecondOfDay(val));
            case TimeMilliVector v -> v.setSafe(row, toMillisOfDay(val));
            case TimeMicroVector v -> v.setSafe(row, toMicrosOfDay(val));
            case TimeNanoVector v -> v.setSafe(row, toNanosOfDay(val));
            case TimeStampSecVector v -> v.setSafe(row, toEpochSecond(val));
            case TimeStampMilliVector v -> v.setSafe(row, toEpochMilli(val));
            case TimeStampMicroVector v -> v.setSafe(row, toEpochMicro(val));
            case TimeStampNanoVector v -> v.setSafe(row, toEpochNano(val));
            case TimeStampSecTZVector v -> {
                NullableTimeStampSecTZHolder h = new NullableTimeStampSecTZHolder();
                h.isSet = 1; h.value = toEpochSecond(val); h.timezone = timestampZone(vec);
                v.setSafe(row, h);
            }
            case TimeStampMilliTZVector v -> {
                NullableTimeStampMilliTZHolder h = new NullableTimeStampMilliTZHolder();
                h.isSet = 1; h.value = toEpochMilli(val); h.timezone = timestampZone(vec);
                v.setSafe(row, h);
            }
            case TimeStampMicroTZVector v -> {
                NullableTimeStampMicroTZHolder h = new NullableTimeStampMicroTZHolder();
                h.isSet = 1; h.value = toEpochMicro(val); h.timezone = timestampZone(vec);
                v.setSafe(row, h);
            }
            case TimeStampNanoTZVector v -> {
                NullableTimeStampNanoTZHolder h = new NullableTimeStampNanoTZHolder();
                h.isSet = 1; h.value = toEpochNano(val); h.timezone = timestampZone(vec);
                v.setSafe(row, h);
            }
            case DurationVector v -> v.setSafe(row, durationUnits(v, val));
            // ★COLLECT_MAP 结果：一格 = 一张 map。MapVector 是 ListVector 的子类，必须先判。
            //   entries 是非空 struct —— 只写 offset 不置位的话，引擎拷贝 / 溢写后整张 map
            //   会退化成 {null:null}，故逐条 setIndexDefined。
            case org.apache.arrow.vector.complex.MapVector v -> {
                int start = v.startNewValue(row);
                org.apache.arrow.vector.complex.StructVector entries =
                        (org.apache.arrow.vector.complex.StructVector) v.getDataVector();
                List<FieldVector> kv = entries.getChildrenFromFields();
                FieldVector keyVec = kv.get(0);
                FieldVector valVec = kv.get(1);
                int n = 0;
                if (val instanceof java.util.Map<?, ?> m) {
                    for (java.util.Map.Entry<?, ?> e : m.entrySet()) {
                        setVectorValue(keyVec, start + n, e.getKey());
                        setVectorValue(valVec, start + n, e.getValue());
                        entries.setIndexDefined(start + n);
                        n++;
                    }
                }
                v.endValue(row, n);
            }
            // ★COLLECT_LIST / COLLECT_SET 结果：一格 = 一组值。容器按需展开
            //   （startNewValue/endValue），元素递归写回子向量（byte[]/Text/数值等）。
            case org.apache.arrow.vector.complex.ListVector v -> {
                int start = v.startNewValue(row);
                FieldVector child = v.getDataVector();
                int n = 0;
                if (val instanceof Collection<?> c) {
                    for (Object e : c) {
                        setVectorValue(child, start + n, e);
                        n++;
                    }
                } else if (val instanceof Object[] arr) {
                    for (Object e : arr) {
                        setVectorValue(child, start + n, e);
                        n++;
                    }
                }
                v.endValue(row, n);
            }
            default -> vec.setNull(row);
        }
    }

    private static long toLongValue(Object val) {
        if (val instanceof Number n) return n.longValue();
        return Long.parseLong(val.toString().trim());
    }

    /**
     * 非数值写入 DOUBLE 向量必须带列名响亮失败 —— 典型事故是同一聚合输入列在不同页/溢写文件间
     * 类型漂移（全 NULL 页猜测 Float8、后续页实为字符串 "en"），旧实现裸 {@code Double.parseDouble}
     * 抛出无上下文的 NumberFormatException，难以定位到列。
     */
    private static double toDoubleValue(Object val, FieldVector vec) {
        if (val instanceof Number n) return n.doubleValue();
        String s = val.toString().trim();
        try {
            return Double.parseDouble(s);
        } catch (NumberFormatException e) {
            throw new IllegalStateException("向 DOUBLE 向量 [" + vec.getName() + "] 写入非数值 \""
                    + s + "\"：该列在不同输入页/溢写文件间类型不一致（字符串被按数值解析）。"
                    + "请显式 CAST 该列统一类型后重试。", e);
        }
    }

    /**
     * 日期天数写入 DATE 向量：只接受 epoch 天数（Number / LocalDate / 天数字符串）。
     * 超出 {@link InputTypeCanonicalizer#MAX_DATE_DAYS} 量级的值（毫秒/微秒时间戳被混入日期列）
     * 必须响亮失败 —— 旧实现直接 {@code intValue()} 截断，输出 +2491436 这类非法年份且完全静默。
     */
    private static int toEpochDay(Object val, FieldVector vec) {
        long days;
        if (val instanceof java.time.LocalDate d) {
            days = d.toEpochDay();
        } else if (val instanceof LocalDateTime dt) {
            days = dt.toLocalDate().toEpochDay();
        } else if (val instanceof java.sql.Date d) {
            days = d.toLocalDate().toEpochDay();
        } else if (val instanceof Number n) {
            days = n.longValue();
        } else {
            try {
                days = Long.parseLong(val.toString().trim());
            } catch (NumberFormatException e) {
                throw new IllegalStateException("向 DATE 向量 [" + vec.getName() + "] 写入非日期值 \""
                        + val + "\"：请显式 CAST 该列统一类型后重试。", e);
            }
        }
        if (days > InputTypeCanonicalizer.MAX_DATE_DAYS || days < -InputTypeCanonicalizer.MAX_DATE_DAYS) {
            throw new IllegalStateException("向 DATE 向量 [" + vec.getName() + "] 写入值 " + days
                    + " 超出 DATE 天数合法范围（±" + InputTypeCanonicalizer.MAX_DATE_DAYS + " 天）："
                    + "疑似毫秒/微秒时间值被混入日期列。请显式 CAST 该列统一类型后重试。");
        }
        return (int) days;
    }

    private static byte[] toBytes(Object val) {
        if (val instanceof byte[] b) return b;
        return val.toString().getBytes(StandardCharsets.UTF_8);
    }

    private static int toBit(Object val) {
        if (val instanceof Boolean b) return b ? 1 : 0;
        if (val instanceof Number n) return n.longValue() != 0 ? 1 : 0;
        return Boolean.parseBoolean(val.toString()) ? 1 : 0;
    }

    private static BigDecimal toBigDecimal(Object val, int scale) {
        BigDecimal b = (val instanceof BigDecimal v) ? v : new BigDecimal(val.toString());
        return b.scale() == scale ? b : b.setScale(scale, java.math.RoundingMode.HALF_UP);
    }

    private static String timestampZone(FieldVector vec) {
        return vec.getField().getType() instanceof ArrowType.Timestamp ts ? ts.getTimezone() : null;
    }

    private static long toEpochSecond(Object val) {
        if (val instanceof LocalDateTime dt) return dt.toEpochSecond(ZoneOffset.UTC);
        return ((Number) val).longValue();
    }

    private static long toEpochMilli(Object val) {
        if (val instanceof LocalDateTime dt) return dt.toInstant(ZoneOffset.UTC).toEpochMilli();
        return ((Number) val).longValue();
    }

    private static long toEpochMicro(Object val) {
        if (val instanceof LocalDateTime dt) {
            return Math.addExact(Math.multiplyExact(dt.toEpochSecond(ZoneOffset.UTC), 1_000_000L),
                    dt.getNano() / 1_000);
        }
        return ((Number) val).longValue();
    }

    private static long toEpochNano(Object val) {
        if (val instanceof LocalDateTime dt) {
            return Math.addExact(Math.multiplyExact(dt.toEpochSecond(ZoneOffset.UTC), 1_000_000_000L),
                    dt.getNano());
        }
        return ((Number) val).longValue();
    }

    private static int toSecondOfDay(Object val) {
        if (val instanceof LocalDateTime dt) return dt.toLocalTime().toSecondOfDay();
        return ((Number) val).intValue();
    }

    private static int toMillisOfDay(Object val) {
        if (val instanceof LocalDateTime dt) {
            LocalTime t = dt.toLocalTime();
            return t.toSecondOfDay() * 1000 + t.getNano() / 1_000_000;
        }
        return ((Number) val).intValue();
    }

    private static long toMicrosOfDay(Object val) {
        if (val instanceof LocalDateTime dt) {
            LocalTime t = dt.toLocalTime();
            return t.toSecondOfDay() * 1_000_000L + t.getNano() / 1_000;
        }
        return ((Number) val).longValue();
    }

    private static long toNanosOfDay(Object val) {
        if (val instanceof LocalDateTime dt) {
            LocalTime t = dt.toLocalTime();
            return t.toSecondOfDay() * 1_000_000_000L + t.getNano();
        }
        return ((Number) val).longValue();
    }

    private static long durationUnits(DurationVector vec, Object val) {
        if (!(val instanceof Duration d)) return ((Number) val).longValue();
        return switch (((ArrowType.Duration) vec.getField().getType()).getUnit()) {
            case SECOND -> d.getSeconds();
            case MILLISECOND -> d.toMillis();
            case MICROSECOND -> d.toNanos() / 1_000;
            case NANOSECOND -> d.toNanos();
            default -> d.toMillis();
        };
    }

    protected static String formatBytes(long bytes) {
        return com.dojao.common.memory.SizeFormat.bytes(bytes);
    }

    // ==================== OperatorMemoryHandle ====================
    // 基类提供默认实现，子类可覆盖

    @Override public long getSpilledBytes() { return getStats().getSpilledBytes(); }
    @Override public long getMemoryBudget() { return memoryLimit; }
    @Override public void setMemoryBudget(long b) {}
    @Override public SpillResult spill(long t) { return SpillResult.noOp(); }
    @Override public boolean isSpilling() { return false; }

    /**
     * 有序输出门：按活跃分区升序串行「吐页」。分区 j 等前驱 j-1 的 {@link #endTurn} 后才开始吐页；
     * 每个任务在 finally 里（无论成功 / 失败 / 取消）都放行后继，保证不会因某个分区异常而卡死。
     */
    private static final class EmitGate {

        /** 每个活跃分区一把「已吐完」闸；任务 j 完成时 countDown，解锁 j+1。 */
        private final CountDownLatch[] turns;
        private final Map<Integer, Integer> indexByPid;

        EmitGate(int[] activePids) {
            int n = activePids.length;
            this.turns = new CountDownLatch[n];
            this.indexByPid = new HashMap<>(n * 2);
            for (int i = 0; i < n; i++) {
                turns[i] = new CountDownLatch(1);
                indexByPid.put(activePids[i], i);
            }
        }

        /** 等待前一个活跃分区吐完（首个活跃分区直接通过；未登记的 pid 直接通过）。 */
        void awaitTurn(int pid) {
            Integer idx = indexByPid.get(pid);
            if (idx == null || idx == 0) return;
            while (true) {
                try {
                    turns[idx - 1].await();
                    return;
                } catch (InterruptedException ie) {
                    // 被取消：补回标记后立即返回，由后续 emitPage 的 closed 检查收手；后继由 endTurn 放行
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }

        /** 本分区吐页结束：放行下一个活跃分区。 */
        void endTurn(int pid) {
            Integer idx = indexByPid.get(pid);
            if (idx != null) turns[idx].countDown();
        }
    }
}
