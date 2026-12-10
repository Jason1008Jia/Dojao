package com.dojao.common.memory;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * <b>节点（进程）级共享内存分配器 + 背压闸门 + 不可溢写预约计数器 + 按类别统计</b> —— 把「每个算子 /
 * 连接器 / 传输各自拿一个整机级分配器」收敛成「全进程共享一个根，各方挂子分配器」，并在内存吃紧时对
 * <b>读取端</b>施加有界背压、对<b>不可溢写的大块内存</b>（HashJoin 构建表）施加节点级准入。
 *
 * <p><b>为什么在 {@code dojao-common}</b>：连接器是<b>插件</b>，只依赖 {@code dojao-spi} → {@code dojao-common}，
 * 不能反向依赖 {@code dojao-core}；传输 / 网关在 {@code dojao-server}。要让「算子 + 连接器 + 传输」
 * 共用同一本堆外账，共享根必须放在依赖图的最低公共分母 {@code dojao-common} 上。</p>
 *
 * <p><b>要解决什么</b>：改造前每处各自 {@code new RootAllocator(Long.MAX_VALUE)}（无上限）或
 * {@code new RootAllocator(整机堆外)}，N 个并发消费方 × 各自以为能吃整机 ⇒ 越过 JVM
 * {@code -XX:MaxDirectMemorySize} ⇒ 轻则 Arrow OOM，重则内核 OOM-killer 杀进程（<b>日志无 Java 异常</b>，
 * 表现为「一跑开窗/聚合 worker 就莫名挂了」）。</p>
 *
 * <h3>三层保护</h3>
 * <ol>
 *   <li><b>硬上限（兜底）</b>：所有消费方共享 {@link #root}，其上限 = 本节点堆外总量
 *       <b>扣除传输层预留</b>（见 {@link #PROP_DIRECT_BYTES}）。
 *       任何消费方都只是它的<b>子分配器</b>，总量一旦逼近上限即抛 Arrow OOM ⇒ <b>该 query 失败，
 *       节点存活</b>，绝不会拖垮整机；传输层另有额度，不会被 Arrow 挤到 JVM 级 direct OOM。</li>
 *   <li><b>软背压（治本）</b>：{@link #throttle()} 在读取端检查<b>堆外用量水位</b>：越过高水位就短暂等待，
 *       回落到低水位或超时再放行 —— 读取变慢 ⇒ 溢写追上来 ⇒ 内存回落，把「内存不够」变成
 *       「读得慢一点」而不是「OOM 挂掉」。</li>
 *   <li><b>不可溢写预约计数器（2026-12-02，显式协调）</b>：HashJoin 的构建表一旦建起来就<b>无法缩小</b>，
 *       它按构建预算向本类 {@link #reserveNonSpillable(String, long)} 预约节点额度：余量不足时
 *       <b>有界等待</b>（等别的构建表释放 / 查询结束，默认 1 分钟），超时才响亮失败 —— 而不是
 *       「每个构建表都合规、合计时谁最后申请谁倒霉」地撞到共享根最后 1KB 抛 Arrow OOM。
 *       预约上限 = 共享根预算 × {@link #PROP_RESERVE_RATIO}，余量留给可溢写算子 / 交换缓冲。</li>
 * </ol>
 *
 * <p><b>为什么 throttle 用「用量」而不是「预留」做背压信号</b>：用量是<b>真实占用</b>，溢写/释放会实时把它降下来，
 * 故等待一定能被解除；若改用「预留额度」，消费者持有预留、生产者排队等待 ⇒ 跨查询循环等待死锁。
 * 这里 throttle <b>只按用量</b>、<b>只施加有界等待</b>。预约计数器则是另一回事：它等待的是
 * <b>别的不可溢写预留被归还</b>（构建表关闭 / 查询结束），同样有界（超时失败而不是永久阻塞），
 * 从根上避免死锁。</p>
 *
 * <p><b>预算 / 水位从系统属性读</b>（{@code dojao.node.direct.bytes} 等）：本类不 import {@code dojao-core}，
 * 由 {@code ResourceConfig} 在类初始化时把派生值回填成系统属性（见 {@code ResourceConfig} 静态块）。
 * 连接器 / 传输在 {@code ResourceConfig} 之后才创建，时序安全。</p>
 *
 * <p><b>按类别统计</b>：{@link #newChildAllocator(String, long)} 的子分配器按 {@code category} 归组，
 * {@link #snapshot()} 给出每个类别的「当前用量 / 峰值 / 上限」，供监控 UI 细看。已 close 的子分配器
 * 靠 {@code root.getChildAllocators()} 的存活集合定期剪除（不依赖 close 钩子，天然无泄漏）。</p>
 *
 * @author jiaxin
 * @version 1.1
 * @date 2026/10/7
 */
public final class NodeMemory {

    private static final Logger log = LoggerFactory.getLogger(NodeMemory.class);

    /**
     * 节点 <b>Arrow 共享根预算</b>（字节）系统属性；由 {@code ResourceConfig} 发布，缺省 2g。
     *
     * <p>注意：这是「JVM 直接内存 − 传输层预留」后的额度，<b>小于</b> {@code -XX:MaxDirectMemorySize}。
     * 差额留给不经 Arrow 记账的 Netty/gRPC/Flight 缓冲，保证传输层始终有额度可用（否则 Flight 线程会抛
     * JVM 级 direct OOM 打断结果链路，而不是让该 query 抛可捕获的 Arrow OOM）。</p>
     */
    public static final String PROP_DIRECT_BYTES = "dojao.node.direct.bytes";
    /** 背压高水位系统属性（(0,1]），缺省 0.85。 */
    public static final String PROP_HIGH_WATERMARK = "dojao.memory.highWatermark";
    /** 背压低水位系统属性（(0,1)），缺省 0.75。 */
    public static final String PROP_LOW_WATERMARK = "dojao.memory.lowWatermark";
    /** 单次背压最长等待毫秒系统属性，缺省 1000。 */
    public static final String PROP_THROTTLE_MAX_MS = "dojao.memory.throttleMaxMs";
    /**
     * 不可溢写预约上限占共享根预算的比例系统属性（(0,1]），缺省 0.8。
     *
     * <p>余下的 (1 − ratio) 不参与不可溢写预约，留给可溢写算子（溢写前后的在制缓冲）、交换 / 传输
     * 与瞬时翻倍峰值 —— 否则「构建表全部合规地把根预约满」时，任何可溢写算子的瞬时分配都会 OOM。</p>
     */
    public static final String PROP_RESERVE_RATIO = "dojao.memory.reserveRatio";
    /**
     * 预约获得 / 片段准入的最长等待毫秒系统属性，缺省 60000（1 分钟）。
     *
     * <p>两处共用：① {@link #reserveNonSpillable(String, long)} 等别的构建表归还额度；
     * ② {@link #admissionGate()} 等节点堆外用量从高水位回落到低水位。等待有界是刻意的 ——
     * 永久等待会形成「下游等预约、上游等下游消费」的跨片段环；超时后预约路径<b>响亮失败</b>
     * （抛 {@link ReservationTimeoutException}），准入路径放行（回到无闸行为，由共享根硬上限兜底）。</p>
     */
    public static final String PROP_WAIT_MAX_MS = "dojao.memory.waitMaxMs";

    private static final long DEFAULT_BUDGET_BYTES = 2L * 1024 * 1024 * 1024;
    private static final double DEFAULT_HIGH_WATERMARK = 0.85;
    private static final double DEFAULT_LOW_WATERMARK = 0.75;
    private static final long DEFAULT_THROTTLE_MAX_MS = 1000L;
    private static final double DEFAULT_RESERVE_RATIO = 0.8;
    private static final long DEFAULT_WAIT_MAX_MS = 60_000L;

    private static final long SAMPLE_INTERVAL_MS = 1000L;

    /** Arrow 子分配器名字的自增序号（保证兄弟分配器名唯一）。 */
    private static final java.util.concurrent.atomic.AtomicLong ARROW_NAME_SEQ =
            new java.util.concurrent.atomic.AtomicLong();

    private static volatile NodeMemory instance;

    /** 进程级共享根分配器（上限 = 本节点堆外总量 − 传输层预留）。所有消费方的分配器都是它的子。 */
    private final RootAllocator root;
    private final long directBudget;
    private final double highWatermark;
    private final double lowWatermark;
    private final long throttleMaxMs;
    /** 不可溢写预约上限（= directBudget × reserveRatio）与单次最长等待。 */
    private final long reserveBudget;
    private final double reserveRatio;
    private final long waitMaxMs;
    /** 当前已授予的不可溢写预约合计（受 {@link #reservationLock} 保护）。 */
    private long reservedBytes;
    private final Object reservationLock = new Object();

    /** 按类别归组（category → 该类别下全部子分配器 + 峰值）。 */
    private final Map<String, CategoryStat> categories = new ConcurrentHashMap<>();

    private NodeMemory() {
        this.directBudget = readLongProperty(PROP_DIRECT_BYTES, DEFAULT_BUDGET_BYTES, 1L);
        this.root = new RootAllocator(directBudget);
        this.highWatermark = readDoubleProperty(PROP_HIGH_WATERMARK, DEFAULT_HIGH_WATERMARK);
        this.lowWatermark = readDoubleProperty(PROP_LOW_WATERMARK, DEFAULT_LOW_WATERMARK);
        this.throttleMaxMs = readLongProperty(PROP_THROTTLE_MAX_MS, DEFAULT_THROTTLE_MAX_MS, 0L);
        this.reserveRatio = readDoubleProperty(PROP_RESERVE_RATIO, DEFAULT_RESERVE_RATIO);
        this.reserveBudget = Math.max(1L, (long) (directBudget * reserveRatio));
        this.waitMaxMs = readLongProperty(PROP_WAIT_MAX_MS, DEFAULT_WAIT_MAX_MS, 0L);
        log.info("[内存] 节点共享分配器：堆外上限 {}，背压水位 高={} 低={}，单次最长等待 {}ms；"
                        + "不可溢写预约上限 {}（比例 {}，等待上限 {}ms）",
                formatBytes(directBudget), highWatermark, lowWatermark, throttleMaxMs,
                formatBytes(reserveBudget), reserveRatio, waitMaxMs);
        startSampler();
    }

    /** 进程级单例（惰性初始化）。 */
    public static NodeMemory shared() {
        NodeMemory local = instance;
        if (local == null) {
            synchronized (NodeMemory.class) {
                local = instance;
                if (local == null) {
                    local = new NodeMemory();
                    instance = local;
                }
            }
        }
        return local;
    }

    /** 重置单例（<b>仅供离线探针</b>在进程内重建不同配置的场景使用，生产勿调）。 */
    public static synchronized void resetForTest() {
        instance = null;
    }

    /**
     * 建一个消费方子分配器（有独立上限、可单独 close），内存账挂在<b>共享根</b>上 —— 全进程堆外用量受
     * {@link #directBudget} 硬约束。{@code childLimit} 会被封顶到节点堆外总量（子不能大于父）。
     *
     * @param category  统计类别（如 {@code op/hashjoin}、{@code connector/mysql}、{@code exchange/shuffle}）
     * @param childLimit 子分配器上限（字节）；{@code <= 0} = 用节点堆外总量
     */
    public BufferAllocator newChildAllocator(String category, long childLimit) {
        long limit = childLimit > 0 ? Math.min(childLimit, directBudget) : directBudget;
        // Arrow 兄弟分配器名须唯一（同名会被 Arrow 拒绝）—— 统计类别是稳定的，Arrow 名字按序自增，
        // 于是「多实例同类别」既能聚合统计，又不会撞名。
        BufferAllocator child = root.newChildAllocator(category + "#" + ARROW_NAME_SEQ.incrementAndGet(), 0, limit);
        CategoryStat stat = categories.computeIfAbsent(category, k -> new CategoryStat());
        stat.children.add(child);
        if (limit > stat.limitBytes) {
            stat.limitBytes = limit;
        }
        return child;
    }

    /** 算子子分配器便捷入口：类别自动归入 {@code op/<name>}。 */
    public BufferAllocator newOperatorAllocator(String name, long childLimit) {
        return newChildAllocator("op/" + name, childLimit);
    }

    /** 当前全进程堆外真实占用（字节）。 */
    public long allocatedBytes() {
        return root.getAllocatedMemory();
    }

    /** 本节点堆外上限（字节）。 */
    public long budgetBytes() {
        return directBudget;
    }

    /** 堆外用量占比（0~1）。 */
    public double directUsageRatio() {
        return directBudget <= 0 ? 0.0 : (double) root.getAllocatedMemory() / directBudget;
    }

    /** 不可溢写预约上限（字节）= 共享根预算 × {@link #PROP_RESERVE_RATIO}。 */
    public long reservationBudgetBytes() {
        return reserveBudget;
    }

    /** 当前已授予的不可溢写预约合计（字节）。 */
    public long reservedBytes() {
        synchronized (reservationLock) {
            return reservedBytes;
        }
    }

    /**
     * 不可溢写内存预约 —— <b>大块、不可让渡</b>的内存（HashJoin 构建表）在分配前先向节点预约计数器申请额度。
     *
     * <p>语义：</p>
     * <ul>
     *   <li>已预约合计 + 本次请求 ≤ 预约上限 → 立即授予（零等待）；</li>
     *   <li>否则<b>有界等待</b>（{@link #PROP_WAIT_MAX_MS}，默认 60s），等其它算子 close 归还预约
     *       （构建表释放 / 查询结束）；被中断则抛 {@link InterruptedException}（取消路径）；</li>
     *   <li>超时 → 抛 {@link ReservationTimeoutException}（<b>响亮失败</b>）：该查询失败、节点存活，
     *       而不是勉强分配、在共享根最后 1KB 处抛 Arrow OOM（谁最后申请谁倒霉）；</li>
     *   <li>请求量本身超过预约上限（配置异常）→ 立即抛 {@link ReservationTimeoutException}，
     *       等待不可能成功，文案点名应检查的配置键。</li>
     * </ul>
     *
     * <p>归还：{@link Reservation#close()}（幂等）。务必用 try/finally 或算子的 close 路径归还 ——
     * 泄漏的预约会长期占用节点额度，后续 join 将排队直至超时。</p>
     *
     * @param owner 预约方标识（诊断用，如 {@code HashJoin(...)}）
     * @param bytes 请求字节数；{@code <= 0} 视为无操作预约
     */
    public Reservation reserveNonSpillable(String owner, long bytes) throws InterruptedException {
        String who = owner == null || owner.isBlank() ? "unnamed" : owner;
        long requested = Math.max(0L, bytes);
        if (requested > reserveBudget) {
            throw new ReservationTimeoutException(String.format(
                    "不可溢写内存预约即失败：%s 请求 %s，超过预约上限本身 %s"
                            + "（共享根预算 %s × query.memory.reserveRatio=%s）。"
                            + "请调大 query.memory.reserveRatio（或 Worker 内存），"
                            + "或让该 join 改走可溢写算法（query.join.algorithm=sort_merge）",
                    who, formatBytes(requested), formatBytes(reserveBudget),
                    formatBytes(directBudget), reserveRatio));
        }
        long deadline = System.nanoTime() + waitMaxMs * 1_000_000L;
        boolean waited = false;
        synchronized (reservationLock) {
            while (reservedBytes + requested > reserveBudget) {
                long remainMs = (deadline - System.nanoTime()) / 1_000_000L;
                if (remainMs <= 0) {
                    throw new ReservationTimeoutException(String.format(
                            "不可溢写内存预约超时：%s 请求 %s，已预约 %s / 上限 %s"
                                    + "（共享根预算 %s × query.memory.reserveRatio=%s），"
                                    + "当前堆外实际占用 %s，等待 %dms 仍无额度。"
                                    + "该查询已失败以避免共享根被吃满触发 Arrow OOM —— "
                                    + "可调大 query.memory.waitMaxMs / query.memory.reserveRatio / Worker 内存，"
                                    + "或让该 join 改走可溢写算法（query.join.algorithm=sort_merge）",
                            who, formatBytes(requested), formatBytes(reservedBytes),
                            formatBytes(reserveBudget), formatBytes(directBudget), reserveRatio,
                            formatBytes(allocatedBytes()), waitMaxMs));
                }
                if (!waited) {
                    waited = true;
                    log.warn("[内存] 不可溢写预约不足：{} 请求 {}，已预约 {}/{}，开始等待（最长 {}ms）",
                            who, formatBytes(requested), formatBytes(reservedBytes),
                            formatBytes(reserveBudget), waitMaxMs);
                }
                // 有界轮询（release 会 notifyAll 提前唤醒；50ms 上限兜住丢失唤醒的边角）
                reservationLock.wait(Math.min(50L, Math.max(1L, remainMs)));
            }
            reservedBytes += requested;
        }
        if (waited) {
            log.info("[内存] 不可溢写预约获得：{} 请求 {}（等待后获批，已预约 {}/{}）",
                    who, formatBytes(requested), formatBytes(reservedBytes), formatBytes(reserveBudget));
        }
        return new Reservation(who, requested);
    }

    /** 归还预约额度（由 {@link Reservation#close()} 调用；重复归零保护）。 */
    private void releaseReservation(long bytes) {
        if (bytes <= 0) {
            return;
        }
        synchronized (reservationLock) {
            reservedBytes = Math.max(0L, reservedBytes - bytes);
            reservationLock.notifyAll();
        }
    }

    /** 不可溢写内存预约句柄；{@link #close()} 归还额度（幂等，重复 close 无副作用）。 */
    public final class Reservation implements AutoCloseable {
        private final String owner;
        private final long bytes;
        private final AtomicBoolean closed = new AtomicBoolean();

        private Reservation(String owner, long bytes) {
            this.owner = owner;
            this.bytes = bytes;
        }

        public String owner() {
            return owner;
        }

        public long bytes() {
            return bytes;
        }

        @Override
        public void close() {
            if (closed.compareAndSet(false, true)) {
                releaseReservation(bytes);
            }
        }
    }

    /** 预约超时 / 请求量本身超上限 —— 该查询失败，节点存活（文案含可调配置键）。 */
    public static final class ReservationTimeoutException extends RuntimeException {
        public ReservationTimeoutException(String message) {
            super(message);
        }
    }

    /**
     * 背压闸门 —— <b>只在「即将读取/累积更多数据」的地方调用</b>（扫描读页、溢写算子累积页），
     * 绝不放在溢写 / 释放 / 归并路径上（那些是「把内存还回来」的动作，卡住它们会永久无法解除背压）。
     *
     * <p>语义：堆外用量低于高水位 → 立即返回（零开销）；否则短暂等待，回落到低水位或超过
     * {@link #throttleMaxMs} 即放行。有界等待意味着即便出现跨查询循环等待也不会永久卡死
     * （超时放行后由共享根的硬上限兜底）。</p>
     */
    public void throttle() {
        if (directUsageRatio() < highWatermark) {
            return;
        }
        long deadline = System.nanoTime() + throttleMaxMs * 1_000_000L;
        while (directUsageRatio() >= lowWatermark && System.nanoTime() < deadline) {
            try {
                Thread.sleep(20);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    /**
     * <b>片段准入水位闸</b> —— 新片段启动前调用（Worker {@code submitFragmentTask}）：节点堆外用量
     * 吃紧时先不启动，等回落到低水位再放行，避免「上一个查询的构建表还没释放，新片段又带着预算
     * 进来」把共享根顶到 OOM。
     *
     * <p>与 {@link #throttle()} 同为<b>有界等待</b>（{@link #PROP_WAIT_MAX_MS}，默认 60s）：片段是整段
     * 占用线程、阻塞等上下游的执行单位，无限等待可能形成跨片段等待环。等待超时后<b>放行</b> ——
     * 回到无闸行为，由共享根硬上限与 {@link #reserveNonSpillable} 兜底；被中断（任务取消）则尽快返回。</p>
     */
    public void admissionGate() {
        if (directUsageRatio() < highWatermark) {
            return;
        }
        log.warn("[内存] 节点堆外用量 {} 超过高水位 {}，新片段准入等待（最长 {}ms；低水位 {} 放行）",
                formatBytes(allocatedBytes()), highWatermark, waitMaxMs, lowWatermark);
        long deadline = System.nanoTime() + waitMaxMs * 1_000_000L;
        while (directUsageRatio() >= lowWatermark) {
            long remainNs = deadline - System.nanoTime();
            if (remainNs <= 0) {
                log.warn("[内存] 片段准入等待超时（用量仍 {}），放行启动",
                        formatBytes(allocatedBytes()));
                return;
            }
            if (Thread.currentThread().isInterrupted()) {
                return;
            }
            try {
                Thread.sleep(Math.min(20L, Math.max(1L, remainNs / 1_000_000L)));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
        log.info("[内存] 片段准入放行（用量已回落至 {}）", formatBytes(allocatedBytes()));
    }

    /** 按类别聚合的快照（用量降序）。监控 UI / 心跳用它细看各消费方占用。 */
    public List<AllocatorUsage> snapshot() {
        refresh();
        List<AllocatorUsage> out = new ArrayList<>(categories.size());
        for (Map.Entry<String, CategoryStat> e : categories.entrySet()) {
            CategoryStat s = e.getValue();
            out.add(new AllocatorUsage(e.getKey(), s.lastAllocated, s.peakBytes, s.limitBytes));
        }
        out.sort((a, b) -> Long.compare(b.allocatedBytes(), a.allocatedBytes()));
        return out;
    }

    /**
     * 诊断用内存全账：根「已用 / 预算（用量%、水位、不可溢写预约）」+ 全部存活子分配器（含嵌套）
     * 的「名字 已用 / 上限」，按已用量降序。
     *
     * <p>供算子链捕获 Arrow {@code OutOfMemoryException} 时打印 —— Arrow 的 OOM 文案只报
     * <b>叶子分配器自己</b>的在账量（既不是它的上限，也不是根的用量），单看数字容易误判；
     * 这里一次给出「叶子 → 父级 → 根」的整条账，能直接判定是谁撞了谁。</p>
     */
    public String allocationReport() {
        refresh();
        StringBuilder sb = new StringBuilder(512);
        sb.append("root ").append(formatBytes(root.getAllocatedMemory()))
                .append(" / ").append(formatBytes(directBudget))
                .append("（用量 ").append(String.format("%.1f%%", directUsageRatio() * 100)).append("）")
                .append("，水位 ").append(lowWatermark).append('~').append(highWatermark)
                .append("，不可溢写预约 ").append(formatBytes(reservedBytes()))
                .append(" / ").append(formatBytes(reserveBudget));
        List<BufferAllocator> children = new ArrayList<>(root.getChildAllocators());
        children.sort((a, b) -> Long.compare(safeAllocated(b), safeAllocated(a)));
        for (BufferAllocator child : children) {
            appendAllocatorTree(sb, child, 1);
        }
        return sb.toString();
    }

    private static void appendAllocatorTree(StringBuilder sb, BufferAllocator allocator, int depth) {
        sb.append('\n').append("  ".repeat(depth))
                .append(allocator.getName()).append(' ').append(formatBytes(safeAllocated(allocator)));
        try {
            long limit = allocator.getLimit();
            if (limit > 0) {
                sb.append(" / ").append(formatBytes(limit));
            }
        } catch (Throwable ignored) {
            // 并发 close 的分配器读不到上限：只报已用量
        }
        List<BufferAllocator> children;
        try {
            children = new ArrayList<>(allocator.getChildAllocators());
        } catch (Throwable ignored) {
            return;
        }
        for (BufferAllocator child : children) {
            appendAllocatorTree(sb, child, depth + 1);
        }
    }

    private static long safeAllocated(BufferAllocator allocator) {
        try {
            return allocator.getAllocatedMemory();
        } catch (Throwable ignored) {
            return 0L;
        }
    }

    // ==================== 内部 ====================

    /** 刷新各类别的当前用量与峰值；同时剪除已 close 的子分配器（避免长跑进程里列表无限增长）。 */
    private void refresh() {
        Set<BufferAllocator> live = Collections.newSetFromMap(new IdentityHashMap<>());
        live.addAll(root.getChildAllocators());
        for (CategoryStat stat : categories.values()) {
            stat.children.removeIf(c -> !live.contains(c));
            long sum = 0;
            for (BufferAllocator c : stat.children) {
                try {
                    sum += c.getAllocatedMemory();
                } catch (Throwable ignore) {
                    // 并发 close 时可能抛错，忽略该子项
                }
            }
            stat.lastAllocated = sum;
            if (sum > stat.peakBytes) {
                stat.peakBytes = sum;
            }
        }
    }

    private void startSampler() {
        Thread t = new Thread(() -> {
            while (true) {
                try {
                    Thread.sleep(SAMPLE_INTERVAL_MS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
                try {
                    refresh();
                } catch (Throwable ignore) {
                    // 采样线程永不因异常退出
                }
            }
        }, "dojao-node-memory-sampler");
        t.setDaemon(true);
        t.start();
    }

    /** 一个统计类别：其下全部子分配器 + 汇总字段。 */
    private static final class CategoryStat {
        final List<BufferAllocator> children = new CopyOnWriteArrayList<>();
        volatile long limitBytes;
        volatile long peakBytes;
        volatile long lastAllocated;
    }

    private static long readLongProperty(String key, long def, long min) {
        String v = System.getProperty(key);
        if (v == null || v.isBlank()) {
            return def;
        }
        try {
            long parsed = Long.parseLong(v.trim());
            return parsed >= min ? parsed : def;
        } catch (NumberFormatException e) {
            return def;
        }
    }

    private static double readDoubleProperty(String key, double def) {
        String v = System.getProperty(key);
        if (v == null || v.isBlank()) {
            return def;
        }
        try {
            double parsed = Double.parseDouble(v.trim());
            return parsed > 0 && parsed <= 1 ? parsed : def;
        } catch (NumberFormatException e) {
            return def;
        }
    }

    private static String formatBytes(long bytes) {
        return SizeFormat.bytes(bytes);
    }
}
