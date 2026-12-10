package com.dojao.core.operator;

import com.dojao.common.memory.NodeMemory;
import org.apache.arrow.memory.OutOfMemoryException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.Set;
import java.util.WeakHashMap;

/**
 * Arrow 分配失败（{@link OutOfMemoryException}）的<b>中央诊断</b> —— 在算子链捕获 OOM 的第一现场
 * 打印节点内存全账，替代「按错误文案里的数字反推」。
 *
 * <p><b>为什么需要</b>：Arrow 15 的 OOM 文案（{@code BaseAllocator.createErrorMsg}）只打印
 * <b>叶子分配器自己的 getAllocatedMemory()</b> —— 既不是它的上限，也不是共享根的用量；而分配检查
 * 是「先本地、再递归父级」的，任何祖先超限都抛同一文案。线上曾把「Current allocation: 1.11 GB」
 * 误读成「1.11GB 上限」，实际是 4.20GB 共享根被吃满（2026-12-09）。本类把「算子 + 叶子/父级/根 +
 * 水位 + 不可溢写预约计数器」一次打全，直接判定是谁撞了谁。</p>
 *
 * <p>去重：异常会沿算子链逐层被包装，同一 OOM 实例只在<b>最深层（首个捕获点）</b>诊断一次。</p>
 */
final class OomDiagnostics {

    private static final Logger log = LoggerFactory.getLogger(OomDiagnostics.class);

    /** 已诊断过的 OOM 实例（WeakHashMap 身份语义：Throwable 未重写 equals）。 */
    private static final Set<Throwable> DIAGNOSED = Collections.synchronizedSet(
            Collections.newSetFromMap(new WeakHashMap<>()));

    private OomDiagnostics() {
    }

    /**
     * 若异常链里含着 Arrow OOM，打印一次节点内存全账并返回 {@code true}；否则无操作返回 {@code false}。
     *
     * @param where 发生位置（算子 id/类型 + 额外现场，便于对照日志）
     * @param cause 算子刚捕获的异常（可以是已包装的外壳，沿 cause 链找 OOM）
     */
    static boolean logIfArrowOom(String where, Throwable cause) {
        OutOfMemoryException oom = findArrowOom(cause);
        if (oom == null || !DIAGNOSED.add(oom)) {
            return false;
        }
        log.error("[内存诊断] {}（线程 {}）触发 Arrow 分配失败：{}\n"
                        + "节点内存全账（按用量降序）：\n{}\n"
                        + "提示：Arrow 报的 Current allocation 只是叶子分配器自己的在账量，不是上限；"
                        + "请按下面每行的「已用 / 上限」与根用量、水位定位真正耗尽的分配器",
                where, Thread.currentThread().getName(), oom.getMessage(),
                NodeMemory.shared().allocationReport());
        return true;
    }

    /** 异常链里最近的 Arrow OOM；无则 {@code null}。 */
    static OutOfMemoryException findArrowOom(Throwable t) {
        for (Throwable cur = t; cur != null; cur = cur.getCause()) {
            if (cur instanceof OutOfMemoryException) {
                return (OutOfMemoryException) cur;
            }
            if (cur.getCause() == cur) {
                break;   // 防御自引用异常链
            }
        }
        return null;
    }
}
