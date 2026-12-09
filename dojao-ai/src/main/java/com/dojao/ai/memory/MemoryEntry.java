package com.dojao.ai.memory;

/**
 * 一条持久化 AI 记忆 —— Dojao SQL 方言的「错误写法 → 正确写法」纠正规则。
 *
 * <p>存储为 Markdown 文件中的一块（见 {@link MemoryStore}），人类可读、可手工修改。
 * {@code scope} 为 {@code "user"}（账号私有）或 {@code "global"}（管理员维护、全员可见）；
 * 全局条目的 {@code owner} 恒为空串。</p>
 *
 * @author jiaxin
 */
public record MemoryEntry(String id, String owner, String scope,
                          String title, String wrong, String right, String reason, long ts) {
}
