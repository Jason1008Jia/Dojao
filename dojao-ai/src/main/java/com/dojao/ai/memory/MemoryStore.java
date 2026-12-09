package com.dojao.ai.memory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.logging.Logger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * AI 记忆存储 —— 一个 scope 一个 Markdown 文件（{@code global.md} + {@code <owner>.md}），
 * 位于 {@code system.ui.memory.dir}（默认 {@code ./data/ai-memory}）。文件人类可读、可手工编辑，
 * 但须保持 {@code <!-- mem-id=… -->} 标记与 {@code ## 规则：} / {@code ### …} 小节标题的格式。
 *
 * <p>并发 / 安全：所有公开方法 {@code synchronized}；写文件走「临时文件 + ATOMIC_MOVE」，
 * 读解析失败时读取路径（{@link #promptBlock}）降级为空串、写入路径（add/delete）响亮报错
 * （绝不覆盖用户手写内容）。每个 scope 有条数上限 {@code system.ui.memory.maxEntries}（默认 30）
 * 与总字符上限 {@code system.ui.memory.maxChars}（默认 12000），超限按 ts 淘汰最旧。</p>
 *
 * @author jiaxin
 */
public class MemoryStore {

    private static final Logger LOG = Logger.getLogger(MemoryStore.class.getName());

    /** 单条记忆在文件中的块结构（标题行 + 固定小节顺序）。 */
    private static final Pattern ENTRY_PATTERN = Pattern.compile(
            "<!-- mem-id=([^;\\s]+); ts=(\\d+) -->\\s*\\n"
                    + "## 规则：([^\\n]*)\\n"
                    + "### 场景\\s*\\n(.*?)"
                    + "### 错误写法\\s*\\n(.*?)"
                    + "### 正确写法\\s*\\n(.*?)"
                    + "### 原因\\s*\\n(.*?)(?=<!-- mem-id=|\\z)",
            Pattern.DOTALL);

    private static final String MARKER_PREFIX = "<!-- mem-id=";

    private final Path dir;
    private final int maxEntries;
    private final int maxChars;

    public MemoryStore(Path dir) {
        this.dir = dir;
        this.maxEntries = Math.max(1, Integer.getInteger("system.ui.memory.maxEntries", 30));
        this.maxChars = Math.max(1000, Integer.getInteger("system.ui.memory.maxChars", 12000));
    }

    /** 本人可见的全部记忆：全局在前、账号私有在后。 */
    public synchronized List<MemoryEntry> list(String owner) {
        List<MemoryEntry> all = new ArrayList<>(listScope(globalFile(), "global", ""));
        all.addAll(listScope(userFile(owner), "user", owner));
        return all;
    }

    /** 仅全局记忆（管理页 / {@code ?scope=global} 用）。 */
    public synchronized List<MemoryEntry> listGlobal() {
        return listScope(globalFile(), "global", "");
    }

    /**
     * 新增一条记忆并落盘。{@code scope} 只认 {@code "global"}（不区分大小写），其余按 {@code "user"}。
     *
     * @throws IllegalStateException 目标文件存在但格式无法解析（防止覆盖用户手写内容）
     */
    public synchronized MemoryEntry add(String owner, String scope, String title, String wrong,
                                        String right, String reason) {
        boolean global = "global".equalsIgnoreCase(scope);
        MemoryEntry entry = new MemoryEntry(
                UUID.randomUUID().toString(),
                global ? "" : owner,
                global ? "global" : "user",
                sanitizeTitle(title), nullToEmpty(wrong), nullToEmpty(right), nullToEmpty(reason),
                System.currentTimeMillis());
        Path file = global ? globalFile() : userFile(owner);
        List<MemoryEntry> entries = parse(file, entry.scope(), entry.owner());
        entries.add(entry);
        enforceCaps(entries);
        write(file, entries);
        return entry;
    }

    /**
     * 删除指定 scope 下 id 匹配的记忆。
     *
     * @return 找到并删除返回 true；不存在返回 false
     * @throws IllegalStateException 目标文件存在但格式无法解析
     */
    public synchronized boolean delete(String owner, String scope, String id) {
        boolean global = "global".equalsIgnoreCase(scope);
        Path file = global ? globalFile() : userFile(owner);
        List<MemoryEntry> entries = parse(file, global ? "global" : "user", global ? "" : owner);
        boolean removed = entries.removeIf(e -> e.id().equals(id));
        if (removed) {
            write(file, entries);
        }
        return removed;
    }

    /**
     * 渲染注入系统提示词的记忆块；无记忆或文件解析失败时返回空串（记忆是尽力而为的上下文，
     * 不允许它把整个对话弄挂）。
     */
    public synchronized String promptBlock(String owner) {
        List<MemoryEntry> entries;
        try {
            entries = list(owner);
        } catch (RuntimeException e) {
            LOG.warning("[AI记忆] 解析失败，本轮不注入: " + e.getMessage());
            return "";
        }
        if (entries.isEmpty()) {
            return "";
        }
        StringBuilder sb = new StringBuilder();
        sb.append("【Dojao SQL 方言纠正记忆（高优先级，必须遵守；与上文冲突时以本段为准）】\n");
        for (int i = 0; i < entries.size(); i++) {
            MemoryEntry e = entries.get(i);
            sb.append(i + 1).append(". 规则：").append(e.title()).append('\n');
            appendField(sb, "   错误写法：", e.wrong());
            appendField(sb, "   正确写法：", e.right());
            appendField(sb, "   原因：", e.reason());
        }
        sb.append("【记忆结束】");
        return sb.toString();
    }

    private static void appendField(StringBuilder sb, String label, String value) {
        if (value != null && !value.isBlank()) {
            sb.append(label).append(value.strip()).append('\n');
        }
    }

    // ==================== 文件与解析 ====================

    private Path globalFile() {
        return dir.resolve("global.md");
    }

    private Path userFile(String owner) {
        return dir.resolve(sanitizeOwner(owner) + ".md");
    }

    /** 账号名 → 安全文件名（防路径穿越；与全局文件名冲突时加前缀区分）。 */
    static String sanitizeOwner(String owner) {
        String s = owner == null ? "" : owner.replaceAll("[^A-Za-z0-9._-]", "_");
        if (s.isBlank() || s.equals(".") || s.equals("..")) {
            s = "_" + s;
        }
        if (s.equals("global")) {
            s = "user_global";
        }
        return s;
    }

    private static String sanitizeTitle(String title) {
        String t = nullToEmpty(title).replaceAll("\\s+", " ").strip();
        if (t.isEmpty()) {
            return "未命名规则";
        }
        return t.length() <= 80 ? t : t.substring(0, 80);
    }

    private static String nullToEmpty(String s) {
        return s == null ? "" : s;
    }

    private List<MemoryEntry> listScope(Path file, String scope, String owner) {
        return parse(file, scope, owner);
    }

    private List<MemoryEntry> parse(Path file, String scope, String owner) {
        List<MemoryEntry> entries = new ArrayList<>();
        if (!Files.exists(file)) {
            return entries;
        }
        String text;
        try {
            text = Files.readString(file, StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new IllegalStateException("读取记忆文件失败: " + file + "（" + e.getMessage() + "）", e);
        }
        if (text.isBlank()) {
            return entries;
        }
        Matcher m = ENTRY_PATTERN.matcher(text);
        while (m.find()) {
            entries.add(new MemoryEntry(
                    m.group(1), owner, scope,
                    m.group(3).strip(), m.group(5).strip(), m.group(6).strip(), m.group(7).strip(),
                    Long.parseLong(m.group(2))));
        }
        long markers = countOccurrences(text, MARKER_PREFIX);
        if (markers != entries.size()) {
            throw new IllegalStateException("记忆文件格式无法解析（找到 " + markers + " 个条目标记，"
                    + "可解析 " + entries.size() + " 条）: " + file
                    + "。请保持 <!-- mem-id=…; ts=… --> 标记与 ### 小节标题格式");
        }
        return entries;
    }

    private static long countOccurrences(String text, String needle) {
        long n = 0;
        int idx = 0;
        while ((idx = text.indexOf(needle, idx)) >= 0) {
            n++;
            idx += needle.length();
        }
        return n;
    }

    private void enforceCaps(List<MemoryEntry> entries) {
        while (entries.size() > maxEntries) {
            entries.remove(oldest(entries));
        }
        while (entries.size() > 1 && totalChars(entries) > maxChars) {
            entries.remove(oldest(entries));
        }
    }

    private static int oldest(List<MemoryEntry> entries) {
        int idx = 0;
        for (int i = 1; i < entries.size(); i++) {
            if (entries.get(i).ts() < entries.get(idx).ts()) {
                idx = i;
            }
        }
        return idx;
    }

    private static long totalChars(List<MemoryEntry> entries) {
        long sum = 0;
        for (MemoryEntry e : entries) {
            sum += e.title().length() + e.wrong().length() + e.right().length() + e.reason().length();
        }
        return sum;
    }

    private void write(Path file, List<MemoryEntry> entries) {
        StringBuilder sb = new StringBuilder();
        sb.append("# Dojao AI 记忆（可直接手工编辑；请保持每个条目上方的 mem-id 标记与 ### 小节标题格式）\n");
        for (MemoryEntry e : entries) {
            sb.append('\n');
            sb.append("<!-- mem-id=").append(e.id()).append("; ts=").append(e.ts()).append(" -->\n");
            sb.append("## 规则：").append(e.title()).append('\n');
            sb.append("### 场景\n\n");
            sb.append("### 错误写法\n");
            sb.append(e.wrong()).append('\n');
            sb.append("### 正确写法\n");
            sb.append(e.right()).append('\n');
            sb.append("### 原因\n");
            sb.append(e.reason()).append('\n');
        }
        try {
            Files.createDirectories(file.getParent() == null ? dir : file.getParent());
            Path tmp = file.resolveSibling(file.getFileName() + ".tmp");
            Files.writeString(tmp, sb.toString(), StandardCharsets.UTF_8);
            try {
                Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            } catch (AtomicMoveNotSupportedException e) {
                Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING);
            }
        } catch (IOException e) {
            throw new IllegalStateException("写入记忆文件失败: " + file + "（" + e.getMessage() + "）", e);
        }
    }
}
