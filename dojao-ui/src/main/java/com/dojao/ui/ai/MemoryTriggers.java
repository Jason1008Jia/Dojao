package com.dojao.ui.ai;

import java.util.List;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * AI 记忆触发器 —— 从用户消息里识别「纠正信号 / SQL 痕迹 / 显式记住指令」的纯启发式，
 * 供 {@code DojaoUiApp} 的自动学习与手动「记住」两条路径做前置闸门（可离线测）。
 *
 * <p>自动学习要求「纠正信号 + SQL 痕迹」同时命中，避免把闲聊误送去 LLM 复验；
 * 复验（{@code MemoryVerifyService}）是第二道闸门，最终是否入库以复验结论为准。</p>
 *
 * @author jiaxin
 */
public final class MemoryTriggers {

    /** 纠正信号词（中文为主；英文让复验兜底，不做过度投放）。 */
    private static final List<String> CORRECTION_MARKERS = List.of(
            "不对", "错了", "写错", "不对吧", "不是这样", "不应该是", "应该是", "应该用", "应该写成",
            "改成", "改为", "纠正", "弄错", "搞错", "报错", "无法执行", "跑不通", "语法错误", "换个写法",
            "不正确", "有问题");

    /** SQL 痕迹词（大小写不敏感，命中任意一个即认为在讨论 SQL）。 */
    private static final List<String> SQL_MARKERS = List.of(
            "select", "from", " where ", "group by", "order by", "join", "union", "cast(",
            "to_date", "to_date(", "todate", "count(", "sum(", "case when", "insert into", "create table",
            "with ", "limit ", "sql");

    /** 显式记住指令：行首「（请/帮我/麻烦）记住：…」。 */
    private static final Pattern MANUAL = Pattern.compile(
            "^\\s*(?:请|帮我|麻烦)?(?:帮我)?\\s*记住\\s*[:：,，]?\\s*(.*)$", Pattern.DOTALL);

    private MemoryTriggers() {
    }

    /** 是否含纠正信号（用户指出 AI 回答有问题）。 */
    public static boolean looksLikeCorrection(String text) {
        if (text == null || text.isBlank()) {
            return false;
        }
        String t = text.toLowerCase(Locale.ROOT);
        for (String m : CORRECTION_MARKERS) {
            if (t.contains(m)) {
                return true;
            }
        }
        return false;
    }

    /** 是否含 SQL 痕迹（讨论的是 SQL 而不是聊天）。 */
    public static boolean containsSql(String text) {
        if (text == null || text.isBlank()) {
            return false;
        }
        String t = text.toLowerCase(Locale.ROOT);
        for (String m : SQL_MARKERS) {
            if (t.contains(m)) {
                return true;
            }
        }
        return false;
    }

    /**
     * 显式「记住」指令：命中返回要记住的内容（可能为空串），未命中返回 null。
     * 形如「记住：…」「请记住 …」「帮我记住 …」。
     */
    public static String manualRemember(String text) {
        if (text == null) {
            return null;
        }
        Matcher m = MANUAL.matcher(text);
        return m.matches() ? m.group(1).strip() : null;
    }
}
