package com.dojao.ai.memory;

import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * 记忆复验服务 —— 用户纠正了 AI 的回答后，让 LLM 复验「该纠正是否正确、是否值得长期记住」，
 * 返回结构化的 {@link Rule}（action=SAVE 时）或 null（NONE / 复验失败）。
 *
 * <p>LLM 以 {@code Function<String,String>}（prompt → 回复）注入：生产环境传
 * {@code AiChatService::chat}，探针传脚本化应答。回复按「首个 { 到末个 }」截取后解析，
 * 天然容忍 ```json 围栏；解析失败一律按 NONE 处理（宁可不记，不记错）。</p>
 *
 * @author jiaxin
 */
public class MemoryVerifyService {

    /** 复验通过的规则（由调用方写入 {@link MemoryStore}）。 */
    public record Rule(String title, String wrong, String right, String reason) {
    }

    private static final Pattern ACTION = Pattern.compile("\"action\"\\s*:\\s*\"([^\"]*)\"");
    private static final String FIELD_TPL = "\"%s\"\\s*:\\s*\"((?:[^\"\\\\]|\\\\.)*)\"";

    private final Function<String, String> llm;

    public MemoryVerifyService(Function<String, String> llm) {
        this.llm = llm;
    }

    /**
     * 复验并抽取记忆规则。
     *
     * @param exchange   被纠正的对话片段（AI 的问题与错误回答）
     * @param correction 用户的纠正语句
     * @return action=SAVE 且字段齐全 → 规则；NONE / 解析失败 / LLM 异常 → null
     */
    public Rule verifyAndExtract(String exchange, String correction) {
        String reply;
        try {
            reply = llm.apply(verifyPrompt(exchange, correction));
        } catch (RuntimeException e) {
            return null;
        }
        return parseReply(reply);
    }

    /** 复验提示词（纯函数，便于探针断言与人工调试）。 */
    public static String verifyPrompt(String exchange, String correction) {
        return "你是 Dojao SQL 方言审核员。用户在对话中纠正了 AI 的回答。请复验该纠正是否正确、"
                + "是否属于 Dojao SQL 的方言/语法/函数使用规则，并且值得作为长期记忆（以后每次对话都要遵守）。\n\n"
                + "【被纠正的对话片段】\n" + (exchange == null ? "" : exchange.strip()) + "\n\n"
                + "【用户的纠正】\n" + (correction == null ? "" : correction.strip()) + "\n\n"
                + "判定标准：\n"
                + "- 纠正必须具体（有错误写法 → 正确写法），且属于 Dojao SQL 的方言/语法/函数规则"
                + "（例如 ClickHouse / MySQL 方言与 Dojao 写法的差异）。\n"
                + "- 若只是闲聊、针对临时数据的口径问题、不确定或没有长期价值，判 NONE。\n\n"
                + "只输出一个 JSON 对象，不要输出其它任何文字：\n"
                + "{\"action\":\"SAVE\",\"title\":\"不超过30字的规则名\",\"wrong\":\"错误写法\","
                + "\"right\":\"正确写法\",\"reason\":\"一句原因\"}\n"
                + "或\n"
                + "{\"action\":\"NONE\"}";
    }

    /**
     * 解析复验回复。从首个 '{' 到末个 '}' 截取（容忍围栏/前后缀废话），
     * action 不是 SAVE、或 title/right 缺失 → null。
     */
    public static Rule parseReply(String reply) {
        if (reply == null) {
            return null;
        }
        int start = reply.indexOf('{');
        int end = reply.lastIndexOf('}');
        if (start < 0 || end <= start) {
            return null;
        }
        String json = reply.substring(start, end + 1);
        Matcher action = ACTION.matcher(json);
        if (!action.find() || !"SAVE".equalsIgnoreCase(action.group(1).strip())) {
            return null;
        }
        String title = field(json, "title");
        String wrong = field(json, "wrong");
        String right = field(json, "right");
        String reason = field(json, "reason");
        if (title == null || title.isBlank() || right == null || right.isBlank()) {
            return null;
        }
        return new Rule(title.strip(), nullToEmpty(wrong).strip(), right.strip(), nullToEmpty(reason).strip());
    }

    private static String field(String json, String name) {
        Matcher m = Pattern.compile(String.format(FIELD_TPL, Pattern.quote(name))).matcher(json);
        return m.find() ? unescape(m.group(1)) : null;
    }

    /** 最小 JSON 字符串反转义（\\" \\\\ \\n \\t \\r \\uXXXX）；其余原样保留。 */
    static String unescape(String s) {
        StringBuilder sb = new StringBuilder(s.length());
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c != '\\' || i + 1 >= s.length()) {
                sb.append(c);
                continue;
            }
            char n = s.charAt(++i);
            switch (n) {
                case 'n' -> sb.append('\n');
                case 't' -> sb.append('\t');
                case 'r' -> sb.append('\r');
                case '"' -> sb.append('"');
                case '\\' -> sb.append('\\');
                case '/' -> sb.append('/');
                case 'u' -> {
                    if (i + 4 < s.length()) {
                        try {
                            sb.append((char) Integer.parseInt(s.substring(i + 1, i + 5), 16));
                            i += 4;
                        } catch (NumberFormatException e) {
                            sb.append("\\u");
                        }
                    } else {
                        sb.append("\\u");
                    }
                }
                default -> sb.append('\\').append(n);
            }
        }
        return sb.toString();
    }

    private static String nullToEmpty(String s) {
        return s == null ? "" : s;
    }
}
