package com.dojao.core.function.scalar.crypto;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZonedDateTime;
import java.util.Arrays;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * SQL {@code hash(a, b, ...)} 的语义。默认与 <b>Hive 的 hash()</b> 逐位一致。
 *
 * <h3>Hive 的 hash() 到底是什么</h3>
 * <p>Hive 2.3.x 和 3.1.x 的 {@code GenericUDFHash} 都调用
 * {@code ObjectInspectorUtils.getBucketHashCodeOld(args, ois)}：</p>
 *
 * <pre>
 * int h = 0;
 * for (each arg) h = 31 * h + ObjectInspectorUtils.hashCode(arg, oi);
 * </pre>
 *
 * <p><b>注意</b>：Hive 3 的 Murmur3（{@code getBucketHashCode}）只用于
 * {@code CLUSTERED BY} 分桶编号，<b>不是</b> SQL {@code hash()} 函数。</p>
 *
 * <p>逐类型口径：</p>
 * <ul>
 *   <li>BOOLEAN：{@code true=1, false=0}</li>
 *   <li>TINYINT / SMALLINT / INT：数值本身</li>
 *   <li>BIGINT：{@code Long.hashCode}（{@code (int)(v ^ (v >>> 32))}）</li>
 *   <li>FLOAT：{@code Float.floatToIntBits}</li>
 *   <li>DOUBLE：{@code Double.hashCode}</li>
 *   <li>DECIMAL：{@code BigDecimal.stripTrailingZeros().hashCode()}（Hive 会去掉尾随 0）</li>
 *   <li>STRING：UTF-8 字节按 <b>有符号 byte</b> 累加（{@code r = 31*r + b}，初值 0）。
 *       ASCII 时与 Java {@code String.hashCode} 相同；中文等非 ASCII 不同</li>
 *   <li>BINARY：{@code Arrays.hashCode}（等价 Hive {@code BytesWritable.hashCode}）</li>
 *   <li>DATE：{@code epochDay}</li>
 *   <li>TIMESTAMP：{@code (seconds << 30) | nanos}，再取高低 32 位异或</li>
 * </ul>
 *
 * <p>CHAR / VARCHAR 在 Hive 里走 {@code Text.hashCode}（初值 1），与 STRING（初值 0）不同；
 * 但 Dojao 运行时拿到的是 String，无法区分列的逻辑类型，故按 STRING 处理 —— 这是唯一已知的
 * 未对齐点（{@code string} 列不受影响）。</p>
 *
 * <p>模式：{@code -Ddojao.function.hash.compat=hive|java|legacy}，默认 {@code hive}。
 * {@code hive2} / {@code hive3} 是 {@code hive} 的别名（两者 hash() 语义本来就一样）。</p>
 */
public final class HiveHashCompat {

    /** 兼容模式。 */
    public enum Mode {
        /** 与 Hive 的 hash() 逐位一致（默认）。 */
        HIVE,
        /** 自然 Java hashCode（{@code 31*h + x.hashCode()}）。 */
        JAVA,
        /** 旧 Dojao：所有数值先转 double 再 Double.hashCode。 */
        LEGACY
    }

    private static final Mode CONFIGURED =
            parse(System.getProperty("dojao.function.hash.compat", "hive"));

    private static final Set<String> WARNED = ConcurrentHashMap.newKeySet();

    private HiveHashCompat() {
    }

    public static Mode configuredMode() {
        return CONFIGURED;
    }

    /** 按配置的模式计算组合哈希（返回 int 值拓宽成 long，与旧函数返回类型保持一致）。 */
    public static long hash(Object[] args) {
        return hash(args, CONFIGURED);
    }

    /** 显式指定模式（探针 / 测试用）。 */
    public static long hash(Object[] args, Mode mode) {
        int h = 0;
        for (Object a : args) {
            h = 31 * h + fieldHash(a, mode);
        }
        return (long) h;
    }

    /** 单个字段的哈希。 */
    public static int fieldHash(Object a, Mode mode) {
        if (a == null) return 0;
        switch (mode) {
            case LEGACY:
                return legacy(a);
            case JAVA:
                return javaHash(a);
            default:
                return hive(a);
        }
    }

    // ==================== Hive hash() ====================

    private static int hive(Object a) {
        if (a instanceof Boolean b) return b ? 1 : 0;
        if (a instanceof Byte b) return b.intValue();
        if (a instanceof Short s) return s.intValue();
        if (a instanceof Integer i) return i;
        if (a instanceof Long l) return Long.hashCode(l);
        if (a instanceof Float f) return Float.floatToIntBits(f);
        if (a instanceof Double d) return Double.hashCode(d);
        if (a instanceof BigDecimal bd) return bd.stripTrailingZeros().hashCode();
        if (a instanceof String s) return hiveString(s);
        if (a instanceof byte[] b) return Arrays.hashCode(b);
        if (a instanceof LocalDate d) return (int) d.toEpochDay();
        if (a instanceof java.sql.Date d) return (int) d.toLocalDate().toEpochDay();
        if (a instanceof java.sql.Timestamp ts) return hiveTimestamp(ts);
        if (a instanceof LocalDateTime ldt) return hiveTimestamp(java.sql.Timestamp.valueOf(ldt));
        if (a instanceof Instant i) return hiveTimestamp(java.sql.Timestamp.from(i));
        if (a instanceof ZonedDateTime z) return hiveTimestamp(java.sql.Timestamp.valueOf(z.toLocalDateTime()));
        return fallback(a, "hive");
    }

    /**
     * Hive STRING：{@code Text.getBytes()} 是 UTF-8，按 <b>signed byte</b> 累加（初值 0）。
     * ASCII 时与 {@link String#hashCode()} 相同；非 ASCII 时不同。
     */
    private static int hiveString(String s) {
        byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
        int r = 0;
        for (byte b : bytes) {
            r = 31 * r + b;
        }
        return r;
    }

    /**
     * Hive TIMESTAMP（旧 {@code TimestampWritable.hashCode}）：
     * {@code ((seconds << 30) | nanos)} 的高低 32 位异或。
     * {@code seconds} 用 {@code floorDiv(epochMillis, 1000)}，与 Hive 的 millisToSeconds 一致。
     */
    private static int hiveTimestamp(java.sql.Timestamp ts) {
        long seconds = Math.floorDiv(ts.getTime(), 1000L);
        long packed = (seconds << 30) | ts.getNanos();
        return (int) ((packed >>> 32) ^ packed);
    }

    // ==================== java ====================

    private static int javaHash(Object a) {
        if (a instanceof byte[] b) return Arrays.hashCode(b);
        return a.hashCode();
    }

    // ==================== legacy ====================

    private static int legacy(Object a) {
        if (a instanceof Number) return Double.hashCode(asDouble(a));
        if (a instanceof byte[] b) return new String(b, StandardCharsets.UTF_8).hashCode();
        return a.toString().hashCode();
    }

    private static double asDouble(Object v) {
        if (v instanceof Number n) return n.doubleValue();
        if (v instanceof Boolean b) return b ? 1 : 0;
        return Double.parseDouble(v.toString().trim());
    }

    // ==================== 工具 ====================

    private static int fallback(Object a, String mode) {
        String type = a.getClass().getSimpleName();
        if (WARNED.add(mode + ":" + type)) {
            System.err.printf("[hash] %s 模式暂未覆盖类型 %s，按 java hashCode 计算"
                    + "（若该列参与分区/分桶，请改用已支持的类型）%n", mode, type);
        }
        return javaHash(a);
    }

    private static Mode parse(String raw) {
        String v = raw == null ? "hive" : raw.trim().toLowerCase(Locale.ROOT);
        switch (v) {
            case "java":
                return Mode.JAVA;
            case "legacy":
                return Mode.LEGACY;
            case "hive":
            case "hive2":
            case "hive3":
            case "hive-2":
            case "hive-3":
            case "2":
            case "3":
            default:
                // Hive 2.3.x 与 3.1.x 的 hash() 同为 getBucketHashCodeOld，语义完全一致
                return Mode.HIVE;
        }
    }
}
