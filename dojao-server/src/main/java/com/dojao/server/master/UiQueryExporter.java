package com.dojao.server.master;

import com.dojao.common.sql.SqlSplitter;
import com.dojao.common.util.Errors;
import com.dojao.core.rpc.Column;
import com.dojao.core.rpc.QueryRequest;
import com.dojao.core.rpc.Row;
import com.dojao.ui.export.ExportFile;
import com.dojao.ui.export.ExportStatus;
import com.dojao.ui.export.ExportSubmit;
import com.dojao.ui.export.QueryExport;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicLong;

/**
 * {@link QueryExport} 的 Master 侧实现 —— 「导出全部数据」：重新提交一次原 SQL，结果经
 * {@link QueryServiceImpl#executeQuery(String, QueryRequest, java.util.function.Consumer, String)}
 * 分块回调，逐块追加进 CSV / XLSX 文件（见 {@link ExportFileWriter}）。Master 内存不随全量
 * 结果增长（只持有当前 10 万行块），浏览器也不接收数据 —— 全部落在 Master 磁盘，完成后一次性下载。
 *
 * <p><b>安全闸</b>：只接受单条 SELECT / WITH 查询。导出等于把 SQL 重跑一遍，绝不能重放
 * INSERT / DDL / 多语句脚本。</p>
 *
 * <p><b>取消</b>（三层，覆盖 QueryManager 注册前的竞态 —— 注册发生在校验 + 规划成功之后）：</p>
 * <ol>
 *   <li>{@link #cancel} 置 job 取消位并调 Registry cancel；</li>
 *   <li>chunkSink 逐块检查取消位 → 补一次 Registry cancel → 抛私有哨兵异常；</li>
 *   <li>执行循环捕获哨兵 → CANCELED；正常返回时状态以 Registry 的 QueryManager 为准。</li>
 * </ol>
 *
 * <p><b>生命周期</b>：临时目录 {@code system.export.dir}（默认 {@code ./data/dojao-exports}）；
 * 文件保留 2 小时（{@code DojaoExportTtlMs}）且最多 8 个（{@code DojaoExportMaxJobs}），
 * 超龄 / 超限的终态记录连同文件一起清除；{@link #close()} 清空目录。</p>
 *
 * @author jiaxin
 * @version 1.0
 * @date 2026/12/12
 */
public final class UiQueryExporter implements QueryExport {

    private static final Logger log = LoggerFactory.getLogger(UiQueryExporter.class);

    /** 导出文件保留时长（毫秒）。 */
    private static final long TTL_MS = Long.getLong("DojaoExportTtlMs", 2 * 3600_000L);

    /** 最多保留的导出记录数（终态才淘汰；运行中的任务跳过）。 */
    private static final int MAX_JOBS = Math.max(1, Integer.getInteger("DojaoExportMaxJobs", 8));

    private final QueryServiceImpl queryService;
    /** 导出执行线程池：默认单线程（导出是重查询，避免与用户查询抢资源；可调）。 */
    private final ExecutorService executor;
    /** 导出文件目录（download 端的文件路径都落在这里）。 */
    private final Path dir;
    /** exportId → 任务。 */
    private final Map<String, ExportJob> jobs = new ConcurrentHashMap<>();
    /** 提交顺序（容量淘汰时从队头找最旧记录）。 */
    private final ConcurrentLinkedDeque<String> jobOrder = new ConcurrentLinkedDeque<>();

    public UiQueryExporter(QueryServiceImpl queryService) {
        this(queryService,
                Path.of(System.getProperty("system.export.dir", "./data/dojao-exports")),
                Integer.getInteger("DojaoExportThreads", 1));
    }

    /** 探针 / 自定义目录用。 */
    UiQueryExporter(QueryServiceImpl queryService, Path dir, int threads) {
        this.queryService = queryService;
        this.dir = dir;
        this.executor = Executors.newFixedThreadPool(Math.max(1, threads), r -> {
            Thread t = new Thread(r, "dojao-export");
            t.setDaemon(true);
            return t;
        });
    }

    // ==================== 提交 ====================

    @Override
    public ExportSubmit submit(String sql, String format, String owner) {
        String fmt = format == null ? "" : format.trim().toLowerCase(Locale.ROOT);
        if (!"csv".equals(fmt) && !"xlsx".equals(fmt)) {
            throw new IllegalArgumentException("不支持的导出格式: " + format + "（仅支持 csv / xlsx）");
        }
        List<String> statements = SqlSplitter.executableStatements(sql);
        if (statements.size() != 1) {
            throw new IllegalArgumentException(statements.isEmpty()
                    ? "没有可执行的 SQL 语句"
                    : "仅支持单条 SQL 导出（检测到 " + statements.size() + " 条语句）");
        }
        String statement = statements.get(0);
        String keyword = firstKeyword(statement);
        if (!"SELECT".equals(keyword) && !"WITH".equals(keyword)) {
            throw new IllegalArgumentException("仅支持 SELECT / WITH 查询导出（导出会重新执行 SQL，不能重放写语句）");
        }
        String exportId = QueryManager.newQueryId();
        Path path = dir.resolve("export-" + exportId + "." + fmt);
        ExportJob job = new ExportJob(exportId, statement, fmt, owner, path);
        jobs.put(exportId, job);
        jobOrder.addLast(exportId);
        evict();
        try {
            executor.submit(() -> run(job));
        } catch (Throwable t) {
            jobs.remove(exportId);
            jobOrder.remove(exportId);
            throw new IllegalStateException("导出线程池不可用: " + Errors.describe(t), t);
        }
        return new ExportSubmit(exportId, "SUBMITTED");
    }

    /**
     * 剥掉前导空白 / 行注释 / 块注释后的首关键字（大写）；无关键字返回空串。
     */
    static String firstKeyword(String sql) {
        if (sql == null) {
            return "";
        }
        int i = 0;
        int n = sql.length();
        while (i < n) {
            char c = sql.charAt(i);
            if (Character.isWhitespace(c)) {
                i++;
                continue;
            }
            if (c == '-' && i + 1 < n && sql.charAt(i + 1) == '-') {
                while (i < n && sql.charAt(i) != '\n') {
                    i++;
                }
                continue;
            }
            if (c == '/' && i + 1 < n && sql.charAt(i + 1) == '*') {
                i += 2;
                while (i + 1 < n && !(sql.charAt(i) == '*' && sql.charAt(i + 1) == '/')) {
                    i++;
                }
                i = Math.min(n, i + 2);
                continue;
            }
            break;
        }
        int start = i;
        while (i < n && (Character.isLetter(sql.charAt(i)) || sql.charAt(i) == '_')) {
            i++;
        }
        return sql.substring(start, i).toUpperCase(Locale.ROOT);
    }

    // ==================== 查询 ====================

    @Override
    public ExportStatus status(String exportId, String owner) {
        ExportJob job = find(exportId, owner);
        return new ExportStatus(job.exportId, job.state, job.rows.get(), job.error);
    }

    @Override
    public ExportFile file(String exportId, String owner) {
        ExportJob job = find(exportId, owner);
        if (!"FINISHED".equals(job.state)) {
            if ("SUBMITTED".equals(job.state) || "RUNNING".equals(job.state)) {
                throw new IllegalArgumentException("导出尚未完成（已写 " + job.rows.get() + " 行）");
            }
            throw new IllegalArgumentException("导出已结束（" + job.state + "），没有可下载的文件");
        }
        return new ExportFile(job.exportId, job.path, "dojao-export-" + job.exportId + "." + job.format);
    }

    @Override
    public void cancel(String exportId, String owner) {
        ExportJob job = find(exportId, owner);
        if (isTerminal(job.state)) {
            return;
        }
        job.requestCancel = true;
        QueryManager qm = QueryManagerRegistry.get().get(exportId);
        if (qm != null) {
            qm.cancel();
        }
    }

    private ExportJob find(String exportId, String owner) {
        ExportJob job = exportId == null ? null : jobs.get(exportId);
        if (job == null || !Objects.equals(key(owner), key(job.owner))) {
            // 未知 / 越权一律同一条消息，不泄露任务是否存在
            throw new IllegalArgumentException("导出不存在或已过期");
        }
        return job;
    }

    private static String key(String owner) {
        return owner == null ? "" : owner;
    }

    private static boolean isTerminal(String state) {
        return "FINISHED".equals(state) || "FAILED".equals(state) || "CANCELED".equals(state);
    }

    // ==================== 执行 ====================

    /** 导出执行体：打开文件 → 流式执行并逐块追加 → 收尾后发布终态。 */
    private void run(ExportJob job) {
        job.state = "RUNNING";
        ExportFileWriter writer = null;
        try {
            writer = ExportFileWriter.open(job.path, job.format);
            ExportFileWriter w = writer;
            queryService.executeQuery(job.exportId,
                    QueryRequest.newBuilder().setSql(job.sql).build(),
                    response -> {
                        if (job.requestCancel) {
                            // 取消位可能先于 QueryManager 注册被置上（规划期取消），这里补一次
                            QueryManager qm = QueryManagerRegistry.get().get(job.exportId);
                            if (qm != null) {
                                qm.cancel();
                            }
                            throw new ExportCanceled();
                        }
                        List<String> cols = new ArrayList<>(response.getColumnsCount());
                        for (Column c : response.getColumnsList()) {
                            cols.add(c.getName());
                        }
                        List<List<String>> rows = new ArrayList<>(response.getRowsCount());
                        for (Row row : response.getRowsList()) {
                            List<String> vals = new ArrayList<>(row.getValuesCount());
                            for (String v : row.getValuesList()) {
                                vals.add(v == null ? "NULL" : v);
                            }
                            rows.add(vals);
                        }
                        try {
                            w.append(cols, rows);
                        } catch (IOException e) {
                            throw new UncheckedIOException(e);
                        }
                        job.rows.addAndGet(rows.size());
                    }, job.owner);

            // 正常返回：状态以 Registry 里的 QueryManager 为准（取消 / 失败不被覆盖）
            QueryManager qm = QueryManagerRegistry.get().get(job.exportId);
            String state = qm != null ? qm.state().name() : "FINISHED";
            if ("FINISHED".equals(state)) {
                // 先把文件收尾，再对外发布 FINISHED —— 下载端拿到 FINISHED 时文件必已完整
                writer.close();
                writer = null;
                job.state = "FINISHED";
            } else {
                if ("FAILED".equals(state) && job.error == null) {
                    job.error = "查询执行失败";
                }
                job.state = state;
            }
        } catch (ExportCanceled e) {
            job.state = "CANCELED";
        } catch (Throwable t) {
            if (job.requestCancel) {
                job.state = "CANCELED";
            } else {
                job.state = "FAILED";
                job.error = Errors.describe(t);
                log.warn("全量导出失败: exportId={}: {}", job.exportId, job.error);
            }
        } finally {
            if (writer != null) {
                try {
                    writer.close();
                } catch (IOException ignored) {
                    // 失败 / 取消路径上的收尾异常不再放大
                }
            }
            if (!"FINISHED".equals(job.state)) {
                // 半成品文件不允许下载，也不占磁盘
                deleteQuietly(job.path);
            }
            log.info("全量导出结束: exportId={}, format={}, state={}, rows={}",
                    job.exportId, job.format, job.state, job.rows.get());
        }
    }

    /** chunkSink 内部哨兵：只在本类内流转，绝不外泄为查询失败。 */
    private static final class ExportCanceled extends RuntimeException {
        ExportCanceled() {
            super("导出已取消", null, false, false);
        }
    }

    // ==================== 清理 ====================

    /** TTL 清扫 + 容量淘汰（只动终态记录，运行中的跳过并放回队尾）。 */
    private void evict() {
        long cutoff = System.currentTimeMillis() - TTL_MS;
        for (ExportJob job : jobs.values()) {
            if (isTerminal(job.state) && job.createdMs < cutoff) {
                jobs.remove(job.exportId);
                jobOrder.remove(job.exportId);
                deleteQuietly(job.path);
            }
        }
        int attempts = jobOrder.size();
        while (jobs.size() > MAX_JOBS && attempts-- > 0) {
            String oldest = jobOrder.pollFirst();
            if (oldest == null) {
                return;
            }
            ExportJob job = jobs.get(oldest);
            if (job == null) {
                continue;
            }
            if (!isTerminal(job.state)) {
                jobOrder.addLast(oldest);
                continue;
            }
            jobs.remove(oldest);
            deleteQuietly(job.path);
        }
    }

    private static void deleteQuietly(Path path) {
        try {
            Files.deleteIfExists(path);
        } catch (IOException e) {
            log.debug("删除导出文件失败 {}: {}", path, e.getMessage());
        }
    }

    @Override
    public void close() {
        executor.shutdownNow();
        for (ExportJob job : jobs.values()) {
            deleteQuietly(job.path);
        }
        jobs.clear();
        jobOrder.clear();
    }

    /** 单次导出任务（状态字段供 REST 线程并发读）。 */
    private static final class ExportJob {
        final String exportId;
        final String sql;
        final String format;
        /** 提交该导出的视角用户名；{@code null} = 全局（admin）。 */
        final String owner;
        final Path path;
        final long createdMs = System.currentTimeMillis();
        volatile String state = "SUBMITTED";
        volatile String error;
        volatile boolean requestCancel;
        final AtomicLong rows = new AtomicLong();

        ExportJob(String exportId, String sql, String format, String owner, Path path) {
            this.exportId = exportId;
            this.sql = sql;
            this.format = format;
            this.owner = owner;
            this.path = path;
        }
    }
}
