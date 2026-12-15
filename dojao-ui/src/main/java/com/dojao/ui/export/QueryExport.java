package com.dojao.ui.export;

/**
 * SQL 结果「导出全部数据」契约 —— dojao-ui 唯一依赖的导出能力面，实现在 dojao-server。
 *
 * <p>模块边界：{@code dojao-server → dojao-ui}，ui 不得反向依赖 server。导出全部数据需要
 * 重新提交一次 SQL 并由 Master 流式写入文件，因此把「提交 / 查状态 / 取文件 / 取消」抽象成
 * 此接口，由 {@code MasterServer.start()} 注入（{@code WebUiModule.bind}）。未注入时
 * {@code /api/exports} 返回 503（独立预览模式）。</p>
 *
 * <p>所有实现需线程安全：REST 处理器并发调用。</p>
 *
 * @author jiaxin
 * @version 1.0
 * @date 2026/12/12
 */
public interface QueryExport extends AutoCloseable {

    /**
     * 提交一次全量导出：重新执行 {@code sql}，结果流式写入文件。
     *
     * @param sql    单条 SELECT / WITH 查询（多语句或写语句直接拒绝）
     * @param format {@code csv} 或 {@code xlsx}
     * @param owner  登录用户视角；{@code null} = 全局（admin）
     * @throws IllegalArgumentException 参数 / SQL 校验失败（消息可直接展示给用户）
     */
    ExportSubmit submit(String sql, String format, String owner);

    /**
     * 导出任务状态（行数随执行增长）。
     *
     * @throws IllegalArgumentException 未知 exportId 或不属于该用户
     */
    ExportStatus status(String exportId, String owner);

    /**
     * 取已完成的导出文件（仅 FINISHED 可返回）。
     *
     * @throws IllegalArgumentException 未知 exportId / 不属于该用户 / 尚未完成
     */
    ExportFile file(String exportId, String owner);

    /** 取消进行中的导出（已完成 / 已失败 / 已取消为空操作）。 */
    void cancel(String exportId, String owner);

    @Override
    default void close() {
    }
}
