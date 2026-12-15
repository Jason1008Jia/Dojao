package com.dojao.ui.export;

/**
 * 全量导出任务状态。
 *
 * @param exportId 导出 id
 * @param state    RUNNING / FINISHED / FAILED / CANCELED
 * @param rows     已写出的数据行数（随执行增长）
 * @param error    失败原因（仅 FAILED 非空）
 * @author jiaxin
 * @version 1.0
 * @date 2026/12/12
 */
public record ExportStatus(String exportId, String state, long rows, String error) {
}
