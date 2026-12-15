package com.dojao.ui.export;

/**
 * 全量导出受理回执：{@code exportId} 立即可用于轮询状态 / 取消。
 *
 * @author jiaxin
 * @version 1.0
 * @date 2026/12/12
 */
public record ExportSubmit(String exportId, String state) {
}
