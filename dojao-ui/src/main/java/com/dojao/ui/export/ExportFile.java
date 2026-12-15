package com.dojao.ui.export;

import java.nio.file.Path;

/**
 * 已完成的导出文件（REST 层流式拷贝到响应，不整体载入内存）。
 *
 * @param exportId 导出 id
 * @param path     磁盘上的文件路径
 * @param fileName 下载时展示的文件名
 * @author jiaxin
 * @version 1.0
 * @date 2026/12/12
 */
public record ExportFile(String exportId, Path path, String fileName) {
}
