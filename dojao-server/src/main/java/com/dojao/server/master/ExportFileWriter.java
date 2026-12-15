package com.dojao.server.master;

import java.io.BufferedOutputStream;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;
import java.util.zip.Deflater;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;

/**
 * 全量导出的<b>流式</b>写文件器：每收到一个结果块（最多 10 万行）就追加写出，内存不随
 * 全量结果增长（只持有当前一块的 StringBuilder）。
 *
 * <ul>
 *   <li><b>CSV</b>：UTF-8 BOM + RFC 4180（逗号 / 引号 / 换行转义），每块 flush；</li>
 *   <li><b>XLSX</b>：手写 OOXML 最小包（与 {@code AiExportFormats} 同一套模板，项目不引入 POI），
 *       先写 5 个固定小条目，再开单条连续的 {@code xl/worksheets/sheet1.xml} 条目跨块追加
 *       {@code <row>}。跨块不 closeEntry ⇒ zip 用数据描述符记录长度，Excel / WPS / LibreOffice
 *       均按流式 zip 正常打开；超过 4GB / 65535 条目上限时 JDK 自动切 Zip64。</li>
 * </ul>
 *
 * <p>单元格口径与 AI 导出 / 前端导出保持一致：纯数字（15 位内整数/小数）写数值单元格，
 * 其余 inlineStr 且保留空白；单格超 32767 字符按 OOXML 上限截断；空串 / null 写空单元格。
 * Excel 单表上限 1,048,576 行（含表头），数据行超 1,048,575 行时<b>响亮失败</b>并提示改用 CSV。</p>
 *
 * @author jiaxin
 * @version 1.0
 * @date 2026/12/12
 */
final class ExportFileWriter implements AutoCloseable {

    /** Excel 单元格最大字符数（OOXML 规范上限）。 */
    private static final int XLSX_MAX_CELL_CHARS = 32_767;

    /** 数据行上限 = Excel 单表 1,048,576 行 − 表头 1 行。 */
    private static final int XLSX_MAX_DATA_ROWS = 1_048_575;

    private static final Pattern NUMERIC_CELL = Pattern.compile("^-?\\d{1,15}(\\.\\d{1,10})?$");

    private final Path path;
    private final boolean csv;
    private Writer csvOut;
    private ZipOutputStream zipOut;
    private boolean headerWritten;
    private long dataRows;

    private ExportFileWriter(Path path, boolean csv) {
        this.path = path;
        this.csv = csv;
    }

    /**
     * 打开输出文件（创建父目录并写好文件头）。
     *
     * @param format 仅 {@code csv} / {@code xlsx}（已由调用方校验）
     */
    static ExportFileWriter open(Path path, String format) throws IOException {
        Path parent = path.toAbsolutePath().getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        boolean csv = "csv".equals(format);
        ExportFileWriter w = new ExportFileWriter(path, csv);
        if (csv) {
            OutputStream os = Files.newOutputStream(path);
            os.write(0xEF);
            os.write(0xBB);
            os.write(0xBF);
            w.csvOut = new BufferedWriter(new OutputStreamWriter(os, StandardCharsets.UTF_8), 1 << 16);
        } else {
            w.zipOut = new ZipOutputStream(
                    new BufferedOutputStream(Files.newOutputStream(path), 1 << 16), StandardCharsets.UTF_8);
            w.zipOut.setLevel(Deflater.DEFAULT_COMPRESSION);
            w.writeXlsxPrologue();
        }
        return w;
    }

    /**
     * 追加一个结果块。首块带列名 → 写表头（空结果集只写表头）。
     *
     * @throws IllegalStateException XLSX 数据行超过 Excel 单表上限
     */
    void append(List<String> columns, List<List<String>> rows) throws IOException {
        List<String> cols = columns == null ? List.of() : columns;
        if (csv) {
            StringBuilder sb = new StringBuilder(1 << 16);
            if (!headerWritten && !cols.isEmpty()) {
                appendCsvRow(sb, cols);
                headerWritten = true;
            }
            for (List<String> row : rows) {
                appendCsvRow(sb, alignedCells(cols, row));
            }
            csvOut.write(sb.toString());
            csvOut.flush();
        } else {
            if (dataRows + rows.size() > XLSX_MAX_DATA_ROWS) {
                throw new IllegalStateException(
                        "导出数据超过 Excel 单表上限（1,048,576 行，含表头），请改用 CSV 格式导出");
            }
            StringBuilder sb = new StringBuilder(1 << 16);
            if (!headerWritten && !cols.isEmpty()) {
                appendXlsxRow(sb, 1, cols);
                headerWritten = true;
            }
            for (List<String> row : rows) {
                appendXlsxRow(sb, (int) dataRows + 2, alignedCells(cols, row));
                dataRows++;
            }
            writeSheetBytes(sb);
        }
    }

    /** 完成文件（CSV 收尾 / XLSX 补齐 sheet 尾部并结 zip）。可重复调用。 */
    @Override
    public void close() throws IOException {
        if (csvOut != null) {
            Writer w = csvOut;
            csvOut = null;
            w.close();
        }
        if (zipOut != null) {
            ZipOutputStream z = zipOut;
            zipOut = null;
            z.write("</sheetData></worksheet>".getBytes(StandardCharsets.UTF_8));
            z.closeEntry();
            z.finish();
            z.close();
        }
    }

    /** 写入文件名的扩展名（csv / xlsx）。 */
    String extension() {
        return csv ? "csv" : "xlsx";
    }

    Path path() {
        return path;
    }

    long dataRows() {
        return dataRows;
    }

    // ==================== CSV ====================

    /** 按列宽对齐（缺列补空、null → "NULL"，与引擎预览口径一致）。 */
    private static List<String> alignedCells(List<String> cols, List<String> row) {
        List<String> cells = new ArrayList<>(cols.size());
        for (int i = 0; i < cols.size(); i++) {
            String v = row != null && i < row.size() ? row.get(i) : null;
            cells.add(v == null ? "NULL" : v);
        }
        return cells;
    }

    private static void appendCsvRow(StringBuilder sb, List<String> cells) {
        for (int i = 0; i < cells.size(); i++) {
            if (i > 0) {
                sb.append(',');
            }
            String v = cells.get(i);
            if (v == null) {
                v = "";
            }
            boolean needQuote = v.contains(",") || v.contains("\"")
                    || v.contains("\n") || v.contains("\r");
            if (needQuote) {
                sb.append('"').append(v.replace("\"", "\"\"")).append('"');
            } else {
                sb.append(v);
            }
        }
        sb.append("\r\n");
    }

    // ==================== XLSX ====================

    /** 固定小条目（照抄 AiExportFormats 的最小 OOXML 模板），随后开 sheet 主条目写表头。 */
    private void writeXlsxPrologue() throws IOException {
        String contentTypes = """
                <?xml version="1.0" encoding="UTF-8" standalone="yes"?>
                <Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">
                <Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>
                <Default Extension="xml" ContentType="application/xml"/>
                <Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>
                <Override PartName="/xl/worksheets/sheet1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>
                <Override PartName="/xl/styles.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.styles+xml"/>
                </Types>
                """;
        String rels = """
                <?xml version="1.0" encoding="UTF-8" standalone="yes"?>
                <Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
                <Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/>
                </Relationships>
                """;
        String workbook = """
                <?xml version="1.0" encoding="UTF-8" standalone="yes"?>
                <workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">
                <sheets><sheet name="Sheet1" sheetId="1" r:id="rId1"/></sheets>
                </workbook>
                """;
        String workbookRels = """
                <?xml version="1.0" encoding="UTF-8" standalone="yes"?>
                <Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
                <Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/>
                <Relationship Id="rId2" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/styles" Target="styles.xml"/>
                </Relationships>
                """;
        String styles = """
                <?xml version="1.0" encoding="UTF-8" standalone="yes"?>
                <styleSheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">
                <fonts count="1"><font><sz val="11"/><name val="Calibri"/></font></fonts>
                <fills count="2"><fill><patternFill patternType="none"/></fill><fill><patternFill patternType="gray125"/></fill></fills>
                <borders count="1"><border><left/><right/><top/><bottom/><diagonal/></border></borders>
                <cellStyleXfs count="1"><xf numFmtId="0" fontId="0" fillId="0" borderId="0"/></cellStyleXfs>
                <cellXfs count="1"><xf numFmtId="0" fontId="0" fillId="0" borderId="0" xfId="0"/></cellXfs>
                <cellStyles count="1"><cellStyle name="Normal" xfId="0" builtinId="0"/></cellStyles>
                </styleSheet>
                """;
        putZipEntry("[Content_Types].xml", contentTypes);
        putZipEntry("_rels/.rels", rels);
        putZipEntry("xl/workbook.xml", workbook);
        putZipEntry("xl/_rels/workbook.xml.rels", workbookRels);
        putZipEntry("xl/styles.xml", styles);
        zipOut.putNextEntry(new ZipEntry("xl/worksheets/sheet1.xml"));
        zipOut.write(("<?xml version=\"1.0\" encoding=\"UTF-8\" standalone=\"yes\"?>"
                + "<worksheet xmlns=\"http://schemas.openxmlformats.org/spreadsheetml/2006/main\">"
                + "<sheetData>").getBytes(StandardCharsets.UTF_8));
    }

    private void putZipEntry(String name, String content) throws IOException {
        zipOut.putNextEntry(new ZipEntry(name));
        zipOut.write(content.getBytes(StandardCharsets.UTF_8));
        zipOut.closeEntry();
    }

    /** sheet 条目跨块连续写：不 closeEntry，让 zip 用数据描述符记录长度。 */
    private void writeSheetBytes(StringBuilder sb) throws IOException {
        if (sb.length() == 0) {
            return;
        }
        zipOut.write(sb.toString().getBytes(StandardCharsets.UTF_8));
    }

    private static void appendXlsxRow(StringBuilder sb, int rowNo, List<String> cells) {
        sb.append("<row r=\"").append(rowNo).append("\">");
        for (int i = 0; i < cells.size(); i++) {
            String ref = columnLetter(i) + rowNo;
            String v = cells.get(i);
            if (v == null || v.isEmpty()) {
                sb.append("<c r=\"").append(ref).append("\"/>");
                continue;
            }
            if (NUMERIC_CELL.matcher(v).matches()) {
                sb.append("<c r=\"").append(ref).append("\"><v>").append(v).append("</v></c>");
            } else {
                String text = v.length() > XLSX_MAX_CELL_CHARS
                        ? v.substring(0, XLSX_MAX_CELL_CHARS) : v;
                sb.append("<c r=\"").append(ref).append("\" t=\"inlineStr\"><is><t xml:space=\"preserve\">")
                        .append(esc(text)).append("</t></is></c>");
            }
        }
        sb.append("</row>");
    }

    private static String columnLetter(int index) {
        StringBuilder sb = new StringBuilder();
        int n = index;
        while (true) {
            sb.insert(0, (char) ('A' + n % 26));
            n = n / 26 - 1;
            if (n < 0) {
                break;
            }
        }
        return sb.toString();
    }

    private static String esc(String s) {
        if (s == null) {
            return "";
        }
        return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
                .replace("\"", "&quot;").replace("'", "&#39;");
    }
}
