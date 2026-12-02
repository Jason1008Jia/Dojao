package com.dojao.jdbc;

import com.dojao.core.rpc.QueryResponse;
import com.dojao.core.rpc.Row;
import com.google.protobuf.InvalidProtocolBufferException;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.flight.Result;

import java.sql.SQLException;
import java.util.Iterator;
import java.util.List;

/**
 * Flight doAction 的<b>分块结果流</b>：Master 对大结果 SELECT 按块回传（首块立即发、后续每
 * 10 万行一块），本类按需逐块拉取 —— 客户端消费速度即背压。
 *
 * <p><b>提前关闭必须「先取消、再抽干」</b>：只读首块就丢掉迭代器，Master 会卡在
 * {@code listener.onNext} 的 gRPC 背压上，查询永远收不了尾（WebUI 一直 running）。
 * {@link #close()} 先发 {@code cancel_query} 让 Master 停拉上游，再在守护线程里把剩余块
 * 抽干丢弃 —— 旧版 Master 没有取消动作时，抽干本身也能解除背压、让查询正常收尾。</p>
 */
final class DojaoResultStream {

    private final DojaoConnection connection;
    private final Iterator<Result> chunks;
    private final String queryId;
    /** 当前块（首块在构造时拉到：列头 + 可能已到的数据）。 */
    private QueryResponse current;
    /** 当前块内行游标（0-based），-1 = 尚未定位到行。 */
    private int rowIndex = -1;
    private boolean exhausted;
    private boolean closed;

    DojaoResultStream(DojaoConnection connection, Iterator<Result> chunks, String queryId)
            throws SQLException {
        this.connection = connection;
        this.chunks = chunks;
        this.queryId = queryId;
        if (!pullChunk()) {
            throw new SQLException("Master 未返回结果");
        }
    }

    List<com.dojao.core.rpc.Column> columns() {
        return current.getColumnsList();
    }

    String queryId() {
        return queryId;
    }

    /** 前进一行（跨块时自动拉下一块）；false = 结果已耗尽。 */
    boolean nextRow() throws SQLException {
        if (closed || exhausted) {
            return false;
        }
        while (true) {
            if (current != null && rowIndex + 1 < current.getRowsCount()) {
                rowIndex++;
                return true;
            }
            if (!pullChunk()) {
                exhausted = true;
                rowIndex = -1;
                return false;
            }
            rowIndex = -1;
        }
    }

    /** 当前行第 {@code columnIndex} 列的值（JDBC 1-based）。 */
    String value(int columnIndex) throws SQLException {
        if (rowIndex < 0 || current == null) {
            throw new SQLException("Invalid cursor position: call next() first");
        }
        Row row = current.getRows(rowIndex);
        if (columnIndex < 1 || columnIndex > row.getValuesCount()) {
            throw new SQLException("Column index out of range: " + columnIndex);
        }
        return row.getValues(columnIndex - 1);
    }

    /**
     * 关闭结果流。未读完时先发取消，再后台抽干剩余块（见类注释：不抽干 Master 永远收不了尾）。
     * 读到底（exhausted）则什么都不做 —— gRPC 流已自然结束。
     */
    void close() {
        if (closed) {
            return;
        }
        closed = true;
        if (exhausted) {
            return;
        }
        connection.sendCancel(queryId);
        Thread drain = new Thread(this::drainQuietly, "dojao-flight-drain-" + queryId);
        drain.setDaemon(true);
        drain.start();
    }

    /** 后台把剩余块抽干丢弃：取消未生效（旧版 Master）时，抽干也能让查询正常收尾。 */
    private void drainQuietly() {
        try {
            while (chunks.hasNext()) {
                chunks.next();
            }
        } catch (Exception ignored) {
            // 连接已关闭 / 流已中断：抽干失败不影响客户端
        }
    }

    /** 拉下一块到 {@link #current}；false = 流已结束。 */
    private boolean pullChunk() throws SQLException {
        try {
            if (!chunks.hasNext()) {
                return false;
            }
            current = QueryResponse.parseFrom(chunks.next().getBody());
            return true;
        } catch (FlightRuntimeException e) {
            throw new SQLException("Query execution failed: " + e.status().description(), e);
        } catch (InvalidProtocolBufferException e) {
            throw new SQLException("Master 返回了无法解析的响应体", e);
        }
    }
}
