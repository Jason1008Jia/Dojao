package com.dojao.jdbc;

import com.dojao.core.rpc.FlightActions;
import com.dojao.core.rpc.QueryRequest;
import org.apache.arrow.flight.Action;
import org.apache.arrow.flight.CallOptions;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.flight.Result;

import java.sql.*;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Iterator;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * JDBC Statement 实现，通过 Arrow Flight（doAction "execute_query"）将 SQL 发送到 Master。
 *
 * <p>结果<b>分块流式</b>消费：{@link DojaoResultSet#next()} 按需拉取下一块（客户端消费速度即
 * 背压），不再"只读首块就收工"。提前关闭结果集 / {@link #cancel()} 会发 {@code cancel_query}，
 * 让 Master 停止拉取上游并收尾 —— 否则查询会永远停在 RUNNING。</p>
 */
public class DojaoStatement implements Statement {

    /** 与 Master 自动生成的 queryId 同构：yyyyMMddHHmmss_UUID（可排序 + 并发唯一）。 */
    private static final DateTimeFormatter QUERY_ID_TIMESTAMP =
            DateTimeFormatter.ofPattern("yyyyMMddHHmmss");

    final DojaoConnection connection;
    DojaoResultSet currentResultSet;
    int updateCount = -1;
    boolean closed;
    int maxRows;
    int queryTimeout;
    /** 最近一次执行的 queryId：{@link #cancel()} 按它下发取消（执行前就置好，规划期也能取消）。 */
    private volatile String activeQueryId;

    DojaoStatement(DojaoConnection connection) {
        this.connection = connection;
    }

    // ==================== executeQuery ====================

    @Override
    public ResultSet executeQuery(String sql) throws SQLException {
        checkClosed();
        closeCurrentResultSet();
        currentResultSet = openQuery(sql);
        updateCount = -1;
        return currentResultSet;
    }

    // ==================== execute ====================

    @Override
    public boolean execute(String sql) throws SQLException {
        checkClosed();
        closeCurrentResultSet();
        currentResultSet = openQuery(sql);
        updateCount = -1;
        return true;
    }

    // ==================== executeUpdate ====================

    @Override
    public int executeUpdate(String sql) throws SQLException {
        execute(sql);
        updateCount = 0;
        return updateCount;
    }

    // ==================== Batch ====================

    @Override
    public int[] executeBatch() throws SQLException { throw DojaoConnection.notSupported(); }
    @Override
    public void addBatch(String sql) throws SQLException { throw DojaoConnection.notSupported(); }
    @Override
    public void clearBatch() { /* no-op */ }

    // ==================== Results ====================

    @Override public ResultSet getResultSet() { return currentResultSet; }
    @Override public int getUpdateCount() { return updateCount; }

    @Override
    public boolean getMoreResults() throws SQLException {
        closeCurrentResultSet();
        return false;
    }

    @Override public boolean getMoreResults(int current) throws SQLException { return getMoreResults(); }
    @Override public ResultSet getGeneratedKeys() throws SQLException { throw DojaoConnection.notSupported(); }

    // ==================== Close ====================

    @Override
    public void close() throws SQLException {
        closeCurrentResultSet();
        closed = true;
    }

    @Override public boolean isClosed() { return closed; }

    // ==================== Settings ====================

    @Override public void setMaxFieldSize(int max) { /* no-op */ }
    @Override public int getMaxFieldSize() { return 0; }
    @Override public int getMaxRows() { return maxRows; }
    @Override public void setMaxRows(int max) { this.maxRows = max; }
    @Override public int getQueryTimeout() { return queryTimeout; }
    @Override public void setQueryTimeout(int seconds) { this.queryTimeout = seconds; }

    /**
     * 取消正在执行的查询：发 {@code cancel_query}（best-effort，异常静默）。queryId 在执行入口
     * 就预先生成并随请求下发，因此规划期（尚无任何结果块）也能取消。
     */
    @Override
    public void cancel() {
        String queryId = activeQueryId;
        if (queryId != null) {
            connection.sendCancel(queryId);
        }
    }
    @Override public void setCursorName(String name) { /* no-op */ }
    @Override public void setEscapeProcessing(boolean enable) { /* no-op */ }
    @Override public int getFetchDirection() { return ResultSet.FETCH_FORWARD; }
    @Override public void setFetchDirection(int direction) { /* no-op */ }
    @Override public int getFetchSize() { return 0; }
    @Override public void setFetchSize(int rows) { /* no-op */ }
    @Override public boolean isPoolable() { return false; }
    @Override public void setPoolable(boolean poolable) { /* no-op */ }
    @Override public void closeOnCompletion() { /* no-op */ }
    @Override public boolean isCloseOnCompletion() { return false; }
    @Override public int getResultSetHoldability() { return ResultSet.CLOSE_CURSORS_AT_COMMIT; }
    @Override public int getResultSetType() { return ResultSet.TYPE_FORWARD_ONLY; }
    @Override public int getResultSetConcurrency() { return ResultSet.CONCUR_READ_ONLY; }

    // ==================== Connection ====================

    @Override public Connection getConnection() { return connection; }
    @Override public SQLWarning getWarnings() { return null; }
    @Override public void clearWarnings() { /* no-op */ }

    // ==================== Unsupported overloads ====================

    @Override public boolean execute(String sql, int autoGeneratedKeys) throws SQLException { throw DojaoConnection.notSupported(); }
    @Override public boolean execute(String sql, int[] columnIndexes) throws SQLException { throw DojaoConnection.notSupported(); }
    @Override public boolean execute(String sql, String[] columnNames) throws SQLException { throw DojaoConnection.notSupported(); }
    @Override public int executeUpdate(String sql, int autoGeneratedKeys) throws SQLException { throw DojaoConnection.notSupported(); }
    @Override public int executeUpdate(String sql, int[] columnIndexes) throws SQLException { throw DojaoConnection.notSupported(); }
    @Override public int executeUpdate(String sql, String[] columnNames) throws SQLException { throw DojaoConnection.notSupported(); }

    @Override public <T> T unwrap(Class<T> iface) throws SQLException { throw DojaoConnection.notSupported(); }
    @Override public boolean isWrapperFor(Class<?> iface) { return false; }

    // ==================== Internal ====================

    /**
     * 提交查询并打开结果流：预生成 queryId（提交即知 ID，可立即取消）+ 首块立即拉回（列头就绪，
     * 后续块随 {@link ResultSet#next()} 按需拉取）。queryTimeout &gt; 0 时作为整个调用的截止时间。
     */
    private DojaoResultSet openQuery(String sql) throws SQLException {
        String queryId = LocalDateTime.now().format(QUERY_ID_TIMESTAMP) + "_" + UUID.randomUUID();
        activeQueryId = queryId;
        QueryRequest request = QueryRequest.newBuilder().setSql(sql).setQueryId(queryId).build();
        Iterator<Result> chunks;
        try {
            Action action = new Action(FlightActions.EXECUTE_QUERY, request.toByteArray());
            chunks = queryTimeout > 0
                    ? connection.client().doAction(action,
                            CallOptions.timeout(queryTimeout, TimeUnit.SECONDS))
                    : connection.client().doAction(action);
        } catch (FlightRuntimeException e) {
            throw new SQLException("Query execution failed: " + e.status().description(), e);
        }
        DojaoResultStream stream = new DojaoResultStream(connection, chunks, queryId);
        return new DojaoResultSet(this, stream, maxRows);
    }

    void closeCurrentResultSet() {
        if (currentResultSet != null) {
            currentResultSet.close();
            currentResultSet = null;
        }
    }

    void checkClosed() throws SQLException {
        if (closed) throw new SQLException("Statement is closed");
    }
}
