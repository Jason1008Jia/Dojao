package com.dojao.jdbc;

import com.dojao.core.rpc.FlightActions;
import org.apache.arrow.flight.Action;
import org.apache.arrow.flight.ActionType;
import org.apache.arrow.flight.CallOptions;
import org.apache.arrow.flight.FlightClient;
import org.apache.arrow.flight.Result;
import org.apache.arrow.memory.BufferAllocator;

import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.util.Iterator;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;

/**
 * JDBC Connection 实现，持有到 Master 的 Arrow Flight 客户端。
 *
 * <p>MVP: auto-commit 始终为 true，read-only，不支持事务。</p>
 */
public class DojaoConnection implements Connection {

    final FlightClient client;
    final BufferAllocator allocator;
    final String url;
    private final Properties clientInfo;
    private volatile String catalog;
    private volatile String schema;
    private boolean closed;

    DojaoConnection(FlightClient client, BufferAllocator allocator,
                    String url, Properties clientInfo) {
        this.client = client;
        this.allocator = allocator;
        this.url = url;
        this.clientInfo = new Properties(clientInfo);
    }

    FlightClient client() { return client; }

    // ==================== Statements ====================

    @Override
    public Statement createStatement() throws SQLException {
        checkClosed();
        return new DojaoStatement(this);
    }

    @Override
    public PreparedStatement prepareStatement(String sql) throws SQLException {
        checkClosed();
        return new DojaoPreparedStatement(this, sql);
    }

    // ==================== Close ====================

    @Override
    public void close() throws SQLException {
        if (!closed) {
            try {
                client.close();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                allocator.close();
            }
            closed = true;
        }
    }

    @Override
    public boolean isClosed() { return closed; }

    /**
     * 通过一次 {@code listActions} RPC 真实探测服务器可达性。
     *
     * @param timeout 秒；&lt;= 0 表示不设置额外超时
     */
    @Override
    public boolean isValid(int timeout) {
        if (closed) {
            return false;
        }
        try {
            Iterable<ActionType> actions = timeout > 0
                    ? client.listActions(CallOptions.timeout(timeout, TimeUnit.SECONDS))
                    : client.listActions();
            // 只要 RPC 成功返回即视为可达；Dojao master 会声明 execute_query
            for (ActionType action : actions) {
                if (FlightActions.EXECUTE_QUERY.equals(action.getType())) {
                    return true;
                }
            }
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    // ==================== Metadata ====================

    @Override
    public DatabaseMetaData getMetaData() {
        return new DojaoDatabaseMetaData(this);
    }

    // ==================== Auto-commit (always true) ====================

    @Override
    public boolean getAutoCommit() { return true; }

    @Override
    public void setAutoCommit(boolean autoCommit) { /* no-op */ }

    // ==================== Read-only (always true) ====================

    @Override
    public boolean isReadOnly() { return true; }

    @Override
    public void setReadOnly(boolean readOnly) { /* no-op */ }

    // ==================== Client Info ====================

    @Override
    public Properties getClientInfo() { return new Properties(clientInfo); }

    @Override
    public void setClientInfo(Properties props) {
        clientInfo.clear();
        if (props != null) clientInfo.putAll(props);
    }

    @Override
    public String getClientInfo(String name) { return clientInfo.getProperty(name); }

    @Override
    public void setClientInfo(String name, String value) { clientInfo.setProperty(name, value); }

    // ==================== Catalog / Schema ====================
    // 只在客户端记录，**不**给服务端发 USE：Master 的 currentCatalog/currentSchema 是全局状态
    // （USE 影响所有连接），按连接切换会串污染 WebUI / 其他客户端。三段名请用
    // catalog.schema.table 全限定引用（驱动支持，见 DojaoDatabaseMetaData 能力标志）。

    @Override public String getCatalog() { return catalog; }
    @Override public void setCatalog(String catalog) { this.catalog = catalog; }
    @Override public String getSchema() { return schema; }
    @Override public void setSchema(String schema) { this.schema = schema; }

    /**
     * 发送 {@code cancel_query}（best-effort）：请求体 = queryId，响应体 "OK" / "NOT_FOUND"。
     * 取消方不因通知失败而报错 —— 旧版 Master 未实现该 action / 连接已关闭都静默，
     * 由结果流关闭时的「后台抽干」兜底解除背压。
     */
    void sendCancel(String queryId) {
        try {
            Iterator<Result> reply = client.doAction(
                    new Action(FlightActions.CANCEL_QUERY, queryId.getBytes(StandardCharsets.UTF_8)),
                    CallOptions.timeout(5, TimeUnit.SECONDS));
            while (reply.hasNext()) {
                reply.next();
            }
        } catch (Exception ignored) {
            // best-effort
        }
    }

    // ==================== Native SQL ====================

    @Override
    public String nativeSQL(String sql) { return sql; }

    // ==================== Unsupported ====================

    @Override public void commit() throws SQLException { throw notSupported(); }
    @Override public void rollback() throws SQLException { throw notSupported(); }
    @Override public void rollback(Savepoint s) throws SQLException { throw notSupported(); }
    @Override public Savepoint setSavepoint() throws SQLException { throw notSupported(); }
    @Override public Savepoint setSavepoint(String name) throws SQLException { throw notSupported(); }
    @Override public void releaseSavepoint(Savepoint s) throws SQLException { throw notSupported(); }
    @Override public int getTransactionIsolation() { return TRANSACTION_NONE; }
    @Override public void setTransactionIsolation(int level) throws SQLException { throw notSupported(); }
    @Override public int getHoldability() { return ResultSet.CLOSE_CURSORS_AT_COMMIT; }
    @Override public void setHoldability(int holdability) throws SQLException { throw notSupported(); }
    @Override public Statement createStatement(int rt, int rc) throws SQLException { throw notSupported(); }
    @Override public Statement createStatement(int rt, int rc, int rh) throws SQLException { throw notSupported(); }
    @Override public PreparedStatement prepareStatement(String sql, int rt, int rc) throws SQLException { throw notSupported(); }
    @Override public PreparedStatement prepareStatement(String sql, int rt, int rc, int rh) throws SQLException { throw notSupported(); }
    @Override public PreparedStatement prepareStatement(String sql, int autoGeneratedKeys) throws SQLException { throw notSupported(); }
    @Override public PreparedStatement prepareStatement(String sql, int[] columnIndexes) throws SQLException { throw notSupported(); }
    @Override public PreparedStatement prepareStatement(String sql, String[] columnNames) throws SQLException { throw notSupported(); }
    @Override public CallableStatement prepareCall(String sql) throws SQLException { throw notSupported(); }
    @Override public CallableStatement prepareCall(String sql, int rt, int rc) throws SQLException { throw notSupported(); }
    @Override public CallableStatement prepareCall(String sql, int rt, int rc, int rh) throws SQLException { throw notSupported(); }
    @Override public Clob createClob() throws SQLException { throw notSupported(); }
    @Override public Blob createBlob() throws SQLException { throw notSupported(); }
    @Override public NClob createNClob() throws SQLException { throw notSupported(); }
    @Override public SQLXML createSQLXML() throws SQLException { throw notSupported(); }
    @Override public Array createArrayOf(String typeName, Object[] elements) throws SQLException { throw notSupported(); }
    @Override public Struct createStruct(String typeName, Object[] attributes) throws SQLException { throw notSupported(); }
    @Override public Map<String, Class<?>> getTypeMap() { return Map.of(); }
    @Override public void setTypeMap(Map<String, Class<?>> map) { /* no-op */ }
    @Override public void setNetworkTimeout(Executor executor, int ms) { /* no-op */ }
    @Override public int getNetworkTimeout() { return 0; }
    @Override public void abort(Executor executor) { closeQuietly(); }
    @Override public SQLWarning getWarnings() { return null; }
    @Override public void clearWarnings() { /* no-op */ }
    @Override public <T> T unwrap(Class<T> iface) throws SQLException { throw notSupported(); }
    @Override public boolean isWrapperFor(Class<?> iface) { return false; }

    // ==================== Internal ====================

    private void checkClosed() throws SQLException {
        if (closed) throw new SQLException("Connection is closed");
    }

    private void closeQuietly() {
        try { close(); } catch (SQLException ignored) { /* quiet */ }
    }

    static SQLException notSupported() {
        return new SQLFeatureNotSupportedException("Not supported by Dojao JDBC Driver");
    }
}
