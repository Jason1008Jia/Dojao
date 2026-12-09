package com.dojao.connector.clickhouse;

import com.dojao.common.config.CommonConfig;
import com.dojao.common.data.Page;
import com.dojao.common.memory.NodeMemory;
import com.dojao.spi.bean.*;
import com.dojao.spi.service.DojaoConnector;
import com.dojao.spi.service.OverwriteEnable;
import com.dojao.spi.util.ArrowJdbcValues;
import com.dojao.spi.util.JdbcArrowConverter;
import com.dojao.spi.util.JdbcSizeEstimator;
import com.dojao.spi.util.NestedTypeSupport;
import com.dojao.spi.util.SqlFunctionRenames;
import com.dojao.spi.util.SqlIdentifiers;
import com.dojao.spi.util.VarcharMapping;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.ListVector;
import org.apache.arrow.vector.complex.MapVector;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.util.Text;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.*;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

/**
 * ClickHouse 连接器，通过 ClickHouse JDBC 实现 {@link DojaoConnector} 接口。
 *
 * <p>层级映射：
 * <ul>
 *   <li>catalog → JDBC 连接 URL 对应的 ClickHouse 实例（可配置名称，默认 "clickhouse"）</li>
 *   <li>schema  → ClickHouse 的 DATABASE（system.databases）</li>
 *   <li>table   → ClickHouse 表（system.tables）</li>
 *   <li>column  → ClickHouse 列（system.columns，type 保留 Nullable(...) / Decimal(p, s) 等原始类型）</li>
 * </ul>
 *
 * <p>标识符一律用反引号转义（ClickHouse 支持反引号 / 双引号，反引号与 MySQL 风格一致）。
 *
 * @author jiaxin
 * @version 1.0
 * @date 2026/10/1
 */
public class ClickHouseConnector implements DojaoConnector, OverwriteEnable {

    private static final Logger LOG = LoggerFactory.getLogger(ClickHouseConnector.class);

    /**
     * 读查询的服务端块大小上限（{@code SETTINGS max_block_size}）。
     *
     * <p>CK 服务端按块返回结果，块大小默认 65409 行；宽行表（如 ES 原始 JSON 存 {@code String}）
     * 一块就可能几百 MB，JDBC 驱动按块解码时直接 {@code OutOfMemoryError: Java heap space}。
     * 压到 4096 行让驱动与转换器的临时内存都跟着受控 —— {@code setFetchSize} 只能给驱动提示，
     * 真正决定块大小的是服务端这个设置。</p>
     */
    private static final int READ_MAX_BLOCK_SIZE = 4096;

    /**
     * 读方向一致性设置（{@code SETTINGS} 子句中的<b>一项</b>，不含前后逗号 —— 多设置项拼接
     * 由调用方加 {@code ", "}）。
     *
     * <p>CK 的 Distributed 表默认按负载随机挑副本：同一张表的「范围探测（MIN/MAX）」
     * 与数据分片可能落在<b>不同状态的副本</b>上 —— 探测算出的上界偏小，超出部分的分片
     * 不存在，扫描<b>静默少行</b>（反连接 {@code WHERE b.pid IS NULL} 会把存在的数据
     * 误报成对端缺失，线上已出现过该事故）。{@code load_balancing='in_order'} 固定按
     * 配置顺序取副本，保证同一连接上的探测与所有分片读到同一份视图。</p>
     *
     * <p><b>严禁把设置项作为裸逗号拼进 FROM 子句</b>：历史事故中常量自带前导逗号，
     * 拼出 {@code FROM t, load_balancing='in_order'}，ClickHouse 把逗号后内容当作第二张表
     * 解析 → {@code Code: 62 SYNTAX_ERROR}，所有跨源 JOIN 100% 失败（纯优化性质的探测
     * 让整个查询 fail）。</p>
     *
     * <p>注意：这不能消除<b>异步复制本身</b>的滞后窗口（刚写入 b 的数据此时去反连接仍可能
     * 读不到）。需要「读己之写」时应在集群侧开启 quorum 写入 / sequential consistency。
     * 非 Replicated 表 / 单机 CK 上该设置无副作用。</p>
     */
    private static final String READ_CONSISTENCY_SETTINGS = "load_balancing='in_order'";

    /** 此连接器的 catalog 名称（对外暴露的 catalog 标识）。 */
    private final String catalogName;

    /** JDBC 连接信息。 */
    private final String jdbcUrl;
    private final String username;
    private final String password;

    /** 缓存：dbName → List<Table>。 */
    private final Map<String, List<Table>> tableCache = new ConcurrentHashMap<>();
    /** 缓存：dbName.tableName → List<Column>。 */
    private final Map<String, List<Column>> columnCache = new ConcurrentHashMap<>();

    /** 元数据缓存是否已过期。 */
    private volatile boolean cacheDirty = true;

    /**
     * 表统计短 TTL 缓存 —— <b>进程内静态共享</b>，跨 {@link #copy()} 实例生效。
     *
     * <p>Master 的 {@code ConnectorProvider} 每次取连接器都返回 {@code copy()}（新实例），实例级
     * 缓存对同一次查询里的多次探查完全无效。而 {@code getTableStats} 一次要 3~4 次 JDBC 往返
     * （system.tables + EXPLAIN ESTIMATE + 采样读 + system.columns），规划期并行度决策、
     * Scan 进度分母、join 选型会反复探查同一批表 —— 远端 ClickHouse 上这就是「提交后算子
     * 迟迟不展开」的数秒耗时。</p>
     *
     * <p>统计只用于并行度 / 算法选型 / 进度条，<b>不影响正确性</b>；60 秒 TTL 内复用快照可接受。</p>
     */
    private static final long STATS_CACHE_TTL_NANOS = java.util.concurrent.TimeUnit.SECONDS.toNanos(60);
    private static final int STATS_CACHE_MAX_ENTRIES = 1024;
    private static final ConcurrentHashMap<String, CachedTableStats> STATS_CACHE = new ConcurrentHashMap<>();
    private static final ConcurrentHashMap<String, CachedBytes> BYTES_CACHE = new ConcurrentHashMap<>();
    private static final ConcurrentHashMap<String, CachedExpand> EXPAND_CACHE = new ConcurrentHashMap<>();

    private record CachedTableStats(long stampNanos, TableStats stats) {
    }

    private record CachedBytes(long stampNanos, long bytes) {
    }

    private record CachedExpand(long stampNanos, double ratio) {
    }

    /** Arrow 内存分配器，用于 JDBC → Arrow 转换。 */
    private final BufferAllocator allocator;

    /** 集群建表布局（是否分布式建表 / 集群名 / 引擎等）；默认单表本地建表。 */
    private final ClusterLayout layout;

    /**
     * 建表布局（catalog 级配置）。
     *
     * @param cluster           集群名（如 {@code ch_cluster}），分布式建表时必填
     * @param distributed       {@code true} 时同时在 view 库与 local 库建表（{@code ON CLUSTER}）
     * @param engine            本地表引擎，默认 {@code MergeTree}
     * @param localSchemaSuffix local 库后缀，默认 {@code _LOCAL}（{@code ADS} → {@code ADS_LOCAL}）
     * @param orderBy           本地表 ORDER BY 表达式；空则取第一个非容器列
     * @param partitionBy       本地表 PARTITION BY 表达式；空则在存在 {@code data_insert_time} 时自动用
     *                          {@code toYYYYMMDD(data_insert_time)}
     * @param shardingKey       Distributed 分片表达式；空则按第一个非容器列自动生成
     */
    public record ClusterLayout(String cluster, boolean distributed, String engine,
                                String localSchemaSuffix, String orderBy,
                                String partitionBy, String shardingKey) {

        public static final String DEFAULT_ENGINE = "MergeTree";
        public static final String DEFAULT_LOCAL_SUFFIX = "_LOCAL";

        /** 默认：单表本地建表（非分布式）。 */
        public static final ClusterLayout LOCAL_ONLY =
                new ClusterLayout(null, false, DEFAULT_ENGINE, DEFAULT_LOCAL_SUFFIX, null, null, null);

        public ClusterLayout {
            engine = (engine == null || engine.isBlank()) ? DEFAULT_ENGINE : engine.trim();
            localSchemaSuffix = (localSchemaSuffix == null || localSchemaSuffix.isBlank())
                    ? DEFAULT_LOCAL_SUFFIX : localSchemaSuffix.trim();
            cluster = blankToNull(cluster);
            orderBy = blankToNull(orderBy);
            partitionBy = blankToNull(partitionBy);
            shardingKey = blankToNull(shardingKey);
        }

        private static String blankToNull(String s) {
            return s == null || s.isBlank() ? null : s.trim();
        }

        /** 对应的 local 库名：{@code schema + localSchemaSuffix}。 */
        public String localSchema(String schema) {
            return schema + localSchemaSuffix;
        }

        public static ClusterLayout nonDistributed(String engine) {
            return new ClusterLayout(null, false, engine, DEFAULT_LOCAL_SUFFIX, null, null, null);
        }
    }

    // ==================== 游标状态（多页读取） ====================
    private Connection readConnection;
    private PreparedStatement readPreparedStatement;
    private ResultSet readResultSet;
    private JdbcArrowConverter readConverter;
    private String activeReadSql;

    public ClickHouseConnector(String catalogName, String jdbcUrl, String username, String password) {
        this(catalogName, jdbcUrl, username, password,
                NodeMemory.shared().newChildAllocator("connector/clickhouse", 0));
    }

    public ClickHouseConnector(String catalogName, String jdbcUrl, String username, String password,
                               BufferAllocator allocator) {
        this(catalogName, jdbcUrl, username, password, allocator, ClusterLayout.LOCAL_ONLY);
    }

    public ClickHouseConnector(String catalogName, String jdbcUrl, String username, String password,
                               ClusterLayout layout) {
        this(catalogName, jdbcUrl, username, password,
                NodeMemory.shared().newChildAllocator("connector/clickhouse", 0), layout);
    }

    public ClickHouseConnector(String catalogName, String jdbcUrl, String username, String password,
                               BufferAllocator allocator, ClusterLayout layout) {
        this.catalogName = catalogName;
        this.jdbcUrl = jdbcUrl;
        this.username = username;
        this.password = password;
        this.allocator = allocator;
        this.layout = layout == null ? ClusterLayout.LOCAL_ONLY : layout;
    }

    public ClickHouseConnector(String jdbcUrl, String username, String password) {
        this("clickhouse", jdbcUrl, username, password);
    }

    // ==================== Public getters ====================

    public String getCatalogName() { return catalogName; }
    public String getJdbcUrl() { return jdbcUrl; }
    public String getUsername() { return username; }
    public String getPassword() { return password; }
    public ClusterLayout getLayout() { return layout; }

    /**
     * 独立副本：JDBC 游标状态挂在连接器实例上（{@link #read} 连续调用接着上次读），
     * 并行扫描必须每分区一个实例，因此覆写 SPI 的 {@link DojaoConnector#copy()}。
     */
    @Override
    public ClickHouseConnector copy() {
        return new ClickHouseConnector(catalogName, jdbcUrl, username, password,
                NodeMemory.shared().newChildAllocator("connector/clickhouse", 0), layout);
    }

    // ==================== Connection ====================

    private Connection getConnection() throws SQLException {
        return DriverManager.getConnection(jdbcUrl, username, password);
    }

    /**
     * 连接性探针：用当前 URL / 账号<b>真的建一次连接</b>（引擎在 CREATE CATALOG 落库前调用，
     * 连不上就不入库）。只做一次 {@code isValid} 握手，不去枚举元数据。
     */
    @Override
    public void probeConnectivity(String catalog) {
        String who = "无法连接到数据源 " + catalog + "（" + jdbcUrl + "）：";
        // 不用 Connection.isValid：clickhouse-jdbc 的实现是发 HTTP 健康检查 /ping，
        // 部分网关只放行/鉴权真实查询路径，/ping 失败但查询可用（反过来也可能）。
        // 这里执行一次真实的最小查询，异常原样带出，用户才能看到 Access denied / Unknown database 等真因。
        try (Connection conn = getConnection();
             Statement st = conn.createStatement()) {
            try {
                st.setQueryTimeout(10);
            } catch (SQLException ignored) {
                // 驱动不支持查询超时则忽略，不影响正常探测
            }
            try (ResultSet rs = st.executeQuery("SELECT 1")) {
                if (!rs.next()) {
                    throw new RuntimeException(who + "连接校验未返回结果");
                }
            }
        } catch (SQLException e) {
            throw new RuntimeException(who + e.getMessage(), e);
        }
    }

    // ==================== Catalog ====================

    @Override
    public boolean catalogExists(String catalog) {
        return this.catalogName.equals(catalog);
    }

    @Override
    public Optional<Catalog> getCatalog(String catalog) {
        if (!catalogExists(catalog)) return Optional.empty();
        return Optional.of(new Catalog(catalogName, "clickhouse", Map.of("url", jdbcUrl), null, null));
    }

    @Override
    public List<String> listCatalogs() {
        return List.of(catalogName);
    }

    // ==================== Schema（= ClickHouse DATABASE） ====================

    @Override
    public boolean schemaExists(String catalog, String schema) {
        if (!catalogExists(catalog)) return false;
        try (Connection conn = getConnection();
             PreparedStatement ps = conn.prepareStatement(
                     "SELECT 1 FROM system.databases WHERE name = ?")) {
            ps.setString(1, schema);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        } catch (SQLException e) {
            throw new RuntimeException("Failed to check schema existence: " + schema, e);
        }
    }

    @Override
    public Optional<Schema> getSchema(String catalog, String schema) {
        if (!schemaExists(catalog, schema)) return Optional.empty();
        return Optional.of(new Schema(catalog, schema, Map.of()));
    }

    @Override
    public List<String> listSchemas(String catalog) {
        if (!catalogExists(catalog)) return List.of();
        List<String> schemas = new ArrayList<>();
        try (Connection conn = getConnection();
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(
                     "SELECT name FROM system.databases ORDER BY name")) {
            while (rs.next()) {
                schemas.add(rs.getString("name"));
            }
        } catch (SQLException e) {
            throw new RuntimeException("Failed to list schemas", e);
        }
        return schemas;
    }

    // ==================== Table ====================

    @Override
    public boolean tableExists(String catalog, String schema, String table) {
        if (!catalogExists(catalog)) return false;
        try (Connection conn = getConnection();
             PreparedStatement ps = conn.prepareStatement(
                     "SELECT 1 FROM system.tables WHERE database = ? AND name = ?")) {
            ps.setString(1, schema);
            ps.setString(2, table);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        } catch (SQLException e) {
            throw new RuntimeException(e.getMessage(), e);
        }
    }

    @Override
    public Optional<Table> getTable(String catalog, String schema, String table) {
        List<Column> columns = getTableColumns(catalog, schema, table);
        if (columns.isEmpty() && !tableExists(catalog, schema, table)) {
            return Optional.empty();
        }
        return Optional.of(new Table(
                catalog, schema, table,
                columns,
                getTableProperties(schema, table),
                getTableComment(schema, table)
        ));
    }

    @Override
    public List<Column> getTableColumns(String catalog, String schema, String tableName) {
        if (!catalogExists(catalog)) return List.of();

        String cacheKey = schema + "." + tableName;
        if (!cacheDirty && columnCache.containsKey(cacheKey)) {
            return columnCache.get(cacheKey);
        }

        List<Column> columns = new ArrayList<>();
        try (Connection conn = getConnection();
             PreparedStatement ps = conn.prepareStatement(
                     "SELECT name, type, default_expression, comment"
                     + " FROM system.columns"
                     + " WHERE database = ? AND table = ?"
                     + " ORDER BY position")) {
            ps.setString(1, schema);
            ps.setString(2, tableName);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String name = rs.getString("name");
                    String dataType = rs.getString("type");       // 如 Nullable(Int32) / Decimal(10, 2)
                    String defaultValue = rs.getString("default_expression");
                    String comment = rs.getString("comment");
                    // ClickHouse 列类型以 Nullable(...) 标注可空；无 Nullable 包装即 NOT NULL
                    boolean nullable = dataType != null && dataType.startsWith("Nullable(");

                    columns.add(new Column(
                            name, dataType,
                            comment != null && !comment.isEmpty() ? comment : null,
                            defaultValue,
                            nullable
                    ));
                }
            }
        } catch (SQLException e) {
            throw new RuntimeException(
                    "Failed to get columns for: " + schema + "." + tableName, e);
        }

        columnCache.put(cacheKey, columns);
        return columns;
    }

    // ==================== Dojao 类型映射 ====================

    private static final Map<String, DojaoType> CH_TYPE_MAPPING = new LinkedHashMap<>();

    static {
        // 布尔
        CH_TYPE_MAPPING.put("bool", DojaoType.BOOLEAN);
        CH_TYPE_MAPPING.put("boolean", DojaoType.BOOLEAN);
        // 有符号整数
        CH_TYPE_MAPPING.put("int8", DojaoType.TINYINT);
        CH_TYPE_MAPPING.put("int16", DojaoType.SMALLINT);
        CH_TYPE_MAPPING.put("int32", DojaoType.INT);
        CH_TYPE_MAPPING.put("int64", DojaoType.BIGINT);
        CH_TYPE_MAPPING.put("int128", DojaoType.BIGINT);
        CH_TYPE_MAPPING.put("int256", DojaoType.BIGINT);
        // 无符号整数（按位宽升级到有符号，避免溢出）
        CH_TYPE_MAPPING.put("uint8", DojaoType.SMALLINT);
        CH_TYPE_MAPPING.put("uint16", DojaoType.INT);
        CH_TYPE_MAPPING.put("uint32", DojaoType.BIGINT);
        CH_TYPE_MAPPING.put("uint64", DojaoType.BIGINT);
        CH_TYPE_MAPPING.put("uint128", DojaoType.BIGINT);
        CH_TYPE_MAPPING.put("uint256", DojaoType.BIGINT);
        // 浮点
        CH_TYPE_MAPPING.put("float32", DojaoType.FLOAT);
        CH_TYPE_MAPPING.put("float64", DojaoType.DOUBLE);
        // 定点
        CH_TYPE_MAPPING.put("decimal", DojaoType.DECIMAL);
        CH_TYPE_MAPPING.put("decimal32", DojaoType.DECIMAL);
        CH_TYPE_MAPPING.put("decimal64", DojaoType.DECIMAL);
        CH_TYPE_MAPPING.put("decimal128", DojaoType.DECIMAL);
        CH_TYPE_MAPPING.put("decimal256", DojaoType.DECIMAL);
        // 字符串
        CH_TYPE_MAPPING.put("string", DojaoType.STRING);
        CH_TYPE_MAPPING.put("fixedstring", DojaoType.STRING);
        CH_TYPE_MAPPING.put("uuid", DojaoType.STRING);
        CH_TYPE_MAPPING.put("ipv4", DojaoType.STRING);
        CH_TYPE_MAPPING.put("ipv6", DojaoType.STRING);
        CH_TYPE_MAPPING.put("enum8", DojaoType.STRING);
        CH_TYPE_MAPPING.put("enum16", DojaoType.STRING);
        // 日期/时间
        CH_TYPE_MAPPING.put("date", DojaoType.DATE);
        CH_TYPE_MAPPING.put("date32", DojaoType.DATE);
        CH_TYPE_MAPPING.put("datetime", DojaoType.DATETIME);
        CH_TYPE_MAPPING.put("datetime32", DojaoType.DATETIME);
        CH_TYPE_MAPPING.put("datetime64", DojaoType.TIMESTAMP);
        // 复合 / 半结构化
        CH_TYPE_MAPPING.put("array", DojaoType.LIST);
        CH_TYPE_MAPPING.put("map", DojaoType.MAP);
        CH_TYPE_MAPPING.put("tuple", DojaoType.STRING);
        CH_TYPE_MAPPING.put("object", DojaoType.JSON);
        CH_TYPE_MAPPING.put("json", DojaoType.JSON);
    }

    @Override
    public Map<String, DojaoType> getColumnTypes(String schema, String table) {
        Map<String, DojaoType> result = new LinkedHashMap<>();
        try (Connection conn = getConnection();
             PreparedStatement ps = conn.prepareStatement(
                     "SELECT name, type FROM system.columns"
                     + " WHERE database = ? AND table = ?"
                     + " ORDER BY position")) {
            ps.setString(1, schema);
            ps.setString(2, table);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String colName = rs.getString("name");
                    DojaoType dojaoType = mapChType(rs.getString("type"));
                    result.put(colName, dojaoType);
                }
            }
        } catch (SQLException e) {
            throw new RuntimeException(
                    "Failed to get column types for: " + schema + "." + table, e);
        }
        return result;
    }

    /**
     * ClickHouse 原生类型 → Dojao 类型。先剥掉 {@code Nullable(...)} / {@code LowCardinality(...)}
     * 包装，再取外层类型名的基数（如 {@code Decimal(10, 2)} → {@code decimal}）。
     */
    static DojaoType mapChType(String chType) {
        if (chType == null) return DojaoType.STRING;
        String t = chType.trim();
        // 去皮：Nullable(...) / LowCardinality(...)（可能嵌套）
        boolean peeled = true;
        while (peeled) {
            peeled = false;
            for (String wrapper : new String[]{"Nullable(", "LowCardinality("}) {
                if (t.startsWith(wrapper) && t.endsWith(")")) {
                    t = t.substring(wrapper.length(), t.length() - 1).trim();
                    peeled = true;
                }
            }
        }
        String base = t.toLowerCase(Locale.ROOT);
        int paren = base.indexOf('(');
        if (paren > 0) base = base.substring(0, paren).trim();
        return CH_TYPE_MAPPING.getOrDefault(base, DojaoType.STRING);
    }

    @Override
    public List<String> listTables(String catalog, String schema) {
        if (!catalogExists(catalog)) return List.of();
        List<String> tables = new ArrayList<>();
        try (Connection conn = getConnection();
             PreparedStatement ps = conn.prepareStatement(
                     "SELECT name FROM system.tables"
                     + " WHERE database = ? AND is_temporary = 0"
                     + "   AND engine NOT IN ('View', 'MaterializedView', 'Dictionary')"
                     + " ORDER BY name")) {
            ps.setString(1, schema);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    tables.add(rs.getString("name"));
                }
            }
        } catch (SQLException e) {
            throw new RuntimeException("Failed to list tables for: " + schema, e);
        }
        return tables;
    }

    // ==================== Column ====================

    @Override
    public boolean columnExists(String catalog, String schema, String table, String column) {
        if (!catalogExists(catalog)) return false;
        try (Connection conn = getConnection();
             PreparedStatement ps = conn.prepareStatement(
                     "SELECT 1 FROM system.columns"
                     + " WHERE database = ? AND table = ? AND name = ?")) {
            ps.setString(1, schema);
            ps.setString(2, table);
            ps.setString(3, column);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        } catch (SQLException e) {
            throw new RuntimeException(
                    "Failed to check column existence: " + schema + "." + table + "." + column, e);
        }
    }

    @Override
    public Optional<Column> getColumn(String catalog, String schema, String table, String column) {
        return getTableColumns(catalog, schema, table).stream()
                .filter(c -> c.name().equals(column))
                .findFirst();
    }

    // ==================== 统计信息 ====================

    /** 采样行数：一个完整 batch，摊薄 Arrow power-of-2 分配带来的字节高估。 */
    private static final int SIZE_SAMPLE_ROWS = CommonConfig.DEFAULT_BATCH_SIZE;

    @Override
    public TableStats getTableStats(String catalog, String schema, String table) {
        if (!catalogExists(catalog)) {
            throw new IllegalArgumentException("Catalog '" + catalog + "' does not exist");
        }
        String cacheKey = jdbcUrl + '\u0001' + schema + '\u0001' + table;
        long now = System.nanoTime();
        CachedTableStats cached = STATS_CACHE.get(cacheKey);
        if (cached != null && now - cached.stampNanos() < STATS_CACHE_TTL_NANOS) {
            return cached.stats();
        }
        // ① 元数据真实体积（无权限 → [-1,-1]）→ ② 整表 EXPLAIN 行数 × 采样平均行长 → ③ 未知
        long[] raw = fetchRawStats(schema, table);
        JdbcSizeEstimator.Estimate est = JdbcSizeEstimator.estimate(this, catalog, schema, table, null,
            raw[0], raw[1], f -> explainRows(schema, table, f), SIZE_SAMPLE_ROWS);
        List<ColumnStats> cols;
        try {
            cols = getColumnStats(catalog, schema, table);
        } catch (Exception e) {
            // 列统计权限不足 → 降级为空，不拖垮整表统计（体积/行数才是 join 选型要的）
            cols = List.of();
        }
        TableStats stats = new TableStats(catalog, schema, table, est.rowCount(), est.byteSize(), cols);
        // 全未知（权限 / 探查失败）不缓存：下次可能恢复，别让一次抖动影响 60 秒
        if (stats.rowCount() > 0 || stats.byteSize() > 0) {
            putCached(STATS_CACHE, cacheKey, new CachedTableStats(now, stats));
        }
        return stats;
    }

    /**
     * 表级<b>解压膨胀系数</b> —— ClickHouse 的 {@code system.tables.total_bytes} 是<b>压缩后</b>的
     * 落盘字节（MergeTree 列存 + LZ4/ZSTD），而 join build 侧驻留内存是<b>解压后</b>的 Arrow 列存。
     * 若不换算，引擎会把大表当成小 2~5 倍的表，规划期误选不可溢写的 HASH，运行期撞
     * {@code build side too large}（详见 {@code JoinDecider} 的类注释）。
     *
     * <p>比例直接取 {@code system.columns} 的实测值：
     * {@code sum(data_uncompressed_bytes) / sum(data_compressed_bytes)}，按表缓存 60s。
     * 读不到（无权限 / 非 MergeTree / 空表）→ {@code 1.0}，行为与旧版一致。</p>
     *
     * <p><b>为什么可以保守地宁大勿小</b>：该系数只影响 join 算法选型，不影响正确性；估高最多让
     * 本可 HASH 的 join 改走可溢写的 SORT_MERGE（慢一点），估低才会运行期失败。因此即便某些
     * 降级路径（EXPLAIN + 采样行宽本身已是解压后字节）被重复放大，也只会更保守。</p>
     */
    @Override
    public double joinSizeExpandRatio(String catalog, String schema, String table) {
        String cacheKey = jdbcUrl + '\u0001' + schema + '\u0001' + table;
        long now = System.nanoTime();
        CachedExpand cached = EXPAND_CACHE.get(cacheKey);
        if (cached != null && now - cached.stampNanos() < STATS_CACHE_TTL_NANOS) {
            return cached.ratio();
        }
        double ratio = 1.0;
        try (Connection conn = getConnection();
             PreparedStatement ps = conn.prepareStatement(
                     "SELECT sum(data_compressed_bytes) AS c, sum(data_uncompressed_bytes) AS u"
                     + " FROM system.columns WHERE database = ? AND table = ?")) {
            ps.setString(1, schema);
            ps.setString(2, table);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    long compressed = rs.getLong("c");
                    boolean cNull = rs.wasNull();
                    long uncompressed = rs.getLong("u");
                    boolean uNull = rs.wasNull();
                    if (!cNull && !uNull && compressed > 0 && uncompressed > 0) {
                        // 上限 100 防止异常的元数据把规划彻底推向「永远排序归并」。
                        ratio = Math.min(100.0, Math.max(1.0, (double) uncompressed / compressed));
                    }
                }
            }
        } catch (SQLException e) {
            // 权限不足 / 引擎没有该统计 → 不换算（1.0），由全局兜底 query.join.compressedExpandRatio 决定
        }
        putCached(EXPAND_CACHE, cacheKey, new CachedExpand(now, ratio));
        return ratio;
    }

    /** 写入统计缓存；超过上限先清过期项，仍满则整体清空（统计只是启发式，不做精细淘汰）。 */
    private static <V> void putCached(ConcurrentHashMap<String, V> cache, String key, V value) {
        if (cache.size() >= STATS_CACHE_MAX_ENTRIES) {
            long now = System.nanoTime();
            cache.entrySet().removeIf(e -> {
                Object v = e.getValue();
                long stamp = v instanceof CachedTableStats t ? t.stampNanos()
                        : v instanceof CachedBytes b ? b.stampNanos()
                        : v instanceof CachedExpand x ? x.stampNanos() : now;
                return now - stamp >= STATS_CACHE_TTL_NANOS;
            });
            if (cache.size() >= STATS_CACHE_MAX_ENTRIES) {
                cache.clear();
            }
        }
        cache.put(key, value);
    }

    /**
     * 读取元数据真实统计 {@code [rowCount, byteSize]}，任一未知记 {@code -1}。
     * 来自 {@code system.tables} 的 {@code total_rows/total_bytes}（MergeTree 等引擎的统计）。
     * <b>权限不足 / 查不到 → 返回 {@code [-1,-1]}，不抛异常</b>，交由三级降级继续走 EXPLAIN + 采样。
     */
    private long[] fetchRawStats(String schema, String table) {
        long rowCount = -1;
        long byteSize = -1;
        try (Connection conn = getConnection();
             PreparedStatement ps = conn.prepareStatement(
                     "SELECT total_rows, total_bytes FROM system.tables"
                     + " WHERE database = ? AND name = ?")) {
            ps.setString(1, schema);
            ps.setString(2, table);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    long rows = rs.getLong("total_rows");
                    rowCount = rs.wasNull() || rows < 0 ? -1 : rows;
                    long bytes = rs.getLong("total_bytes");
                    byteSize = rs.wasNull() || bytes < 0 ? -1 : bytes;
                }
            }
        } catch (SQLException e) {
            // 权限不足（读不到 system.tables）/ 元数据不可读 → 未知，交给三级降级
        }
        return new long[]{rowCount, byteSize};
    }

    /**
     * 方言 EXPLAIN 行数估算：{@code EXPLAIN ESTIMATE SELECT * FROM t [WHERE filter]}，结果集带
     * {@code rows} 列（预估要读的行数估算）。
     *
     * <p><b>EXPLAIN 不可用（老版本不支持 {@code EXPLAIN ESTIMATE}）/ 取不到 / 抛异常 → 返回
     * {@code -1}</b>，绝不因估算失败而报错。</p>
     */
    private long explainRows(String schema, String table, String filter) {
        String sql = "EXPLAIN ESTIMATE SELECT * FROM " + quoteIdent(schema) + "." + quoteIdent(table)
                + ((filter != null && !filter.isBlank()) ? " WHERE " + filter : "");
        try (Connection conn = getConnection();
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            if (rs.next()) {
                long rows = rs.getLong("rows");
                return (!rs.wasNull() && rows > 0) ? rows : -1L;
            }
        } catch (Exception e) {
            // EXPLAIN ESTIMATE 不可用（版本 / 权限 / 语法）→ 未知
        }
        return -1L;
    }

    /**
     * 过滤感知的<b>字节</b>估算（三级降级）：① 元数据体积（有过滤则按选择率缩放）→
     * ② EXPLAIN 行数 × 采样平均行长 → ③ 未知（{@code -1}，调用方退回最保守的排序归并）。
     *
     * <p>见 {@link JdbcSizeEstimator#estimate}。账号读不到 {@code system.tables} 时（无权限），
     * 退用 {@code EXPLAIN ESTIMATE} 估行数 × 采样几行求平均行长。</p>
     */
    @Override
    public long estimateBytes(String catalog, String schema, String table, String filter) {
        if (!catalogExists(catalog)) {
            return -1L;
        }
        String cacheKey = jdbcUrl + '\u0001' + schema + '\u0001' + table + '\u0001'
                + (filter == null ? "" : filter);
        long now = System.nanoTime();
        CachedBytes cached = BYTES_CACHE.get(cacheKey);
        if (cached != null && now - cached.stampNanos() < STATS_CACHE_TTL_NANOS) {
            return cached.bytes();
        }
        long[] raw = fetchRawStats(schema, table);
        long bytes = JdbcSizeEstimator.estimate(this, catalog, schema, table, filter,
            raw[0], raw[1], f -> explainRows(schema, table, f), SIZE_SAMPLE_ROWS).byteSize();
        // 未知（-1）不缓存：本次规划按未知走保守算法，下一次探查可能成功
        if (bytes > 0) {
            putCached(BYTES_CACHE, cacheKey, new CachedBytes(now, bytes));
        }
        return bytes;
    }

    @Override
    public List<ColumnStats> getColumnStats(String catalog, String schema, String table) {
        if (!catalogExists(catalog)) return List.of();
        List<ColumnStats> statsList = new ArrayList<>();
        try (Connection conn = getConnection();
             PreparedStatement ps = conn.prepareStatement(
                     "SELECT name, type, data_compressed_bytes FROM system.columns"
                     + " WHERE database = ? AND table = ?"
                     + " ORDER BY position")) {
            ps.setString(1, schema);
            ps.setString(2, table);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String colName = rs.getString("name");
                    String type = rs.getString("type");
                    boolean nullable = type != null && type.startsWith("Nullable(");
                    statsList.add(new ColumnStats(colName, -1, -1,
                            Optional.empty(), Optional.empty(), Optional.empty()));
                }
            }
        } catch (SQLException e) {
            throw new RuntimeException("Failed to get column stats: " + schema + "." + table, e);
        }
        return statsList;
    }

    // ==================== 数据读取（JDBC → Arrow，游标模式）====================

    @Override
    public Page read(ReadRequest request) {
        if (!catalogExists(request.catalog())) {
            throw new IllegalArgumentException("Catalog '" + request.catalog() + "' does not exist");
        }

        String sql = buildReadSql(request);

        // 查询变更 → 关闭旧游标，开启新查询
        if (!sql.equals(activeReadSql)) {
            closeRead();
        }

        try {
            // 首次调用 → 打开新游标
            if (readConnection == null || readConnection.isClosed()) {
                readConnection = getConnection();
                readPreparedStatement = readConnection.prepareStatement(sql);
                // 正数 fetchSize → ClickHouse JDBC 走流式结果集（边读边拉，不全量物化）
                readPreparedStatement.setFetchSize(READ_MAX_BLOCK_SIZE);
                readResultSet = readPreparedStatement.executeQuery();
                readConverter = new JdbcArrowConverter(allocator, CommonConfig.DEFAULT_BATCH_SIZE);
                activeReadSql = sql;
            }

            // 从 ResultSet 游标读下一批
            Page page = readConverter.convertNextBatch(readResultSet);
            if (page.isEOF() || (page.getRoot() != null && page.getRoot().getRowCount() == 0)) {
                closeRead();
            }
            return page;

        } catch (SQLException e) {
            closeRead();
            throw new RuntimeException("Failed to read data: "
                    + request.schema() + "." + request.table(), e);
        }
    }

    /** 关闭当前读取游标，释放 DB 资源。 */
    @Override
    public synchronized void closeRead() {
        try {
            if (readResultSet != null) { readResultSet.close(); readResultSet = null; }
        } catch (SQLException ignored) {}
        try {
            if (readPreparedStatement != null) { readPreparedStatement.close(); readPreparedStatement = null; }
        } catch (SQLException ignored) {}
        try {
            if (readConnection != null) { readConnection.close(); readConnection = null; }
        } catch (SQLException ignored) {}
        readConverter = null;
        activeReadSql = null;
    }

    // ==================== 列裁剪 & 谓词下推 ====================

    /** 列裁剪：ClickHouse 方言对列名做反引号转义，防止保留字/特殊字符破坏 SELECT 列清单。 */
    @Override
    public ReadRequest pruneColumns(ReadRequest request, List<String> columns) {
        if (columns == null || columns.isEmpty()) return request;
        List<String> escaped = new ArrayList<>(columns.size());
        for (String col : columns) {
            escaped.add(quoteIdent(col));
        }
        return request.withColumns(escaped);
    }

    /** 谓词下推：ClickHouse 方言原样透传（buildReadSql 直接拼进 WHERE）。 */
    @Override
    public ReadRequest pushdownPredicate(ReadRequest request, String predicate) {
        if (predicate == null || predicate.isBlank()) return request;
        String merged = request.filterExpression()
                .map(f -> "(" + f + ") AND (" + predicate + ")")
                .orElse(predicate);
        return request.withFilter(merged);
    }

    /** 谓词下推：ClickHouse 方言原样透传（buildReadSql 直接拼进 WHERE）。 */
    @Override
    public boolean supportsPredicatePushdown() {
        return true;
    }

    /**
     * 引擎标量函数 → ClickHouse 函数名（<b>只收语义严格等价者</b>）。
     *
     * <p>ClickHouse 常用表达式做分区键（{@code PARTITION BY toDate(data_insert_time)}）。只有把
     * {@code to_date(data_insert_time) = '2026-11-15'} 真正写进 WHERE（翻译成 {@code toDate(...)}），
     * CK 自己的分区裁剪才会只读命中分区；否则整表所有分区都扫一遍。</p>
     *
     * <p><b>刻意不映射</b>：{@code dayofweek}（Hive 口径 1=周日，CK {@code toDayOfWeek} 是 1=周一）、
     * {@code datediff}/{@code date_add}（参数顺序 / 单位不同）、{@code date_format}（格式串方言差异）、
     * {@code trunc}、{@code months_between} 等 —— 映射即静默错行。上游 ClickHouse 也没有
     * {@code to_date} 这个名字，必须翻译成 {@code toDate}，原样发过去会报未知函数。</p>
     *
     * <p><b>时区前提</b>：{@code to_date} 按引擎 UTC 口径取日期，CK 的 {@code toDate(DateTime)}
     * 按列/会话时区取日期。两者一致时结果相同；不一致时跨零点附近会差一天 —— 这也是只收
     * 「分区表达式就是 {@code toDate(列)}」这类场景的理由（此时以 CK 分区定义为唯一口径）。</p>
     */
    private static final Map<String, String> PREDICATE_FUNCTIONS = Map.of(
            "to_date", "toDate",
            "todate", "toDate",          // 幂等：扫描节点会对已翻译的 filterExpression 再拆一次
            "hour", "hour",
            "minute", "minute",
            "second", "second",
            "dayofmonth", "toDayOfMonth",
            "weekofyear", "toISOWeek");

    /**
     * 认领「引擎注册标量函数谓词」：把函数名翻译成 ClickHouse 方言后交给数据源求值，
     * 从而把谓词写进 WHERE、触发分区裁剪。谓词里出现任何未映射函数 → 返回空（继续引擎过滤）。
     */
    @Override
    public Optional<String> renderFunctionPredicate(String conjunct) {
        return SqlFunctionRenames.rewrite(conjunct, PREDICATE_FUNCTIONS);
    }

    /** 构建 SELECT SQL（包内可见：探针直接断言 SETTINGS 拼接形态）。 */
    static String buildReadSql(ReadRequest request) {
        StringBuilder sql = new StringBuilder("SELECT ");
        List<String> selectCols = request.columns().orElse(List.of());
        if (selectCols.isEmpty()) {
            sql.append("*");
        } else {
            sql.append(String.join(", ", selectCols));
        }
        sql.append(" FROM ").append(quoteIdent(request.schema()))
                .append(".").append(quoteIdent(request.table()));

        request.filterExpression().ifPresent(filter -> sql.append(" WHERE ").append(filter));

        if (request.limit() > 0) {
            sql.append(" LIMIT ").append(request.limit());
        }
        if (request.offset() > 0) {
            sql.append(" OFFSET ").append(request.offset());
        }
        // 服务端块大小必须显式压小，见 READ_MAX_BLOCK_SIZE（宽行表按默认块解码 = 爆 Java 堆）
        sql.append(" SETTINGS max_block_size=").append(READ_MAX_BLOCK_SIZE)
                .append(", ").append(READ_CONSISTENCY_SETTINGS);
        return sql.toString();
    }

    /** ClickHouse 标识符反引号转义（反引号自身翻倍）。 */
    private static String quoteIdent(String ident) {
        // 幂等：入参可能已是转义形态（ReadRequest.columns() 复用）→ 先剥引号再转义
        return "`" + SqlIdentifiers.unquote(ident).replace("`", "``") + "`";
    }

    // ==================== CTAS 源列类型（读方向精确映射） ====================

    /**
     * CTAS 源列类型映射：对指定列集跑一条零行探针
     * {@code SELECT <cols> FROM 表 LIMIT 0}，取 JDBC ResultSet 元数据 → ，
     * 与运行期 {@link #read(ReadRequest)} 走同一条 JDBC→Arrow 映射，保证 Master 按此建出的目标表装得下数据。
     */
    @Override
    public List<Field> sourceFields(String catalog, String schema, String table, List<String> columns) {
        List<String> cols = (columns == null || columns.isEmpty())
                ? getTableColumns(catalog, schema, table).stream().map(Column::name).toList()
                : columns;
        if (cols.isEmpty()) {
            return List.of();
        }
        StringBuilder selectList = new StringBuilder();
        for (int i = 0; i < cols.size(); i++) {
            if (i > 0) selectList.append(", ");
            selectList.append(quoteIdent(cols.get(i)));
        }
        try (Connection conn = getConnection();
             PreparedStatement ps = conn.prepareStatement(
                     "SELECT " + selectList + " FROM "
                     + quoteIdent(schema) + "." + quoteIdent(table) + " LIMIT 0")) {
            try (ResultSet rs = ps.executeQuery()) {
                return JdbcArrowConverter.buildSchema(rs.getMetaData()).getFields();
            }
        } catch (SQLException e) {
            throw new RuntimeException("Failed to read source column metadata for CTAS: "
                    + schema + "." + table, e);
        }
    }

    @Override
    public VarcharMapping varcharMapping() {
        return VarcharMapping.fallback();
    }

    // ==================== 分区探针（平行 TableScan 用） ====================

    /**
     * 取表可用的范围分区键：读取 {@code system.tables.primary_key}，仅当其为<b>单一裸整型列</b>
     * （无逗号 / 括号 / 表达式）时返回。ClickHouse 的 MergeTree 主键常是 {@code tuple()}（空）或
     * 复合表达式，此类一律返回空，交由下游兜底。
     *
     * <p><b>只认整型</b>：范围切分用 {@code long} 表达边界（{@link #getPartitionKeyRange} 走
     * {@code rs.getLong}），Float / Decimal 的小数部分会被截断 ⇒ 范围间出现缝隙，缝隙里的行
     * <b>静默漏读</b>（反连接会把它们误报成「对端缺失」）。</p>
     */
    @Override
    public Optional<String> getPartitionKey(String schema, String table) {
        try (Connection conn = getConnection();
             PreparedStatement ps = conn.prepareStatement(
                     "SELECT primary_key FROM system.tables WHERE database = ? AND name = ?")) {
            ps.setString(1, schema);
            ps.setString(2, table);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) return Optional.empty();
                String pk = rs.getString(1);
                if (pk == null) return Optional.empty();
                pk = pk.trim();
                if (pk.isEmpty() || pk.indexOf(',') >= 0 || pk.indexOf('(') >= 0
                        || pk.indexOf(' ') >= 0) {
                    return Optional.empty();
                }
                return isIntegerColumn(schema, table, pk) ? Optional.of(pk) : Optional.empty();
            }
        } catch (SQLException e) {
            return Optional.empty();
        }
    }

    /** 精确行数（SELECT count()）。 */
    @Override
    public long getExactRowCount(String schema, String table) {
        try (Connection conn = getConnection();
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(
                     "SELECT count() FROM " + quoteIdent(schema) + "." + quoteIdent(table))) {
            if (rs.next()) return rs.getLong(1);
        } catch (SQLException e) {
            throw new RuntimeException("Failed to count rows: " + schema + "." + table, e);
        }
        return 0;
    }

    /**
     * 分区键列的最小/最大值（用于范围分区）。
     *
     * <p>必须与数据分片读用同一套一致性设置：范围若是从滞后副本算出的，{@code MIN/MAX} 会
     * 偏小 —— 落在旧 max 之外的新行没有任何分片覆盖，扫描<b>静默少行</b>（反连接误报的
     * 另一条路径）。</p>
     */
    @Override
    public long[] getPartitionKeyRange(String schema, String table, String pkColumn) {
        String sql = buildRangeProbeSql(schema, table, pkColumn);
        // 探测 SQL 全文进 DEBUG 日志：拼接错误类缺陷（Code: 62 事故）才能一眼定位，
        // 不必再靠 ClickHouse 报错的偏移量反推。
        LOG.debug("[CK] 范围探测 SQL（{}.{}.{}）：{}", schema, table, pkColumn, sql);
        try (Connection conn = getConnection();
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            if (rs.next()) {
                // 全 NULL 列（Nullable）时 MIN/MAX 返回 NULL → getLong 得 0 → 退单切片，不 NPE
                return new long[]{rs.getLong(1), rs.getLong(2)};
            }
        } catch (SQLException e) {
            throw new RuntimeException(
                    "Failed to get range for: " + schema + "." + table + "." + pkColumn, e);
        }
        return new long[]{0, 0};
    }

    /**
     * 范围探测 SQL。设置项必须走 {@code SETTINGS} 关键字（探测与分片读要同一副本视图，
     * 见 {@link #READ_CONSISTENCY_SETTINGS}），且多个设置项以逗号在 {@code SETTINGS}
     * <b>之后</b>分隔 —— 绝不能拼成 {@code FROM 表, key=value}（那会被解析为第二张表，
     * {@code Code: 62 SYNTAX_ERROR}）。
     */
    static String buildRangeProbeSql(String schema, String table, String column) {
        return "SELECT MIN(" + quoteIdent(column) + "), MAX(" + quoteIdent(column) + ")"
                + " FROM " + quoteIdent(schema) + "." + quoteIdent(table)
                + " SETTINGS " + READ_CONSISTENCY_SETTINGS;
    }

    /** 是否可作范围切分键的<b>整型</b>列（取舍见 {@link #isIntegerType}）。 */
    private boolean isIntegerColumn(String schema, String table, String column) {
        try (Connection conn = getConnection();
             PreparedStatement ps = conn.prepareStatement(
                     "SELECT type FROM system.columns"
                     + " WHERE database = ? AND table = ? AND name = ?")) {
            ps.setString(1, schema);
            ps.setString(2, table);
            ps.setString(3, column);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) return false;
                return isIntegerType(rs.getString(1));
            }
        } catch (SQLException e) {
            return false;
        }
    }

    /**
     * 是否可用 {@code long} 无损表达取值范围的整型（剥掉 {@code Nullable(...)} 包装后判定）。
     *
     * <p><b>只认 int8/16/32/64、uint8/16/32 与 bool。</b>Float / Decimal 有小数部分，
     * 范围边界走 {@code rs.getLong} 会截断 —— 分段之间出现缝隙，缝隙里的行<b>静默漏读</b>；
     * uint64/128/256 可超出 {@code long} 的表示范围，同样拒绝。</p>
     */
    private static boolean isIntegerType(String chType) {
        return switch (baseType(chType)) {
            case "int8", "int16", "int32", "int64",
                 "uint8", "uint16", "uint32",
                 "bool", "boolean" -> true;
            default -> false;
        };
    }

    /**
     * 是否可作「投影兜底」范围切分键的整型：在 {@link #isIntegerType} 基础上<b>排除 8 位整型</b>
     * （{@code Int8}/{@code UInt8}/{@code Bool}）。
     *
     * <p>这类列是业务标志位（{@code VERSION}/{@code status}），基数只有几个值，即使 SQL 拼对了
     * 也切不出有效区间（并行度仍接近 1），探测纯属浪费；线上事故里被误选成切分键的正是
     * {@code Nullable(Int8)} 的 {@code VERSION}。索引对齐路径（主键 / sorting_key）不受此限：
     * 范围顺序与索引顺序一致，低基数也高效。</p>
     */
    static boolean isSplitFriendlyIntegerType(String chType) {
        if (!isIntegerType(chType)) return false;
        return switch (baseType(chType)) {
            case "int8", "uint8", "bool", "boolean" -> false;
            default -> true;
        };
    }

    /** 剥掉 {@code Nullable(...)} 包装与类型参数后的小写基础类型名（null → 空串）。 */
    private static String baseType(String chType) {
        if (chType == null) return "";
        String t = chType.trim();
        while (t.startsWith("Nullable(") && t.endsWith(")")) {
            t = t.substring("Nullable(".length(), t.length() - 1).trim();
        }
        String base = t.toLowerCase(Locale.ROOT);
        int paren = base.indexOf('(');
        if (paren > 0) base = base.substring(0, paren).trim();
        return base;
    }

    private static boolean isNullableType(String chType) {
        return chType != null && chType.trim().startsWith("Nullable(");
    }

    /** 范围切分键；{@code nullable} 为真时必须补一个 {@code IS NULL} 分片，否则 NULL 行漏读。 */
    private record IntegerColumn(String name, boolean nullable) {}

    // ============ 并行扫描分区（主键整型 → ORDER BY 首键 → 投影整型列） ============

    /**
     * 分区策略（按与 ClickHouse 物理布局的匹配度排序）：
     * <ol>
     *   <li><b>主键裸整型列</b>（{@link #getPartitionKey}，SPI 默认链）；</li>
     *   <li><b>{@code ORDER BY} 首键</b>（{@link #findSortKeyColumn}）—— MergeTree 的真实索引，
     *       范围谓词落在排序键上按索引局部扫描；</li>
     *   <li><b>投影内的非 8 位整型列</b>（{@link #findProjectedIntegerColumn}）—— 只看查询真正
     *       用到的列，不发与查询无关的探测；8 位整型是低基数标志位，切不出有效区间；</li>
     *   <li>都没有则返回空，由调用方退化为<b>单切片整表扫描</b>。</li>
     * </ol>
     *
     * <p>旧策略「第一个整型列」是按关系型数据库惯性移植的（RDBMS 有自增数值主键，按主键切区间
     * 天然合理）：它忽略投影 / 基数 / 可空性 / 物理布局，选中 {@code Nullable(Int8)} 的
     * {@code VERSION} 这类列 —— 与 ORDER BY / 分区边界不对齐，每个分片都可能全表扫（N 倍放大）。</p>
     *
     * <p><b>为什么砍掉 LIMIT/OFFSET 兜底。</b>无 {@code ORDER BY} 的
     * {@code LIMIT n OFFSET m} 在 Distributed 表上不保证稳定顺序（多分片合并 + 并行读），
     * 各分页之间可能<b>漏行或重行</b>且不报错 —— 反连接会把漏掉的对端行误报成「缺失」。
     * 单切片扫描的正确性由 CK 服务端自身的并行执行保证，只损失客户端侧的分片并行度。</p>
     *
     * <p><b>NULL 行必须单独兜。</b>{@code col >= a AND col <= b} 对 NULL 恒不成立，可空列的
     * 范围分片天然覆盖不到 NULL 行；不补 {@code col IS NULL} 分片就会静默少行。</p>
     *
     * <p><b>探测失败是安全的。</b>任何异常都会在 SPI 的 {@code planSplits} 兜住并降级为单切片
     * 整表扫描（优化路径绝不能让查询失败）。</p>
     */
    @Override
    public List<ReadRequest> planParallelScan(ReadRequest request, int parallelism) {
        if (parallelism <= 1 || request.limit() > 0 || request.offset() > 0) return List.of();
        List<ReadRequest> pkPartitions = DojaoConnector.super.planParallelScan(request, parallelism);
        if (!pkPartitions.isEmpty()) {
            Optional<String> pk = getPartitionKey(request.schema(), request.table());
            if (pk.isPresent() && isNullableColumn(request.schema(), request.table(), pk.get())) {
                return withNullPartition(request, pk.get(), pkPartitions);
            }
            return pkPartitions;
        }
        Optional<IntegerColumn> col = findSortKeyColumn(request.schema(), request.table());
        if (col.isEmpty()) col = findProjectedIntegerColumn(request);
        if (col.isEmpty()) return List.of();
        long[] range = getPartitionKeyRange(request.schema(), request.table(), col.get().name());
        if (range[0] >= range[1]) return List.of();
        List<ReadRequest> parts = DojaoConnector.splitRangePartitions(request, col.get().name(),
                range[0], range[1], parallelism);
        return col.get().nullable() ? withNullPartition(request, col.get().name(), parts) : parts;
    }

    /**
     * 表 {@code ORDER BY} 键（{@code system.tables.sorting_key}）里的首个<b>裸整型列</b>。
     *
     * <p>MergeTree 的 {@code primary_key} 常为空 / {@code tuple()}（未显式声明时按排序键前缀取），
     * 真实索引定义在 sorting_key 上，故主键不可用时在这里兜底。表达式键（{@code toDate(ts)} /
     * {@code cityHash64(k)}）没法用范围谓词表达，丢弃找下一个。</p>
     */
    private Optional<IntegerColumn> findSortKeyColumn(String schema, String table) {
        try (Connection conn = getConnection();
             PreparedStatement ps = conn.prepareStatement(
                     "SELECT sorting_key FROM system.tables WHERE database = ? AND name = ?")) {
            ps.setString(1, schema);
            ps.setString(2, table);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) return Optional.empty();
                for (String candidate : bareSortKeyItems(rs.getString(1))) {
                    if (isIntegerColumn(schema, table, candidate)) {
                        return Optional.of(new IntegerColumn(candidate,
                                isNullableColumn(schema, table, candidate)));
                    }
                }
                return Optional.empty();
            }
        } catch (SQLException e) {
            return Optional.empty();
        }
    }

    /**
     * 把 {@code sorting_key}（形如 {@code id} / {@code (a, b)} / {@code tuple()} /
     * {@code toDate(ts)}）拆成顶层项，只保留裸标识符 —— 表达式键无法用范围谓词表达。
     */
    static List<String> bareSortKeyItems(String sortingKey) {
        if (sortingKey == null) return List.of();
        String s = sortingKey.trim();
        if (s.isEmpty()) return List.of();
        if (s.startsWith("(") && s.endsWith(")")) {
            s = s.substring(1, s.length() - 1).trim();
        }
        List<String> items = new ArrayList<>();
        int depth = 0;
        int start = 0;
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c == '(') depth++;
            else if (c == ')') depth--;
            else if (c == ',' && depth == 0) {
                addBareItem(items, s.substring(start, i));
                start = i + 1;
            }
        }
        addBareItem(items, s.substring(start));
        return items;
    }

    private static void addBareItem(List<String> items, String item) {
        String t = item.trim();
        if (bareIdentifier(t)) items.add(t);
    }

    /** 裸标识符判定：只有这种形态的列名可以不加引号拼进 SQL（其余走反引号转义，见 {@link #quoteIdent}）。 */
    static boolean bareIdentifier(String s) {
        if (s == null || s.isEmpty()) return false;
        char c0 = s.charAt(0);
        if (!(c0 >= 'A' && c0 <= 'Z' || c0 >= 'a' && c0 <= 'z' || c0 == '_')) return false;
        for (int i = 1; i < s.length(); i++) {
            char c = s.charAt(i);
            if (!(c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z'
                    || c >= '0' && c <= '9' || c == '_')) {
                return false;
            }
        }
        return true;
    }

    /**
     * <b>投影内</b>第一个可切分整型列（{@link #isSplitFriendlyIntegerType}，NOT NULL 优先）。
     * 投影为空（{@code SELECT *} / 未列裁剪）= 全列都在投影里，按列位置扫描全表列。
     *
     * <p>只看投影列是事故后的核心修正：旧实现探测 {@code VERSION} 而查询只投影 {@code ID}，
     * 每张参与 JOIN 的 CK 表都白发一条与查询无关的全表 MIN/MAX。</p>
     */
    private Optional<IntegerColumn> findProjectedIntegerColumn(ReadRequest request) {
        Set<String> projected = new HashSet<>(request.columns().orElse(List.of()));
        boolean allColumns = projected.isEmpty();
        try (Connection conn = getConnection();
             PreparedStatement ps = conn.prepareStatement(
                     "SELECT name, type FROM system.columns"
                     + " WHERE database = ? AND table = ?"
                     + " ORDER BY position")) {
            ps.setString(1, request.schema());
            ps.setString(2, request.table());
            try (ResultSet rs = ps.executeQuery()) {
                IntegerColumn firstNullable = null;
                while (rs.next()) {
                    String column = rs.getString("name");
                    if (!allColumns && !projected.contains(column)) continue;
                    String type = rs.getString("type");
                    if (!isSplitFriendlyIntegerType(type)) continue;
                    if (!isNullableType(type)) {
                        return Optional.of(new IntegerColumn(column, false));
                    }
                    if (firstNullable == null) {
                        firstNullable = new IntegerColumn(column, true);
                    }
                }
                return Optional.ofNullable(firstNullable);
            }
        } catch (SQLException e) {
            return Optional.empty();
        }
    }

    /** 指定列是否可空（查询失败时按可空处理 —— 多补一个空分片无害，少补会漏行）。 */
    private boolean isNullableColumn(String schema, String table, String column) {
        try (Connection conn = getConnection();
             PreparedStatement ps = conn.prepareStatement(
                     "SELECT type FROM system.columns"
                     + " WHERE database = ? AND table = ? AND name = ?")) {
            ps.setString(1, schema);
            ps.setString(2, table);
            ps.setString(3, column);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) return false;
                return isNullableType(rs.getString(1));
            }
        } catch (SQLException e) {
            return true;
        }
    }

    /** 追加 {@code col IS NULL} 分片（覆盖范围谓词够不着的 NULL 行，与范围分片不重叠）。 */
    private static List<ReadRequest> withNullPartition(ReadRequest request, String column,
                                                       List<ReadRequest> parts) {
        String nullFilter = quoteIdent(column) + " IS NULL";
        String merged = request.filterExpression()
                .map(f -> "(" + f + ") AND (" + nullFilter + ")")
                .orElse(nullFilter);
        List<ReadRequest> out = new ArrayList<>(parts.size() + 1);
        out.addAll(parts);
        out.add(new ReadRequest(request.catalog(), request.schema(), request.table(),
                request.columns(), Optional.of(merged), request.offset(), request.limit()));
        return out;
    }

    // ==================== 数据写入（Arrow → JDBC）====================

    /**
     * 持久写会话：每个（写线程 × SQL）一个独立 Connection + PreparedStatement 复用，
     * 避免每页新建连接的开销。
     */
    private final ConcurrentHashMap<String, WriteSession> writeSessions = new ConcurrentHashMap<>();

    private static final class WriteSession implements AutoCloseable {
        final Connection conn;
        final PreparedStatement ps;
        WriteSession(String url, String user, String pass, String sql) throws SQLException {
            this.conn = DriverManager.getConnection(url, user, pass);
            this.ps = conn.prepareStatement(sql);
        }
        @Override
        public void close() {
            try { ps.close(); } catch (SQLException ignored) {}
            try { conn.close(); } catch (SQLException ignored) {}
        }
    }

    /** 取当前线程 + 该 SQL 的持久写会话（不存在则创建；同名线程无竞争）。 */
    private WriteSession session(String sql) throws SQLException {
        String key = Thread.currentThread().getName() + "#" + sql;
        WriteSession s = writeSessions.get(key);
        if (s != null) return s;
        WriteSession created = new WriteSession(jdbcUrl, username, password, sql);
        WriteSession raced = writeSessions.putIfAbsent(key, created);
        if (raced != null) {
            created.close();
            return raced;
        }
        return created;
    }

    @Override
    public void write(WriteRequest request) {
        if (!catalogExists(request.catalog())) {
            throw new IllegalArgumentException("Catalog '" + request.catalog() + "' does not exist");
        }
        Page data = request.data();
        VectorSchemaRoot root = data.getRoot();
        if (root == null || data.getRowCount() == 0) return;

        // 目标列名：显式 targetColumns 优先（INSERT INTO t(a,b) SELECT x,y），否则用 Page schema 列名
        List<String> cols;
        List<String> targets = request.targetColumns();
        int colCount = root.getSchema().getFields().size();
        if (targets != null && !targets.isEmpty()) {
            if (targets.size() != colCount) {
                throw new IllegalArgumentException("写入列数不匹配：目标列 " + targets.size()
                        + "，数据列 " + colCount);
            }
            cols = targets.stream().map(ClickHouseConnector::quoteIdent).toList();
        } else {
            cols = new ArrayList<>();
            for (var field : root.getSchema().getFields()) {
                cols.add(quoteIdent(field.getName()));
            }
        }
        String placeholders = String.join(", ", Collections.nCopies(colCount, "?"));
        String sql = "INSERT INTO " + quoteIdent(request.schema()) + "." + quoteIdent(request.table())
                + " (" + String.join(", ", cols) + ") VALUES (" + placeholders + ")";

        try {
            PreparedStatement ps = session(sql).ps;   // 持久会话：复用连接 + PreparedStatement
            int rowCount = root.getRowCount();
            int batchSize = Math.max(1, CommonConfig.JDBC_WRITE_BATCH_SIZE);   // 分块行数
            for (int row = 0; row < rowCount; row++) {
                for (int col = 0; col < colCount; col++) {
                    FieldVector vector = root.getVector(col);
                    Object value;
                    if (vector instanceof StructVector) {
                        // 读侧把 Tuple 渲染成字符串，不会产出 struct 向量；来自 Hive 的 STRUCT
                        // 没有对应的 setObject 表达方式 → 显式拒绝，不静默写成 String
                        throw new UnsupportedOperationException(
                                "ClickHouse 写入暂不支持 STRUCT 类型列 '"
                                        + vector.getField().getName() + "'");
                    } else if (vector instanceof ListVector || vector instanceof MapVector) {
                        // Array / Map：转成 Java 数组 / LinkedHashMap，由 clickhouse-jdbc 递归渲染
                        value = NestedTypeSupport.toJavaValue(vector, row);
                    } else {
                        value = ArrowJdbcValues.toJdbc(vector, row);
                    }
                    if (value instanceof Text textValue) {
                        value = textValue.toString();
                    }
                    ps.setObject(col + 1, value);
                }
                ps.addBatch();
                if (((row + 1) % batchSize) == 0) {
                    ps.executeBatch();
                }
            }
            if (rowCount % batchSize != 0) {
                ps.executeBatch();   // 收尾剩余不足一批的行
            }
        } catch (SQLException e) {
            throw new RuntimeException("Failed to write data: "
                    + request.schema() + "." + request.table(), e);
        }
    }

    @Override
    public void closeWrite() {
        for (WriteSession s : writeSessions.values()) {
            s.close();
        }
        writeSessions.clear();
    }

    // ==================== 建表（CTAS）====================

    @Override
    public boolean createTable(String catalog, String schema, String table,
                               List<Field> fields, boolean ifNotExists) {
        // 表已存在：IF NOT EXISTS → 跳过建表（返回 false，调用方不写入）；否则让下方 DDL 抛出标准错误
        if (tableExists(catalog, schema, table)) {
            if (ifNotExists) return false;
        }
        List<String> statements = createTableStatements(schema, table, fields, layout, ifNotExists);
        try (Connection conn = getConnection();
             Statement stmt = conn.createStatement()) {
            for (int i = 0; i < statements.size(); i++) {
                try {
                    stmt.executeUpdate(statements.get(i));
                } catch (SQLException e) {
                    // 分布式建表：local 表已建好、view 表失败 → 回滚 local，避免留下半套表。
                    if (i > 0) rollbackCreatedLocalTable(stmt, schema, table);
                    throw e;
                }
            }
        } catch (SQLException e) {
            throw new RuntimeException("Failed to create table: "
                    + schema + "." + table, e);
        }
        return true;
    }

    /** 分布式建表失败时清理已创建的 local 表（best-effort，不掩盖原始错误）。 */
    private void rollbackCreatedLocalTable(Statement stmt, String schema, String table) {
        try {
            stmt.executeUpdate("DROP TABLE IF EXISTS " + q(layout.localSchema(schema), table)
                    + " ON CLUSTER " + quoteIdent(layout.cluster()));
        } catch (SQLException ignored) {
            // 清理失败不影响原始异常
        }
    }

    @Override
    public void dropTable(String catalog, String schema, String table) {
        try (Connection conn = getConnection(); Statement stmt = conn.createStatement()) {
            for (String sql : dropTableStatements(schema, table, layout)) {
                stmt.executeUpdate(sql);
            }
        } catch (SQLException e) {
            throw new RuntimeException("Failed to drop table: " + schema + "." + table, e);
        }
    }

    @Override
    public void truncateTable(String catalog, String schema, String table) {
        try (Connection conn = getConnection(); Statement stmt = conn.createStatement()) {
            for (String sql : truncateTableStatements(schema, table, layout)) {
                stmt.executeUpdate(sql);
            }
        } catch (SQLException e) {
            throw new RuntimeException("Failed to truncate table: " + schema + "." + table, e);
        }
    }

    // ==================== 建 / 删 / 清表 DDL 构造（纯函数，便于离线验证） ====================

    /**
     * CTAS 建表语句列表。
     *
     * <p>非分布式：单条 {@code CREATE TABLE schema.table (...) ENGINE = <engine> ORDER BY tuple()}，
     * 与历史行为一致。</p>
     *
     * <p>分布式（{@code layout.distributed()}）：
     * <ol>
     *   <li>先建 local 表 {@code localSchema.table ON CLUSTER <cluster>}，
     *       {@code ENGINE = MergeTree ORDER BY <key> [PARTITION BY ...] SETTINGS index_granularity = 8192}；</li>
     *   <li>再建 view 库里的 Distributed 表 {@code schema.table ON CLUSTER <cluster>}，
     *       {@code ENGINE = Distributed('<cluster>', '<localSchema>', '<table>', <shard>)}。</li>
     * </ol></p>
     */
    static List<String> createTableStatements(String schema, String table, List<Field> fields,
                                              ClusterLayout layout, boolean ifNotExists) {
        ClusterLayout l = layout == null ? ClusterLayout.LOCAL_ONLY : layout;
        List<String> defs = new ArrayList<>();
        for (Field f : fields) {
            // 顶层列也必须尊重 Arrow 可空性：源列是 Nullable(T) 时目标列要保持可空，
            // 否则真实 NULL 会在 INSERT 时被驱动拒绝
            // （Cannot set null to non-nullable column）——CTAS 的列应能承载 SELECT 的全部结果。
            defs.add(quoteIdent(f.getName()) + " " + ddlColumnType(f));
        }
        String columns = String.join(", ", defs);
        String ine = ifNotExists ? "IF NOT EXISTS " : "";

        if (!l.distributed()) {
            StringBuilder sb = new StringBuilder("CREATE TABLE ").append(ine)
                    .append(q(schema, table)).append(" (").append(columns)
                    .append(") ENGINE = ").append(l.engine());
            // MergeTree 必须带 ORDER BY；无排序键用 tuple()（空排序键）
            if (isMergeTree(l.engine())) sb.append(" ORDER BY tuple()");
            return List.of(sb.toString());
        }

        String localSchema = l.localSchema(schema);
        String cluster = quoteIdent(l.cluster());
        List<String> out = new ArrayList<>(2);

        StringBuilder local = new StringBuilder("CREATE TABLE ").append(ine)
                .append(q(localSchema, table)).append(" ON CLUSTER ").append(cluster)
                .append(" (").append(columns).append(") ENGINE = ").append(l.engine());
        if (isMergeTree(l.engine())) {
            local.append(" ORDER BY ").append(l.orderBy() != null
                    ? l.orderBy() : defaultOrderKey(fields));
            String partition = l.partitionBy() != null
                    ? l.partitionBy() : defaultPartitionKey(fields);
            if (partition != null) local.append(" PARTITION BY ").append(partition);
            local.append(" SETTINGS index_granularity = 8192");
        }
        out.add(local.toString());

        String shard = l.shardingKey() != null ? l.shardingKey() : defaultShardingKey(fields);
        out.add("CREATE TABLE " + ine + q(schema, table) + " ON CLUSTER " + cluster
                + " (" + columns + ") ENGINE = Distributed('" + escapeLiteral(l.cluster())
                + "', '" + escapeLiteral(localSchema) + "', '" + escapeLiteral(table)
                + "', " + shard + ")");
        return out;
    }

    /** 删表语句：分布式先删 view 库表、再删 local 库表（都 {@code IF EXISTS ON CLUSTER}）。 */
    static List<String> dropTableStatements(String schema, String table, ClusterLayout layout) {
        ClusterLayout l = layout == null ? ClusterLayout.LOCAL_ONLY : layout;
        if (!l.distributed()) {
            return List.of("DROP TABLE IF EXISTS " + q(schema, table));
        }
        String onCluster = " ON CLUSTER " + quoteIdent(l.cluster());
        return List.of(
                "DROP TABLE IF EXISTS " + q(schema, table) + onCluster,
                "DROP TABLE IF EXISTS " + q(l.localSchema(schema), table) + onCluster);
    }

    /**
     * 清表语句：分布式只 CLEAR local 表（Distributed 引擎视图不支持 TRUNCATE），
     * 清掉 local 数据后 view 立即反映为空。
     */
    static List<String> truncateTableStatements(String schema, String table, ClusterLayout layout) {
        ClusterLayout l = layout == null ? ClusterLayout.LOCAL_ONLY : layout;
        if (!l.distributed()) {
            return List.of("TRUNCATE TABLE " + q(schema, table));
        }
        return List.of("TRUNCATE TABLE IF EXISTS " + q(l.localSchema(schema), table)
                + " ON CLUSTER " + quoteIdent(l.cluster()));
    }

    /** 引擎是否为 MergeTree 家族（需要 ORDER BY / 支持 PARTITION BY / SETTINGS）。 */
    private static boolean isMergeTree(String engine) {
        String e = engine == null ? "" : engine.trim();
        int paren = e.indexOf('(');
        if (paren >= 0) e = e.substring(0, paren).trim();
        return e.toLowerCase(Locale.ROOT).endsWith("mergetree");
    }

    /** 第一个非容器列（List / FixedSizeList / Map 不能作排序 / 分片键）；没有则 null。 */
    private static Field firstScalarField(List<Field> fields) {
        for (Field f : fields) {
            ArrowType t = f.getType();
            if (!(t instanceof ArrowType.List || t instanceof ArrowType.FixedSizeList
                    || t instanceof ArrowType.Map)) {
                return f;
            }
        }
        return null;
    }

    /** 默认 ORDER BY：第一个非容器列（可空列包 assumeNotNull，避免 allow_nullable_key 依赖）。 */
    private static String defaultOrderKey(List<Field> fields) {
        Field f = firstScalarField(fields);
        if (f == null) return "tuple()";
        String col = quoteIdent(f.getName());
        return f.isNullable() ? "assumeNotNull(" + col + ")" : col;
    }

    /** 默认 PARTITION BY：存在 Date/Timestamp 类型的 data_insert_time 列时用 toYYYYMMDD(该列)。 */
    private static String defaultPartitionKey(List<Field> fields) {
        for (Field f : fields) {
            if (!"data_insert_time".equalsIgnoreCase(f.getName())) continue;
            ArrowType t = f.getType();
            if (!(t instanceof ArrowType.Date || t instanceof ArrowType.Timestamp)) return null;
            String col = quoteIdent(f.getName());
            return "toYYYYMMDD(" + (f.isNullable() ? "assumeNotNull(" + col + ")" : col) + ")";
        }
        return null;
    }

    /** 默认分片键：xxHash32(toString(第一非容器列))，可空列先兜底空串。 */
    private static String defaultShardingKey(List<Field> fields) {
        Field f = firstScalarField(fields);
        if (f == null) return "rand()";
        String col = quoteIdent(f.getName());
        return f.isNullable()
                ? "xxHash32(ifNull(toString(" + col + "), ''))"
                : "xxHash32(toString(" + col + "))";
    }

    /** 单引号字符串字面量转义（集群名 / 库名 / 表名）。 */
    private static String escapeLiteral(String s) {
        return s == null ? "" : s.replace("'", "''");
    }

    /**
     * Arrow 字段 → ClickHouse 列类型（含嵌套：{@code Array(T)} / {@code Map(K, V)}）。
     *
     * <p>CTAS 建表必须按嵌套结构声明真实类型：旧实现把 List / Map 统一写成 {@code String}，
     * 后续 INSERT 传 {@code Object[]} 会被驱动拒绝，显式透传又会被当成字符串字面量。</p>
     *
     * <p>元素 / Map 值按可空性包 {@code Nullable(...)}（源列允许 NULL 时才是可空列，否则 CH
     * 会拒绝 NULL）；Map 的 key 生成不允许 Nullable，故不包。</p>
     */
    static String arrowTypeToClickHouse(Field field) {
        ArrowType type = field.getType();
        List<Field> children = field.getChildren();
        if (type instanceof ArrowType.List || type instanceof ArrowType.FixedSizeList) {
            String element = children.isEmpty() ? "String" : nullableIf(children.get(0));
            return "Array(" + element + ")";
        }
        if (type instanceof ArrowType.Map) {
            List<Field> kv = children.isEmpty() ? List.of() : children.get(0).getChildren();
            String key = kv.isEmpty() ? "String" : arrowTypeToClickHouse(kv.get(0));
            String value = kv.size() < 2 ? "String" : nullableIf(kv.get(1));
            return "Map(" + key + ", " + value + ")";
        }
        if (type instanceof ArrowType.Struct) {
            throw new UnsupportedOperationException("ClickHouse 暂不支持 STRUCT 类型列 '"
                    + field.getName() + "'（ClickHouse 无对应 Arrow Struct 的列类型）");
        }
        return arrowTypeToClickHouse(type);
    }

    /**
     * 建表列类型：可空字段包 {@code Nullable(...)}（顶层列与嵌套元素同口径）。
     *
     * <p>CTAS 的目标表必须能承载 SELECT 结果里的 NULL。旧实现只给嵌套元素包 Nullable、
     * 顶层标量一律写成 NOT NULL，导致源列 {@code Nullable(String)} 里的 NULL 写回时被
     * 驱动拒绝（{@code Cannot set null to non-nullable column}）。</p>
     *
     * <p>★ClickHouse 不允许 {@code Nullable(Array(...))} / {@code Nullable(Map(...))}
     * （"Nested type cannot be inside Nullable type"），故容器字段不包 Nullable；
     * 可空的数组元素请用 {@code Array(Nullable(T))} 表达。</p>
     */
    static String ddlColumnType(Field field) {
        return nullableIf(field);
    }

    /**
     * 可空字段包 {@code Nullable(...)}（顶层列 / 嵌套元素 / Map 值通用，容器除外）。
     *
     * <p>★ClickHouse 不允许 {@code Nullable(Array(...))} / {@code Nullable(Map(...))}
     * （"Nested type cannot be inside Nullable type"），故容器字段一律不包；
     * 可空的数组元素请用 {@code Array(Nullable(T))} 表达。</p>
     */
    private static String nullableIf(Field child) {
        String type = arrowTypeToClickHouse(child);
        ArrowType t = child.getType();
        boolean container = t instanceof ArrowType.List
                || t instanceof ArrowType.FixedSizeList
                || t instanceof ArrowType.Map;
        return child.isNullable() && !container ? "Nullable(" + type + ")" : type;
    }

    /** Arrow 类型 → ClickHouse 列类型（标量）。 */
    private static String arrowTypeToClickHouse(ArrowType type) {
        if (type instanceof ArrowType.Int i) {
            return switch (i.getBitWidth()) {
                case 8 -> "Int8";
                case 16 -> "Int16";
                case 32 -> "Int32";
                default -> "Int64";
            };
        }
        if (type instanceof ArrowType.Utf8) return "String";
        if (type instanceof ArrowType.LargeUtf8) return "String";
        if (type instanceof ArrowType.FloatingPoint fp) {
            return fp.getPrecision() == FloatingPointPrecision.SINGLE ? "Float32" : "Float64";
        }
        // DECIMAL 必须带 (p,s)：裸 "Decimal" 会落成 Decimal(10,0)，静默截断小数位
        if (type instanceof ArrowType.Decimal d) {
            return "Decimal(" + d.getPrecision() + ", " + d.getScale() + ")";
        }
        if (type instanceof ArrowType.Bool) return "Bool";
        if (type instanceof ArrowType.Date) return "Date";
        if (type instanceof ArrowType.Timestamp || type instanceof ArrowType.Time) {
            return "DateTime64(3)";
        }
        // 复合类型（List / FixedSizeList / Map 等）：以 String 兜底承载
        return "String";
    }

    // ==================== INSERT OVERWRITE（实现 OverwriteEnable） ====================
    //
    // 与 MySQL 同款形态：建 staging（克隆目标表结构）→ N 个分区都写 staging →
    // 全部成功后再一次性把 staging 换成目标表（ClickHouse 多目标 RENAME 对 Atomic 数据库原子生效）；
    // 任一分区失败则 DROP staging，目标表从未被触碰 —— 天然全成或全不成。

    /**
     * 权限探针：真实执行覆盖所需的两类操作（CREATE / DROP）各一次，全程只碰 throwaway 探针表、
     * 不触碰目标表；失败 → 清理残留并返回 false（Master 报「暂不支持」）。
     */
    @Override
    public boolean supportsOverwrite(String catalog, String schema, String table) {
        // 分布式建表模式下覆盖不可用：staging 克隆的是 Distributed 视图，
        // 写入 staging 会落到同一张 local 表（“原表从未被触碰”的前提不成立）。
        if (layout.distributed()) return false;
        String uuid = UUID.randomUUID().toString().replace("-", "");
        String probe = q(schema, table + "__dojao_probe_" + uuid);
        try (Connection conn = getConnection(); Statement stmt = conn.createStatement()) {
            stmt.executeUpdate("CREATE TABLE " + probe + " AS " + q(schema, table));
            stmt.executeUpdate("DROP TABLE " + probe);
            return true;
        } catch (SQLException e) {
            try (Connection conn = getConnection(); Statement stmt = conn.createStatement()) {
                stmt.executeUpdate("DROP TABLE IF EXISTS " + probe);
            } catch (SQLException ignored) {
            }
            return false;
        }
    }

    /** 建覆盖用 staging 表（克隆目标表结构），返回 staging 表名（Worker 侧写入目标）。 */
    @Override
    public String beginOverwrite(String catalog, String schema, String table) {
        String staging = table + "__dojao_tmp_"
                + UUID.randomUUID().toString().replace("-", "").substring(0, 8);
        try (Connection conn = getConnection(); Statement stmt = conn.createStatement()) {
            stmt.executeUpdate("CREATE TABLE " + q(schema, staging) + " AS " + q(schema, table));
        } catch (SQLException e) {
            throw new RuntimeException("Failed to create staging table for INSERT OVERWRITE: "
                    + schema + "." + table, e);
        }
        return staging;
    }

    /**
     * 收齐全部 N 分区写入后，把 staging 原子切换成目标表：
     * {@code target → target__dojao_old_<uuid>, staging → target}，随后 DROP 旧表。
     */
    @Override
    public void commitOverwrite(String catalog, String schema, String table, String staging) {
        String targetQ = q(schema, table);
        String stagingQ = q(schema, staging);
        String oldQ = q(schema, table + "__dojao_old_"
                + UUID.randomUUID().toString().replace("-", "").substring(0, 8));
        try (Connection conn = getConnection(); Statement stmt = conn.createStatement()) {
            stmt.executeUpdate("RENAME TABLE " + targetQ + " TO " + oldQ
                    + ", " + stagingQ + " TO " + targetQ);
            stmt.executeUpdate("DROP TABLE " + oldQ);
        } catch (SQLException e) {
            throw new RuntimeException("Failed to commit INSERT OVERWRITE: "
                    + schema + "." + table, e);
        }
    }

    /** 覆盖失败/取消：删 staging（原表从未被触碰，保持原样）。幂等（IF EXISTS）。 */
    @Override
    public void abortOverwrite(String catalog, String schema, String table, String staging) {
        try (Connection conn = getConnection(); Statement stmt = conn.createStatement()) {
            stmt.executeUpdate("DROP TABLE IF EXISTS " + q(schema, staging));
        } catch (SQLException e) {
            throw new RuntimeException("Failed to abort INSERT OVERWRITE staging: "
                    + schema + "." + staging, e);
        }
    }

    /** 反引号限定标识符：`schema`.`table`。 */
    private static String q(String schema, String table) {
        return "`" + schema + "`.`" + table + "`";
    }

    // ==================== 缓存管理 ====================

    /** 使元数据缓存失效（下次查询时重新从 ClickHouse 加载）。 */
    public void invalidateCache() {
        this.cacheDirty = true;
        this.tableCache.clear();
        this.columnCache.clear();
    }

    // ==================== 私有方法 ====================

    /** 获取表的 COMMENT（system.tables.comment）。 */
    private String getTableComment(String schema, String table) {
        try (Connection conn = getConnection();
             PreparedStatement ps = conn.prepareStatement(
                     "SELECT comment FROM system.tables WHERE database = ? AND name = ?")) {
            ps.setString(1, schema);
            ps.setString(2, table);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    String comment = rs.getString(1);
                    return (comment != null && !comment.isEmpty()) ? comment : null;
                }
            }
        } catch (SQLException e) {
            // ignore
        }
        return null;
    }

    /** 获取表属性（ClickHouse 的 engine / total_rows 等）。 */
    private Map<String, String> getTableProperties(String schema, String table) {
        Map<String, String> props = new LinkedHashMap<>();
        try (Connection conn = getConnection();
             PreparedStatement ps = conn.prepareStatement(
                     "SELECT engine, total_rows, total_bytes, primary_key"
                     + " FROM system.tables WHERE database = ? AND name = ?")) {
            ps.setString(1, schema);
            ps.setString(2, table);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    putIfNotNull(props, "engine", rs.getString("engine"));
                    putIfNotNull(props, "total_rows", rs.getString("total_rows"));
                    putIfNotNull(props, "total_bytes", rs.getString("total_bytes"));
                    putIfNotNull(props, "primary_key", rs.getString("primary_key"));
                }
            }
        } catch (SQLException e) {
            // ignore
        }
        return props;
    }

    private static void putIfNotNull(Map<String, String> map, String key, String value) {
        if (value != null && !value.isEmpty()) {
            map.put(key, value);
        }
    }
}
