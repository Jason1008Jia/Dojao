# Dojao SQL 参考

> 本文件是 Dojao AI 助手的「语法层知识源」，随系统提示词注入。
> 事实来源：`dojao-grammar/src/main/java/com/dojao/grammar/antrl4/SqlBase.g4`（语法）与引擎语义校验。
>
> 书写约定：```sql 代码块是本方言的**可执行正例**，会被 AiGroundingProbeTest 用真实语义分析器逐个校验；
> 错误写法只写在正文里，不要放进 sql 代码块。「方言转换速查」末尾的 dojao-functions 清单用于一致性校验，
> 其中每个函数名都必须存在于「可用 SQL 函数」目录里。

## 一、Dojao SQL 方言约定（语法规范）

### 1. 标识符与字面量

- 字符串只能用单引号：'abc'（内含单引号写作 ''）。双引号 "x" 与反引号 `x` 都是「标识符」引用，不是字符串。
- 表名完整形式为三段 catalog.schema.table（以 list_tables / describe_table 的结果为准）；不要臆造 catalog / 表名 / 列名。
- 保留字不能裸用作列名或别名（如 date / time / timestamp / interval / rows / partition / over / filter / row / current / case / end / string 等）；确实冲突时用 "date" 或 `date` 引用。
- 没有 || 字符串拼接：用 concat(a, b) 或 concat_ws(sep, a, b)。
- 没有 DATE '2026-01-01' 这种「类型前缀字面量」：用 CAST('2026-01-01' AS DATE)，或直接与字符串比较。
- 日期时间格式化（date_format / from_unixtime 等）用 **Java 格式符**：'yyyy-MM-dd HH:mm:ss'；不是 MySQL 的 '%Y-%m-%d'。

```sql
SELECT id, status, amount FROM demo.s.orders WHERE status = 'paid' ORDER BY amount DESC LIMIT 20
```

### 2. 查询结构（SELECT / JOIN / 集合运算）

- 数据语句只有 SELECT 与 INSERT，没有 UPDATE / DELETE；用户要求改数据时如实说明无法用这两条语句。
- LIMIT 不支持 LIMIT m, n 写法：分页请写 LIMIT n OFFSET m。

```sql
SELECT id FROM demo.s.orders ORDER BY id LIMIT 20 OFFSET 40
```

- 连接必须带 ON：A [INNER] JOIN B ON 条件，另有 LEFT / RIGHT / FULL [OUTER] JOIN B ON 条件；不支持 USING(col)、NATURAL JOIN。
- SEMI JOIN（LEFT / RIGHT SEMI JOIN）与（非 UNNEST 的）CROSS JOIN 目前暂不支持：
  「存在匹配」语义请改写成 EXISTS / IN 子查询；笛卡尔积请改写为带明确 ON 条件的 JOIN。
  唯一例外是 `CROSS JOIN UNNEST(...)` —— 它等价于逗号写法。

```sql
SELECT o.id, u.name FROM demo.s.orders o JOIN demo.s.users u ON o.user_id = u.id WHERE o.dt = '2026-01-01' LIMIT 100
```

- 集合运算：支持 UNION / UNION ALL；不支持 INTERSECT / EXCEPT / MINUS（规划期会报错）。
  「取差集」请用 FULL JOIN + IS NULL，或 UNION ALL + GROUP BY + COUNT 实现。
- 派生表 / CTE 的输出列名不能重复：`SELECT *` 已包含的列不要再显式列出（别名也不得与星号展开列同名），
  需要再取一次时改用别名如 `xxx_2`；否则语义分析直接报「输出列名重复」。

### 3. 表达式与条件

- ★CASE 必须一律写成搜索式：CASE WHEN <条件表达式> THEN <值> [WHEN ... THEN ...] [ELSE <值>] END。
  严禁写简单式 CASE <列或表达式> WHEN <值> THEN ... END（引擎语法会直接报错，例如 CASE province WHEN '广东' THEN 1 END 非法）。
  简单式必须改写成「条件 + 等值比较」：CASE WHEN <表达式> = <值> THEN ... END，
  例如 CASE WHEN province = '广东' THEN 1 ELSE 0 END。
  每个 WHEN 后面必须是一个完整的布尔条件（比较、AND / OR、IN、BETWEEN、IS NULL、函数调用等），不能只写列名或字面量。

```sql
SELECT id, CASE WHEN amount >= 100 THEN 'large' WHEN amount >= 10 THEN 'medium' ELSE 'small' END AS amount_level FROM demo.s.orders
```

- 去重计数用 COUNT(DISTINCT 列)，例如 count(distinct user_id)；**没有 count_distinct(...) 这种函数写法**。

```sql
SELECT count(DISTINCT user_id) AS uv FROM demo.s.orders WHERE dt = '2026-01-01'
```

- ★JSON 与数组展开：取路径用 get_json_object(json, '$.a.b[0]')（返回裸文本，字符串不带引号）或
  json_extract(json, '$.a')（返回合法 JSON 文本，字符串带引号；多路径返回 JSON 数组）；
  把 JSON 数组 / 数组列展开成多行（一行变多行）写成
  FROM 表 t, UNNEST(数组表达式) AS u(item)
  —— 可加 `WITH ORDINALITY AS u(item, ord)` 取从 1 起的序号列；元素列 / 序号列名不能与左侧列重名；
  UNNEST 关系不能作为 JOIN 的一侧，也不能出现在 ON 里。输入不是数组会直接报错。

```sql
SELECT o.id, u.tag FROM demo.s.orders o, UNNEST(o.tags) AS u(tag) LIMIT 100
```

- 类型：BOOLEAN / TINYINT / SMALLINT / INT / BIGINT / FLOAT / DOUBLE / DECIMAL(p,s) / STRING / VARCHAR(n) / CHAR(n) /
  VARBINARY / JSON / DATE / TIME / TIMESTAMP / ARRAY<T> / MAP<K,V> / ROW(...) / UUID；没有 TEXT / DATETIME / BLOB / NUMBER 等别名。

### 4. 窗口与聚合

- 窗口函数：f() OVER (PARTITION BY ... ORDER BY ... [ROWS/RANGE 帧])。
  ★窗口的 PARTITION BY / ORDER BY / 参数里不得出现聚合函数（例如 OVER (ORDER BY sum(x)) 非法）——需先把聚合放到子查询里物化成一列再用。
  有 GROUP BY 时，窗口的 PARTITION BY / ORDER BY 只能引用分组键或常量。

```sql
SELECT id, user_id, row_number() OVER (PARTITION BY user_id ORDER BY created_at DESC) AS rn FROM demo.s.orders
```

- 多维分组：GROUP BY CUBE(a, b) / ROLLUP(a, b) / GROUPING SETS((a), (b), ())。

```sql
SELECT province, count(*) AS cnt FROM demo.s.orders GROUP BY ROLLUP(province)
```

- HAVING 里可以直接写聚合函数（如 HAVING sum(amount) > 100），不需要重复 GROUP BY 里的表达式。

```sql
SELECT user_id, count(*) AS cnt, sum(amount) AS total FROM demo.s.orders GROUP BY user_id HAVING sum(amount) > 100 ORDER BY total DESC LIMIT 10
```

### 5. DDL 能力（第一版）

- **只支持**：
  ① `CREATE TABLE c.s.t AS SELECT ...`（CTAS，表结构由 SELECT 输出类型推导，可用 `CREATE TABLE IF NOT EXISTS`）；
  ② `CREATE CATALOG c USING 连接器 WITH (k = v)` / `DROP CATALOG c` / `SHOW CREATE CATALOG c`（回显 catalog 的完整定义，可原样重放）；
  ③ `DROP TABLE c.s.t`；④ `TRUNCATE TABLE c.s.t`；⑤ `CREATE FUNCTION` / `DROP FUNCTION`。
- **不支持**：`CREATE TABLE t (列定义 ...)`（显式列定义 / COMMENT / NOT NULL / DEFAULT）、`CREATE SCHEMA` / `DROP SCHEMA`、
  `ALTER TABLE`（ADD / DROP / RENAME COLUMN）、`CREATE VIEW` / `DROP VIEW` ——
  这些语句虽然能被语法解析，但执行会报 `UnsupportedOperationException: 暂不支持执行的语句类型`。
- 用户要求建库 / 改表结构时，如实说明第一版不支持：建表只能用 CTAS；改结构只能 `DROP TABLE` + 重新 CTAS（先备份数据）。

## 二、方言转换速查（MySQL / ClickHouse → Dojao）

转换流程：先按本节逐条替换语法与函数，再用 check_sql 校验，通过后 execute_sql。
下文「原写法」里的函数 / 语法属于原方言，写入 Dojao 时必须替换成「Dojao 写法」列的目标形态。

### 2.1 MySQL → Dojao

| MySQL 原写法 | Dojao 写法 | 说明 |
|---|---|---|
| `LIMIT m, n` | `LIMIT n OFFSET m` | Dojao 不支持逗号分页；n = 行数，m = 偏移 |
| `IF(c, a, b)` | `if(c, a, b)` | 同一个函数，直接可用 |
| `IFNULL(a, b)` / `NVL(a, b)` | `ifnull(a, b)`（= `nvl(a, b)` / `if_null(a, b)`） | 空值替换 |
| `NOW()` | `now()` | 返回 'yyyy-MM-dd HH:mm:ss' 文本；`current_timestamp` 返回 TIMESTAMP 类型 |
| `DATE_FORMAT(d, '%Y-%m-%d')` | `date_format(d, 'yyyy-MM-dd')` | ★格式符是 Java 风格：%Y→yyyy、%m→MM、%d→dd、%H→HH、%i→mm、%s→ss |
| `UNIX_TIMESTAMP()` / `FROM_UNIXTIME(n)` | `unix_timestamp()` / `from_unixtime(n)` | 同名可用 |
| `GROUP_CONCAT(x)` | `collect_list(x)` | 返回数组（非字符串拼接）；无直接等价的字符串聚合，需要字符串时先收集再在应用层拼接 |
| `GROUP BY ... WITH ROLLUP` | `GROUP BY ROLLUP(...)` | 括号式调用 |
| `TEXT` / `DATETIME` / `BLOB` | `STRING` / `TIMESTAMP` / `VARBINARY` | 类型名按 Dojao 清单 |
| 反引号标识符 \`col\` | 可原样保留（反引号是合法标识符引用） | 与 DATA 无关的写法无需改 |
| `STRAIGHT_JOIN` / `ON DUPLICATE KEY UPDATE` / `LIMIT ... INTO` | 删除 / 改写 / 删除 | 引擎不支持，按标准 JOIN 与 INSERT 语义改写 |

MySQL 风格分页转换示例：

```sql
SELECT id FROM demo.s.orders ORDER BY id LIMIT 20 OFFSET 40
```

### 2.2 ClickHouse → Dojao

| ClickHouse 原写法 | Dojao 写法 | 说明 |
|---|---|---|
| `toDate(x)` / `toDateOrNull(x)` | `to_date(x)` | 取日期部分（→ DATE） |
| `formatDateTime(d, '%Y-%m-%d')` | `date_format(d, 'yyyy-MM-dd')` | ★格式符是 Java 风格，不是 ClickHouse 的 % 风格 |
| `uniqExact(x)` / `uniq(x)` | `count(DISTINCT x)` | 精确去重用 COUNT(DISTINCT)；近似去重不支持 |
| `ifNull(a, b)` | `ifnull(a, b)`（= `nvl(a, b)`） | 空值替换 |
| `arrayJoin(arr)` | `UNNEST(arr)`，且必须写在 FROM 侧展开：`FROM t, UNNEST(t.arr) AS u(v)` | 不能出现在 SELECT 列表里 |
| `JSONExtractString(j, 'k')` | `get_json_object(j, '$.k')` | 返回裸文本；嵌套路径 '$.a.b[0]' |
| `JSONExtract(j, 'k')` | `json_extract(j, '$.k')` | 返回合法 JSON 文本（字符串带引号） |
| `toString(x)` | `CAST(x AS STRING)` | 类型转换用 CAST |
| `toInt64(x)` / `toInt32(x)` | `CAST(x AS BIGINT)` / `CAST(x AS INT)` | 数值类型转换 |
| `LIMIT n BY key` | 子查询 + `row_number() OVER (PARTITION BY key ORDER BY ...)` 后 `WHERE rn <= n` | 引擎不支持 LIMIT BY |
| `PREWHERE c` | 合并进 `WHERE c` | PREWHERE 无对应语法 |
| 结尾的 `FINAL` / `SAMPLE ...` / `SETTINGS ...` / `FORMAT ...` | 删除 | 无对应语法，会影响解析 |
| `GLOBAL IN` / `GLOBAL JOIN` | 普通 `IN` / `JOIN` | GLOBAL 关键字删除即可 |
| `LEFT ANY JOIN` / `ANY LEFT JOIN` 等 | 普通 `LEFT JOIN`（按需先对右表按键去重） | 引擎只有 INNER / LEFT / RIGHT / FULL [OUTER] JOIN |
| `JOIN ... USING (k)` | `JOIN ... ON a.k = b.k` | 必须带 ON |
| `ON CLUSTER` / `ENGINE = ...` 等 DDL 子句 | 删除，改用 `CREATE TABLE ... AS SELECT`（CTAS） | 第一版 DDL 边界见 5 节 |

ClickHouse 风格 `LIMIT BY` 改写示例：

```sql
SELECT id, user_id, rn FROM (SELECT id, user_id, row_number() OVER (PARTITION BY user_id ORDER BY created_at DESC) AS rn FROM demo.s.orders) q WHERE rn <= 2
```

### 2.3 目标函数清单（供一致性校验）

以下列出第二节转换表里出现的全部 Dojao 目标函数名（每行一个）。
它们都必须存在于「可用 SQL 函数」目录中；请只从该目录挑选函数，不要臆造清单外的名字。

```dojao-functions
to_date
date_format
count
if
ifnull
nvl
now
current_timestamp
unix_timestamp
from_unixtime
collect_list
row_number
```

## 三、自检流程（必须遵守）

1. 写完 SQL 后先按以上方言自查一遍（尤其：引号、LIMIT、CASE、窗口聚合、类型名），再调用 **check_sql** 做语法 + 语义校验（不执行、不排队，零成本）；
2. 校验通过后，再调用 execute_sql 执行；
3. 若 check_sql 报错，按错误信息定位改写的对应句子，修改后再次 check_sql —— 不要重复提交同一条错误 SQL；
4. 从其他方言（MySQL / ClickHouse）翻译时，先按第二节逐条替换，再进入上面的自检流程。
