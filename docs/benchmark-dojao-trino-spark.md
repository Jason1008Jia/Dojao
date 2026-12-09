# Dojao / Trino / Spark 三引擎对比压测

> 目标：在**三台资源完全相同的机器**上，用**同一份数据、同一批 SQL**，对比 Dojao、Trino、Spark 三个引擎的
> 执行时间与运行现象（OOM / 溢写 / 报错 / 结果一致性）。
> 本文只负责**压测方法、资源对等前提、SQL 阶梯**与**空表格**；具体耗时由测试者填入。

---

## 0. 口径与免责

- 时间列一律填**客户端观测的墙钟时间（ms）**，取**预热后 3 次的中位数**（预热与重复规则见 §1.6）。
- 每个 SQL 都配一条**结果校验口径**（行数 + 数值列 SUM 校验和），三引擎必须一致；不一致即为 bug，比快慢更重要。
- 「现象」列记录**失败模式**：是否报错、是否 OOM、是否溢写落盘、是否降级、是否结果错。
- 引擎方言差异见 §4；SQL 尽量写成三引擎都能跑的形态，个别必须改写的在备注里注明。

---

## 0.5 场景定位与目标画像（为什么是这三台机上的这三个引擎）

**业务场景**：中型电商的**自建数据分析平台**（3 台 4C8G，无云、无预算加机器）。
数据 = Hive 埋点明细（1 亿行）+ MySQL 业务库（用户 / 商品 / 订单）。
典型诉求三类：**T+1 报表**、**临时 ad-hoc 分析**、**数据科学家用 Python 直接跑统计量 / 小模型**。

**目标画像（Persona）与各自关心的指标：**

| Persona | 日常工作 | 最关心 | 对应压测级别 |
|---|---|---|---|
| BI 分析师 | 拖报表、换维度、看趋势 | 秒级返回、别崩 | L0–L3、L7 |
| 数据工程师 | 调 join / 窗口、查倾斜、看溢写 | 稳定、可诊断、不 OOM | L4–L6、L8 |
| 数据科学家 | 用 **Python** 写 UDF / 统计量，不想碰 JVM 语言 | 零 JVM 门槛、结果可信 | L9 |

**定位差异（读数时的前提）**：Dojao / Trino 是 **MPP 交互式引擎**，Spark 是**批处理引擎**。
本表测的是**单查询交互式延迟** —— 这是 Dojao / Trino 的主场；Spark 在同资源下通常更慢，
但它的价值在容错与生态。**不要只看绝对时间**，要结合"谁在什么级别先崩 / 先降级"来解读。

---

## 0.6 Dojao 的定位与适用边界（★ 读表前先读这段）

**一句话定位：Dojao 是「小集群 + 跨源联邦 + 内存紧张 + 必须跑完」这个交叉区间里的引擎。**
它不跟 Trino/Spark 比绝对规模与吞吐，而是主动选择站在它们**最难受的区间**当正解 ——
本表 §1 的画像（3 节点 × 4C8G、worker 仅 5g、Hive 大表 ⋈ MySQL 维表）正是这个区间本身。

### 三条设计取舍（决定了读数怎么解读）

| 取舍 | 含义 | 对上表的意义 |
|---|---|---|
| **溢写是「减量」的，不是「搬运」的** | 窗口 `rn=1` 在溢写期即按组裁到 N 行（TopN 预裁剪）；高基数 GROUP BY 用**按 key 的 K 路归并**，峰值内存 = 文件数 × 单键状态，与 key 总数无关 | 跨过内存线后数据反而**变小**，L2/L4/L8 高基数场景不该崩 |
| **跨源联邦是一等公民** | 连接器彻底插件化；Hive/MySQL/PostgreSQL/ClickHouse 各自带列裁剪 + 谓词下推能力声明；列裁剪 P1（空列集保险丝）/P2（需求传播）/P3（analyzer 绑定）三层 | L5/L6 跨源 join 只读真正被引用的列，I/O 不该被「读全表」污染 |
| **内存是显式、可解释、可打印的预算** | `system.<role>.memory` 一个总量派生 heap / direct / `slot.memory` / `query.direct.limit`；全节点一个共享根分配器 `NodeMemory`；读端背压把「内存不够」变成「读得慢一点」 | 「现象」列应记录**峰值内存 + 是否落盘**；Dojao 的失败模式应是**查询级报错**而非**节点被内核杀** |

### 边界（不吹：出了区间它不该被拿来比）

- **规模上限**：真要 20+ 节点、纯内存 PB 级、追求绝对吞吐 —— Trino/Spark 仍占优，Dojao 不在此竞争。
- **成熟度**：Dojao 是年轻引擎，边界 case 的硬度不及 Trino/Spark（本表「现象」列若出现莫名错行 / 截断，优先怀疑引擎而非数据）。
- **容错**：Trino 有 fault-tolerant execution / task retry，Spark 有 AQE 与完整调度；Dojao 的容错是**隐式**的（溢写路径内部兜底），不足以对标。

### 「溢写线」判据（评价 Trino 这类引擎别只看内存态数字）

Trino 官方文档 **Spill to disk** 明确：

- 溢写是 **legacy** 功能（"The spill to disk feature and implementation are a **legacy functionality**"），官方建议转向 fault-tolerant execution；
- 一旦被迫溢写，耗时可能 **"by orders of magnitude"** 劣于纯内存；
- 窗口溢写 **"does not work in all cases, such as when a single window is very large"**；
- 开启溢写**也不保证成功**，可能在从磁盘读回时 OOM。

⇒ 对同一台机器上的同一条 SQL，Trino 的表现是**条件式**的：空载不溢写时又快又稳，负载触发溢写后**慢几个数量级且不可复现**。
**因此比较时必须同时报两件事：内存态数字 与 是否跨过溢写线；只报前者会得出误导性结论。**
而 Dojao 这条查询的窗口溢写是 **TopN 减量**，算法结构上就不在 Trino「保量全排序」的坏区间里 —— 这是本表最该被读出来的差异。

---

## 1. 资源对等前提（★ 强制约束）

**核心约定：三个引擎都跑在同样的三台机器上，每台机器的 CPU / 内存 / 数据可见性相同。**
任何一方偷偷多给资源，这次对比就作废。

### 1.1 集群硬件（三引擎共用）

| 项 | 值 | 说明 |
|---|---|---|
| 节点数 | **3** | `192.168.10.1` / `192.168.10.2` / `192.168.10.3` |
| 每节点 CPU | **4 vCPU** | 三引擎都按 4 核限 |
| 每节点内存 | **8 GB** | 三引擎都按 8 GB 限 |
| 角色 | node3 = 主控（Master / Coordinator / Driver）+ 也跑 1 个 Worker；node1/node2 = Worker | 三引擎角色拓扑对齐 |
| 存储 | HDFS（Hive 数据）+ 本地盘（溢写） | 三引擎读同一份 HDFS / MySQL |
| 总配额 | **3 × (4C / 8G) = 12 核 / 24 G** | 每引擎可用 Worker 内存 = 3 × 5g = 15g |

> 若实际机器不是 4C8G，请**等比例**改写 §1.2–§1.4 里的数字，保持"三引擎每节点预算相同"即可。

### 1.2 Dojao 配置（现状，`conf/dojao.conf`）

```properties
# 每节点：Master 2g（堆 1g + 堆外 1g）；Worker 5g（堆 2.5g + 堆外 2.5g）
system.master.memory = 2g
system.worker.memory = 5g
system.master.parallelism = 8      # 每 query 并行分区数
system.worker.parallelism = 8      # 单 Worker 任务池容量
system.master.agg.memory = 256M    # Master 侧回退聚合预算（刻意小 → 提前溢写）
query.spill.ratio = 0.8            # 算子内存达 slot.memory × 0.8 触发溢写
query.spill.dir = /data1/dojao-spill,/data2/dojao-spill   # ★别放 /tmp（tmpfs=内存盘）
```
- 派生：`query.slot.memory`（每算子内存预算）、`query.direct.limit`（单算子 Arrow 堆外上限）由上述自动算出。
- 认定：**Dojao 每节点引擎预算 = 5g**（其中 2.5g 堆 + 2.5g Arrow 堆外）。

### 1.3 Trino 等资源约束配置

拓扑：node3 = Coordinator(+Worker)，node1 / node2 = Worker（共 3 个 Worker）。

**`etc/jvm.config`（每个节点一致）**
```
-server
-Xmx5G                     # 与 Dojao 每节点 5g 对齐（Trino 全部走堆）
-XX:+UseG1GC
-XX:G1HeapRegionSize=32M
-XX:+ExplicitGCInvokesConcurrent
-XX:+HeapDumpOnOutOfMemoryError
-Djdk.attach.allowAttachSelf=true
```
> Coordinator 节点若要留给 Catalog / 元数据，可让其 `-Xmx5G` 不变、只把 Worker 并发调小；**不要给 Coordinator 额外加内存**。

**`etc/config.properties`（Coordinator）**
```properties
coordinator=true
node-scheduler.include-coordinator=true      # 与 Dojao「node3 兼跑 Worker」对齐
http-server.http.port=8080
discovery.uri=http://192.168.10.3:8080
query.max-memory=15GB                        # = 3 × 5g（集群总）
query.max-memory-per-node=5GB                # = 每节点 5g
query.max-total-memory-per-node=6GB
```

**`etc/config.properties`（Worker 节点）**
```properties
coordinator=false
http-server.http.port=8080
discovery.uri=http://192.168.10.3:8080
query.max-memory-per-node=5GB
```

**`etc/catalog/hive.properties`（每节点）**
```properties
connector.name=hive
hive.metastore.uri=thrift://192.168.10.1:9083
```
**`etc/catalog/mysql.properties`（每节点）**
```properties
connector.name=mysql
connection-url=jdbc:mysql://192.168.10.2:3306
connection-user=root
connection-password=123456
```

### 1.4 Spark 等资源约束配置

拓扑：node3 = Driver(+Executor)，node1 / node2 = Executor（共 3 个 Executor，每节点 1 个）。

**提交参数（`spark-submit` / `spark-defaults.conf`）**
```properties
spark.master                     spark://192.168.10.3:7077     # 或 yarn，视环境
spark.driver.memory              2g                         # 与 Dojao Master 2g 对齐
spark.driver.cores               1
spark.executor.instances         3                          # 每节点 1 个
spark.executor.cores             4                          # 每节点 4 核对齐
spark.executor.memory            5g                         # 与 Dojao Worker 5g 对齐
spark.executor.memoryOverhead    1g                         # 堆外（对齐 Dojao 的堆外）
spark.sql.shuffle.partitions     12                         # = 4 核 × 3 节点（对齐 Dojao 并行度量级）
spark.sql.adaptive.enabled       false                      # ★关掉 AQE，避免运行期改判；要测 AQE 另开一轮
spark.sql.adaptive.coalescePartitions.enabled false
spark.memory.fraction            0.6
spark.memory.storageFraction     0.5
spark.serializer                 org.apache.spark.serializer.KryoSerializer
```
- Spark 读 Hive：`spark.sql.catalogImplementation=hive` + `spark.hadoop.hive.metastore.uris=thrift://192.168.10.1:9083`。
- Spark 读 MySQL：启动时注册临时视图（每个 JDBC 表一条）：
  ```sql
  CREATE OR REPLACE TEMPORARY VIEW users
  USING jdbc OPTIONS (url 'jdbc:mysql://192.168.10.2:3306/dga', dbtable 'users',
                      user 'root', password '123456');
  ```
  （Trino/Dojao 用 `catalog.schema.table` 三段名，Spark 需把 `mysql.dga.users` 拆成视图名 `users`。）

### 1.5 数据可见性（三引擎看到同一份数据）

| 数据 | Dojao | Trino | Spark |
|---|---|---|---|
| Hive `dojao_test.ods_user_behavior`（1 亿行 / 30 分区 / ORC） | `hive.dojao_test.ods_user_behavior` | `hive.dojao_test.ods_user_behavior` | `dojao_test.ods_user_behavior`（Hive catalog） |
| MySQL `dga.users`(50万) / `products`(10万) / `categories`(100) / `user_actions`(800万) | `mysql_catalog.dga.users` 等 | `mysql.dga.users` 等 | 临时视图 `users` / `products` / `categories` |

> ★ 三引擎必须**指向同一个 Hive Metastore**、**同一个 MySQL 实例**，且**数据版本冻结**（测试期间不写入）。

### 1.6 测量方法（★ 三引擎统一执行）

1. **预热**：每条 SQL 先跑 **1 次**丢弃（填 JVM / 文件缓存 / Catalog 缓存）。
2. **正式**：连跑 **3 次**，记录 3 个数，表里填**中位数**（也在备注里写上 max/min 抖动）。
3. **缓存**：跨引擎对比时，若无法清 OS page cache，至少**三引擎各预热一次后再计时**，并**同一天同一时段**测完，避免冷热盘差异。
4. **并发**：单条 SQL 串行执行，**不要并发压**（本表测的是单查询延迟）。
5. **超时**：设统一上限（建议 **10 分钟**）；超时记 `TIMEOUT`，不要一直等。
6. **资源采样**：跑每类的代表 SQL 时，用 `top -H` / `jstat -gc` 记录**峰值内存**与**是否落盘溢写**，填入「现象」列。

---

## 2. 表与数据规模（造数脚本 `HiveBehaviorGen` 口径）

**Hive `dojao_test.ods_user_behavior`（EXTERNAL / ORC / PARTITIONED BY dt）**
```sql
event_id bigint, user_id bigint, product_id bigint, category_id int,
session_id string, event_type string, event_time string, device_type string,
city string, duration_seconds int, quantity int, amount double
PARTITIONED BY (dt string)   -- 30 天：2026-09-01..2026-09-30，共 1 亿行
```
数据特征（决定压测难度）：
- **用户三段式重尾**：0.2% 头部用户占 40% 行为，1.8% 次热占 30%，长尾 30% —— **天然倾斜数据**。
- 事件漏斗：view 72% / click 13% / add_cart 6% / favorite 4% / order 3% / pay 1.7% / **refund 0.3%（amount 为负）**。
- `quantity` 仅 add_cart 起非 0；`amount` 仅 order/pay/refund 非 0 → **`SUM(amount)` 是净额**。

**MySQL `dga`**
```sql
users(user_id, city, province, age, ...)      -- 约 50 万
products(id, category_id, price, sold_count)  -- 约 10 万
categories(id, name, ...)                     -- 约 100
user_actions(...)                             -- 约 800 万（业务行为日志，非分区）
```
> 列名以实际库为准；不确定列已在 SQL 备注里标注 `?`。

---

## 3. 压测 SQL 阶梯（难度递增）

> **填表约定**：`Dojao(ms)` / `Trino(ms)` / `Spark(ms)` 填中位数；`结果一致`填 ✔/✘；`现象`填失败模式或关键观察。
> 未跑通的引擎在时间列写 `ERR: <原因>` 或 `TIMEOUT`，**不要留空**——这本身就是重点结论。

---

### L0 · 连通性与元数据（冒烟）

| # | SQL | Dojao(ms) | Trino(ms) | Spark(ms) | 结果一致 | 现象 / 备注 |
|---|---|---|---|---|---|---|
| Q0.1 | `SELECT 1` | | | | | 纯客户端往返 |
| Q0.2 | `SELECT COUNT(*) FROM hive.dojao_test.ods_user_behavior WHERE dt = '2026-09-01'` | | | | | 单分区计数（~333 万行/天） |
| Q0.3 | `SELECT COUNT(*) FROM hive.dojao_test.ods_user_behavior` | | | | | 全表计数（1 亿行） |

---

### L1 · 单表扫描 / 投影（列裁剪 + 分区裁剪）

| # | SQL | Dojao(ms) | Trino(ms) | Spark(ms) | 结果一致 | 现象 / 备注 |
|---|---|---|---|---|---|---|
| Q1.1 | `SELECT user_id FROM hive.dojao_test.ods_user_behavior WHERE dt = '2026-09-01' LIMIT 1000` | | | | | 单列 + 单分区（测列裁剪是否真只读 1 列） |
| Q1.2 | `SELECT user_id, product_id, amount, event_time FROM hive.dojao_test.ods_user_behavior WHERE dt = '2026-09-01'` | | | | | 4 列投影 |
| Q1.3 | `SELECT * FROM hive.dojao_test.ods_user_behavior WHERE dt = '2026-09-01'` | | | | | 12 列全投影（最坏列裁剪对照） |
| Q1.4 | `SELECT COUNT(*) FROM hive.dojao_test.ods_user_behavior WHERE dt BETWEEN '2026-09-01' AND '2026-09-30'` | | | | | 30 分区全扫（Q0.2 的 ×30 对照） |
| Q1.5 | `SELECT user_id, amount FROM hive.dojao_test.ods_user_behavior WHERE dt IN ('2026-09-01','2026-09-15','2026-09-30') AND event_type = 'pay'` | | | | | 分区裁剪 + 选择率过滤（pay 仅 1.7%） |

---

### L2 · 单表聚合

| # | SQL | Dojao(ms) | Trino(ms) | Spark(ms) | 结果一致 | 现象 / 备注 |
|---|---|---|---|---|---|---|
| Q2.1 | `SELECT event_type, COUNT(*) AS c FROM hive.dojao_test.ods_user_behavior WHERE dt BETWEEN '2026-09-01' AND '2026-09-30' GROUP BY event_type` | | | | | 低基数分组（7 组），全表 |
| Q2.2 | `SELECT COUNT(DISTINCT user_id) AS uv FROM hive.dojao_test.ods_user_behavior WHERE dt BETWEEN '2026-09-01' AND '2026-09-30'` | | | | | 高基数去重（~50 万） |
| Q2.3 | `SELECT category_id, SUM(amount) AS amt, AVG(duration_seconds) AS dur FROM hive.dojao_test.ods_user_behavior WHERE dt BETWEEN '2026-09-01' AND '2026-09-30' AND event_type IN ('order','pay','refund') GROUP BY category_id` | | | | | 中基数分组 + 含负值净额 |
| Q2.4 | `SELECT user_id, COUNT(*) AS c FROM hive.dojao_test.ods_user_behavior WHERE dt BETWEEN '2026-09-01' AND '2026-09-30' GROUP BY user_id ORDER BY c DESC LIMIT 20` | | | | | ★**倾斜**：高基数分组（~50 万）+ top-N |
| Q2.5 | `SELECT dt, event_type, COUNT(*) AS c FROM hive.dojao_test.ods_user_behavior WHERE dt BETWEEN '2026-09-01' AND '2026-09-30' GROUP BY dt, event_type` | | | | | 210 组多列分组 |
| Q2.6 | `SELECT COUNT(DISTINCT session_id) AS sessions FROM hive.dojao_test.ods_user_behavior WHERE dt = '2026-09-01'` | | | | | 超高基数去重（单天） |

---

### L3 · 排序 / TOP-N / HAVING

| # | SQL | Dojao(ms) | Trino(ms) | Spark(ms) | 结果一致 | 现象 / 备注 |
|---|---|---|---|---|---|---|
| Q3.1 | `SELECT city, SUM(amount) AS amt FROM hive.dojao_test.ods_user_behavior WHERE dt BETWEEN '2026-09-01' AND '2026-09-30' AND event_type = 'pay' GROUP BY city ORDER BY amt DESC LIMIT 10` | | | | | 分组 + 排序 + top-10 |
| Q3.2 | `SELECT user_id, COUNT(*) AS c FROM hive.dojao_test.ods_user_behavior WHERE dt BETWEEN '2026-09-01' AND '2026-09-30' GROUP BY user_id HAVING COUNT(*) > 500 ORDER BY c DESC LIMIT 50` | | | | | HAVING + 倾斜 |
| Q3.3 | `SELECT event_id, event_time FROM hive.dojao_test.ods_user_behavior WHERE dt = '2026-09-01' ORDER BY event_time DESC LIMIT 100` | | | | | 带 LIMIT 的全局排序 |
| Q3.4 | `SELECT event_id, event_time FROM hive.dojao_test.ods_user_behavior WHERE dt = '2026-09-01' ORDER BY event_time DESC` | | | | | ★**无 LIMIT 全局排序**（测 Dojao `query.sort.topSpillPolicy=error`；Trino/Spark 会物化/溢写） |

---

### L4 · 窗口函数

| # | SQL | Dojao(ms) | Trino(ms) | Spark(ms) | 结果一致 | 现象 / 备注 |
|---|---|---|---|---|---|---|
| Q4.1 | `SELECT user_id, event_time, ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY event_time DESC) AS rn FROM hive.dojao_test.ods_user_behavior WHERE dt = '2026-09-01'` | | | | | 高基数分区窗口（~50 万分区） |
| Q4.2 | `SELECT user_id, amount, SUM(amount) OVER (PARTITION BY user_id) AS user_amt FROM hive.dojao_test.ods_user_behavior WHERE dt = '2026-09-01'` | | | | | 分区内累计（含倾斜用户） |
| Q4.3 | `SELECT event_id, amount, RANK() OVER (ORDER BY amount DESC) AS rk FROM hive.dojao_test.ods_user_behavior WHERE dt = '2026-09-01' AND event_type = 'pay'` | | | | | **全局窗口**（单分区 → 易成瓶颈） |
| Q4.4 | `SELECT user_id, category_id, ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY event_time DESC) AS rn, COUNT(*) OVER (PARTITION BY category_id) AS cat_cnt FROM hive.dojao_test.ods_user_behavior WHERE dt = '2026-09-01'` | | | | | 多个不同分区窗口 |
| Q4.5 | `SELECT * FROM (SELECT user_id, session_id, event_time, LAG(event_time) OVER (PARTITION BY session_id ORDER BY event_time) AS prev_t FROM hive.dojao_test.ods_user_behavior WHERE dt = '2026-09-01') t WHERE prev_t IS NOT NULL` | | | | | 派生表 + 窗口 + LAG（会话内） |

---

### L5 · 跨源 JOIN（Hive ⋈ MySQL）

| # | SQL | Dojao(ms) | Trino(ms) | Spark(ms) | 结果一致 | 现象 / 备注 |
|---|---|---|---|---|---|---|
| Q5.1 | `SELECT u.city, COUNT(*) AS c FROM hive.dojao_test.ods_user_behavior b JOIN mysql_catalog.dga.users u ON b.user_id = u.user_id WHERE b.dt BETWEEN '2026-09-01' AND '2026-09-30' GROUP BY u.city` | | | | | ★大表 ⋈ 小维表（广播候选） |
| Q5.2 | `SELECT p.category_id, SUM(b.amount) AS amt FROM hive.dojao_test.ods_user_behavior b JOIN mysql_catalog.dga.products p ON b.product_id = p.id WHERE b.dt = '2026-09-01' GROUP BY p.category_id` | | | | | 事实 ⋈ 维表 + 聚合 |
| Q5.3 | `SELECT u.city, b.event_type, COUNT(*) AS c FROM hive.dojao_test.ods_user_behavior b JOIN mysql_catalog.dga.users u ON b.user_id = u.user_id WHERE b.dt BETWEEN '2026-09-01' AND '2026-09-30' AND b.event_type = 'pay' GROUP BY u.city, b.event_type` | | | | | join + 双列分组 |
| Q5.4 | `SELECT b.user_id, u.city, SUM(b.amount) OVER (PARTITION BY u.city) AS city_amt FROM hive.dojao_test.ods_user_behavior b JOIN mysql_catalog.dga.users u ON b.user_id = u.user_id WHERE b.dt BETWEEN '2026-09-01' AND '2026-09-30' AND b.event_type = 'pay'` | | | | | ★join → 窗口（链式分布式路径） |
| Q5.5 | `SELECT u.city, p.category_id, COUNT(*) AS c FROM hive.dojao_test.ods_user_behavior b JOIN mysql_catalog.dga.users u ON b.user_id = u.user_id JOIN mysql_catalog.dga.products p ON b.product_id = p.id WHERE b.dt BETWEEN '2026-09-01' AND '2026-09-30' GROUP BY u.city, p.category_id` | | | | | 3 表 join 链 + 聚合 |
| Q5.6 | `SELECT b.user_id, a.event_type, COUNT(*) AS c FROM hive.dojao_test.ods_user_behavior b JOIN mysql_catalog.dga.user_actions a ON b.user_id = a.user_id WHERE b.dt = '2026-09-01' GROUP BY b.user_id, a.event_type` | | | | | ★大表 ⋈ 大表（800万 × 333万，多对多膨胀）`user_id?` |

---

### L6 · 子查询 / CTE

| # | SQL | Dojao(ms) | Trino(ms) | Spark(ms) | 结果一致 | 现象 / 备注 |
|---|---|---|---|---|---|---|
| Q6.1 | `SELECT COUNT(*) AS c FROM hive.dojao_test.ods_user_behavior b WHERE b.dt BETWEEN '2026-09-01' AND '2026-09-30' AND b.user_id IN (SELECT user_id FROM mysql_catalog.dga.users WHERE city = '北京')` | | | | | `IN` 子查询 |
| Q6.2 | `SELECT t.city, SUM(t.amt) AS amt FROM (SELECT u.city AS city, b.amount AS amt FROM hive.dojao_test.ods_user_behavior b JOIN mysql_catalog.dga.users u ON b.user_id = u.user_id WHERE b.dt BETWEEN '2026-09-01' AND '2026-09-30' AND b.event_type = 'pay') t GROUP BY t.city ORDER BY amt DESC LIMIT 10` | | | | | 派生表 + 外层聚合 |
| Q6.3 | `WITH pays AS (SELECT b.user_id, b.amount FROM hive.dojao_test.ods_user_behavior b WHERE b.dt BETWEEN '2026-09-01' AND '2026-09-30' AND b.event_type = 'pay'), top AS (SELECT user_id, SUM(amount) AS amt FROM pays GROUP BY user_id ORDER BY amt DESC LIMIT 100) SELECT t.user_id, u.city, t.amt FROM top t JOIN mysql_catalog.dga.users u ON t.user_id = u.user_id` | | | | | 多 CTE 链（CTE 引 CTE） |
| Q6.4 | `SELECT u.city, (SELECT COUNT(*) FROM hive.dojao_test.ods_user_behavior b WHERE b.user_id = u.user_id AND b.event_type = 'pay' AND b.dt = '2026-09-01') AS pay_cnt FROM mysql_catalog.dga.users u` | | | | | ★相关标量子查询（去相关） |

---

### L7 · 综合复杂

| # | SQL | Dojao(ms) | Trino(ms) | Spark(ms) | 结果一致 | 现象 / 备注 |
|---|---|---|---|---|---|---|
| Q7.1 | `SELECT b.user_id, u.city, SUM(b.amount) AS user_amt, RANK() OVER (PARTITION BY u.city ORDER BY SUM(b.amount) DESC) AS city_rk FROM hive.dojao_test.ods_user_behavior b JOIN mysql_catalog.dga.users u ON b.user_id = u.user_id WHERE b.dt BETWEEN '2026-09-01' AND '2026-09-30' AND b.event_type = 'pay' GROUP BY b.user_id, u.city` | | | | | ★聚合 + 窗口同时（窗口在 GROUP BY 之后，ORDER BY 引用聚合） |
| Q7.2 | `SELECT city, event_type, COUNT(*) AS c FROM hive.dojao_test.ods_user_behavior WHERE dt BETWEEN '2026-09-01' AND '2026-09-30' AND event_type IN ('view','pay') GROUP BY GROUPING SETS ((city),(event_type),())` | | | | | GROUPING SETS（多维聚合） |
| Q7.3 | `SELECT city, SUM(amt) AS amt FROM (SELECT city, amount AS amt FROM hive.dojao_test.ods_user_behavior WHERE dt = '2026-09-01' AND event_type='pay' UNION ALL SELECT city, amount AS amt FROM hive.dojao_test.ods_user_behavior WHERE dt = '2026-09-15' AND event_type='pay') t GROUP BY city ORDER BY amt DESC LIMIT 10` | | | | | UNION ALL + 外层聚合 |
| Q7.4 | `SELECT dt, COUNT(DISTINCT session_id) AS sessions, SUM(amount) AS gmv FROM hive.dojao_test.ods_user_behavior WHERE dt BETWEEN '2026-09-01' AND '2026-09-30' GROUP BY dt ORDER BY dt` | | | | | 30 天趋势（日均去重会话） |
| Q7.5 | `SELECT step, COUNT(*) AS users FROM (SELECT user_id, CASE WHEN event_type='view' THEN 1 WHEN event_type='add_cart' THEN 2 WHEN event_type='order' THEN 3 WHEN event_type='pay' THEN 4 END AS step FROM hive.dojao_test.ods_user_behavior WHERE dt = '2026-09-01' AND event_type IN ('view','add_cart','order','pay')) t WHERE step IS NOT NULL GROUP BY step ORDER BY step` | | | | | 漏斗分步计数 |

---

### L8 · 极端压力（看谁先崩）

| # | SQL | Dojao(ms) | Trino(ms) | Spark(ms) | 结果一致 | 现象 / 备注 |
|---|---|---|---|---|---|---|
| Q8.1 | `SELECT * FROM hive.dojao_test.ods_user_behavior` | | | | | 全表全列 1 亿行（最坏 I/O） |
| Q8.2 | `SELECT COUNT(*) AS c FROM hive.dojao_test.ods_user_behavior b JOIN mysql_catalog.dga.user_actions a ON b.dt >= '2026-09-01'` | | | | | ★**非等值 join**（笛卡尔风险；预期触发各自的内存保护/超时） |
| Q8.3 | `SELECT COUNT(*) AS c FROM (SELECT DISTINCT user_id, session_id FROM hive.dojao_test.ods_user_behavior WHERE dt BETWEEN '2026-09-01' AND '2026-09-30') t` | | | | | 高基数复合去重（全表） |
| Q8.4 | `SELECT user_id, SUM(amount) AS amt, ROW_NUMBER() OVER (ORDER BY SUM(amount) DESC) AS rk FROM hive.dojao_test.ods_user_behavior WHERE dt BETWEEN '2026-09-01' AND '2026-09-30' AND event_type='pay' GROUP BY user_id` | | | | | ★高基数分组 + **全局窗口** + 倾斜（三难点叠加） |
| Q8.5 | `WITH base AS (SELECT user_id, city, SUM(amount) AS amt FROM hive.dojao_test.ods_user_behavior WHERE dt BETWEEN '2026-09-01' AND '2026-09-30' GROUP BY user_id, city), ranked AS (SELECT user_id, city, amt, RANK() OVER (PARTITION BY city ORDER BY amt DESC) AS rk FROM base) SELECT r.city, COUNT(*) AS cnt, AVG(r.amt) AS avg_amt FROM ranked r WHERE r.rk <= 10 GROUP BY r.city ORDER BY avg_amt DESC` | | | | | ★深层 CTE + 聚合 + 窗口 + 二次聚合全叠加 |

---

### L9 · Python 外挂函数（UDF / UDAF）—— Dojao 差异化

> **场景**：数据科学家把 Python 统计量 / 小模型注册成 SQL 函数，**不写一行 JVM 语言、不打 jar**。
> Dojao 走 `CREATE FUNCTION type='python'`（Arrow Flight sidecar，代码由 `code_path` 指定）；
> Trino 需 Java jar（`CREATE FUNCTION ... LANGUAGE JAVA`）；Spark 需 Scala/Java UDF 或 PySpark `pandas_udf`。
> 本级别同时记录「**注册成本**（是否要编译 / 重启）」「单函数吞吐」「与内置实现的**结果一致性**」。

**Dojao 前置注册（一次性，路径按实际安装目录）**：
```sql
CREATE FUNCTION is_high      WITH (type='python',
    code_path='/opt/module/dojao/python/dojao_udf/examples/my_fns.py', class_name='my_fns.is_high_deco');
CREATE FUNCTION stddev_py    WITH (type='python',
    code_path='/opt/module/dojao/python/dojao_udf/examples/my_fns.py', class_name='my_fns.stddev');
CREATE FUNCTION weighted_avg WITH (type='python',
    code_path='/opt/module/dojao/python/dojao_udf/examples/my_fns.py', class_name='my_fns.WeightedAvgDeco');
```
> Spark 对照：`spark.udf.register` / `pandas_udf`（PySpark）；Trino 对照：Java UDF jar + `CREATE FUNCTION`。
> 若某引擎的等价实现代价过大，**时间列写 `N/A: <原因>`**（这本身就是差异化结论）。

| # | SQL | Dojao(ms) | Trino(ms) | Spark(ms) | 结果一致 | 现象 / 备注 |
|---|---|---|---|---|---|---|
| Q9.1 | `SELECT user_id, amount, is_high(amount) AS flag FROM hive.dojao_test.ods_user_behavior WHERE dt = '2026-09-01' LIMIT 1000` | | | | | 标量 UDF 逐行投影（对照纯 SQL `amount>=5`） |
| Q9.2 | `SELECT product_id, stddev_py(amount) AS sd FROM hive.dojao_test.ods_user_behavior WHERE dt BETWEEN '2026-09-01' AND '2026-09-30' GROUP BY product_id` | | | | | ★收集型 UDAF（每 key 攒值后一次性算），中基数分组 |
| Q9.3 | `SELECT c.name, weighted_avg(amount, duration_seconds) AS wavg FROM hive.dojao_test.ods_user_behavior b JOIN mysql_catalog.dga.products p ON b.product_id = p.id JOIN mysql_catalog.dga.categories c ON p.category_id = c.id WHERE b.dt BETWEEN '2026-09-01' AND '2026-09-30' AND b.event_type = 'pay' GROUP BY c.name` | | | | | ★UDAF + 跨源 join + 分组（真业务口径） |
| Q9.4 | `SELECT COUNT(*) AS c FROM hive.dojao_test.ods_user_behavior WHERE dt = '2026-09-01' AND CAST(amount AS double) > 1000 AND is_high(duration_seconds) = 1` | | | | | ★UDF 与 `CAST` 混用在 WHERE（Dojao 两者均原生） |
| Q9.5 | `SELECT COUNT(*) AS c FROM (SELECT product_id, stddev_py(amount) AS sd_py, stddev(amount) AS sd_builtin FROM hive.dojao_test.ods_user_behavior WHERE dt BETWEEN '2026-09-01' AND '2026-09-30' GROUP BY product_id) t WHERE ABS(sd_py - sd_builtin) > 1e-9` | | | | | ★**结果自证**：外挂 stddev 与内置 stddev 逐组比对，期望计数 = 0 |

> **记录口径**：Dojao 首次调用会**懒拉起 sidecar**（冷启动开销只计第一项预热）；重点看 Q9.2/Q9.3 的**逐组往返放大**是否成为瓶颈（大分组数 × 每 key 一次计算）。

---

## 4. 方言差异（写 SQL 时注意）

| 主题 | Dojao / Trino | Spark SQL |
|---|---|---|
| 三段表名 | `hive.dojao_test.ods_user_behavior` / `mysql.dga.users` | `dojao_test.ods_user_behavior`；MySQL 表需先 `CREATE TEMPORARY VIEW` |
| 标识符引号 | 双引号 / 反引号 | 反引号 `` `col` `` |
| 字符串日期 | `dt BETWEEN '2026-09-01' AND '2026-09-30'` 直接比较 string | 同（`dt` 为 string 分区列） |
| 窗口帧默认 | `RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW` | 同（默认 RANGE，但排序值相等时行为差异需注意） |
| `GROUPING SETS` | 支持 | 支持 |
| `APPROX_DISTINCT` | Trino/Spark 有 | Dojao 用精确 `COUNT(DISTINCT)` |
| 自定义函数 | Dojao `type='python'`（无 JVM 语言门槛）；Trino 需 Java jar | Spark 用 Scala/Java UDF 或 PySpark `pandas_udf` |
| `CAST(x AS type)` | 三引擎均支持（Dojao 覆盖 double/bigint/decimal(p,s)/varchar(n)/date/time/timestamp/boolean 等） | 同左 |

---

## 5. 观察重点（"会出现什么情况"清单）

跑完填表时，重点记录以下**失败/差异模式**：

1. **Dojao**
   - `[Hive] 投影下推：请求 0 列 [] → 读全列`？→ 列裁剪失效（静默多读 I/O）。
   - 聚合/窗口算子**溢写落盘**（`query.spill.dir` 有文件）？槽内存是否打满 `query.slot.memory`。
   - HashJoin fanout 超预算 → `Operator Limit next failed / OutOfMemoryException`（不可溢写算子 fail-fast）。
   - 无 LIMIT 全局排序 → `query.sort.topSpillPolicy=error` 是否如期拒绝。
   - 分布式 vs 单机回退（Master 侧 `system.master.agg.memory=256M` 是否成为瓶颈）。
   - Python 外挂函数（L9）：sidecar **冷启动**开销（首次调用）／大分组数下**逐组往返**放大／缺依赖时
     `CREATE FUNCTION` 是否**明确报错**（懒启动设计：错误在创建/使用时报给用户，而非埋在启动日志）。
2. **Trino**
   - `Query exceeded per-node memory limit of 5GB` → 明确报错（Trino 的口径）。
   - Spill 到磁盘（`spill-enabled=true` 时）；未开则直接失败。
   - Coordinator 是否成为瓶颈（`node-scheduler.include-coordinator=true`）。
3. **Spark**
   - Executor `Container killed by YARN / exit 137`（OOM）或 shuffle spill 到磁盘。
   - 任务倾斜：某几个 task 远慢于其他（`user_id` 高基数分组）。
   - AQE 关闭后是否明显更慢/更易 OOM（对照开 AQE 再跑一轮）。
4. **结果一致性（最重要）**
   - 行数 + 校验和是否三引擎一致；**不一致立刻停下定位**，不要只看时间。
   - 空值语义（`SUM` 遇 NULL、`COUNT(DISTINCT)` 遇 NULL）是否一致。
   - 小数精度（`AVG`/`SUM(double)` 末位差异属正常，记录即可）。

---

## 6. 结果汇总表（填完后回填）

| 级别 | 主题 | Dojao 中位(ms) | Trino 中位(ms) | Spark 中位(ms) | 谁最快 | 关键差异/故障 |
|---|---|---|---|---|---|---|
| L0 | 冒烟 | | | | | |
| L1 | 扫描/投影 | | | | | |
| L2 | 单表聚合 | | | | | |
| L3 | 排序/HAVING | | | | | |
| L4 | 窗口 | | | | | |
| L5 | 跨源 join | | | | | |
| L6 | 子查询/CTE | | | | | |
| L7 | 综合 | | | | | |
| L8 | 极端压力 | | | | | |
| L9 | Python 外挂函数 | | | | | |

---

## 7. 已知边界（填表时留意，避免误判为 bug）

- Dojao：HashJoin 不可溢写，超预算 **fail-fast 报错**（设计取舍，非 bug）。
- Dojao：无 LIMIT 的全局 ORDER BY 默认**拒绝**（`query.sort.topSpillPolicy=error`）。
- Trino：默认内存超限**直接失败**，除非开 spill。
- Spark：AQE 关闭后可能因静态并行度不当而抖动 —— 这是配置问题，不是引擎能力。
- 三引擎**并行度口径不同**（Dojao 8/节点、Trino 按 split、Spark 按 partition），已在 §1 对齐到同量级，但不可能逐位相同，时间差异需结合并行度解读。
