// ==================== 编辑器默认 catalog：两段式表名 → 三段式（纯函数） ====================
//
// 用户选中顶部 catalog 后，编辑器里写两段式 `schema.table`，提交前自动补成
// `catalog.schema.table`。这里只放「纯文本处理」：
//   · 不碰 DOM / 全局状态，方便单测与复用；
//   · 只改「表引用位置」且第一段命中当前 catalog 真实 schema 的两段名；
//   · 字符串、注释、引号标识符内的文本原样保留；三段式（含更多段）不动。
//
// 覆盖的语句形态（常用 DDL / DML / 工具语句）：
//   SELECT / WITH / 子查询 / JOIN、INSERT INTO|OVERWRITE、UPDATE、DELETE FROM、
//   CREATE|DROP|ALTER TABLE / VIEW / FUNCTION、TRUNCATE TABLE、DESC|DESCRIBE
//   [FORMATTED|EXTENDED|PRETTY] [TABLE|VIEW|FUNCTION]、SHOW COLUMNS FROM|IN、
//   SHOW PARTITIONS、SHOW TBLPROPERTIES、SHOW CREATE TABLE、ANALYZE TABLE、
//   MSCK REPAIR TABLE、CACHE/UNCACHE/REFRESH TABLE、LOAD DATA INTO TABLE、
//   EXPLAIN、MERGE INTO ... USING ...、ALTER TABLE ... RENAME TO ...

/** 其后紧跟的标识符是「表/视图/函数等对象名」的关键字。 */
var SQL_TABLE_REF_KEYWORDS = {
    from: 1, join: 1, into: 1, update: 1, table: 1, truncate: 1,
    describe: 1, view: 1, function: 1, tblproperties: 1, partitions: 1
};

/** 结束表引用列表（FROM 子句的其余部分）的关键字。 */
var SQL_TABLE_REF_END_KEYWORDS = {
    where: 1, group: 1, having: 1, order: 1, limit: 1, union: 1, intersect: 1,
    except: 1, qualify: 1, window: 1, on: 1, using: 1, set: 1, values: 1
};

/** 表名前后可能出现但从不是表名的关键字（`CREATE TABLE IF NOT EXISTS db.t` / `INSERT INTO TABLE db.t`）。 */
var SQL_TABLE_REF_SKIP_KEYWORDS = { if: 1, not: 1, exists: 1, only: 1, table: 1 };

/** `DESC|DESCRIBE` 与对象名之间的修饰词。 */
var SQL_DESCRIBE_MODIFIERS = { formatted: 1, extended: 1, pretty: 1 };

/**
 * 把编辑器 SQL 里的两段式表引用补全成三段式。
 *
 * @param {string} sql      用户书写的 SQL（可能按分号分成多条）
 * @param {string} catalog  当前选中的 catalog
 * @param {Array<string>} schemas 该 catalog 下的 schema 列表
 * @return {string} 补全后的 SQL；catalog / schema 信息缺失时原样返回
 */
function completeCatalogQualifiersFor(sql, catalog, schemas) {
    var text = String(sql || '');
    var catalogName = String(catalog || '').trim();
    if (!catalogName || !schemas || !schemas.length) return text;

    var schemaSet = {};
    for (var si = 0; si < schemas.length; si++) {
        schemaSet[String(schemas[si]).toLowerCase()] = 1;
    }
    var catalogLower = catalogName.toLowerCase();

    var tokens = tokenizeSqlText(text);
    var inFrom = false;          // 是否处在 FROM 的表引用列表里（逗号后是下一张表）
    var expectTable = false;     // 下一个标识符是否就是对象名
    var describePending = false; // `DESC|DESCRIBE` 之后、对象名之前（含 FORMATTED 等修饰词）
    var sawSelect = false;       // 当前括号层是否见过 SELECT：只有语句级 FROM 才是表引用
    var lastIdent = '';          // 上一个标识符（用于 DELETE FROM / SHOW COLUMNS FROM / RENAME TO）
    var stmtFirst = '';          // 当前语句的第一个关键字（MERGE / INSERT 等需要区分 USING / OVERWRITE）
    var atStmtStart = true;      // 当前 token 是否是语句的第一个 token（DESC 只有这里才是语句）
    var stack = [];              // 括号栈：进子查询 / 函数参数时保存外层状态
    var inserts = [];            // 待插入 `catalog.` 的位置（两段名第一段的起始 offset）

    function resetStatement() {
        inFrom = false;
        expectTable = false;
        describePending = false;
        sawSelect = false;
        lastIdent = '';
        stmtFirst = '';
    }

    for (var i = 0; i < tokens.length; i++) {
        var t = tokens[i];

        if (t.type === 'punct') {
            if (t.text === '(') {
                stack.push({
                    inFrom: inFrom, expectTable: expectTable, sawSelect: sawSelect,
                    describePending: describePending, stmtFirst: stmtFirst
                });
                inFrom = false;
                expectTable = false;
                describePending = false;
                sawSelect = false;
            } else if (t.text === ')') {
                var outer = stack.pop();
                inFrom = outer ? outer.inFrom : false;
                sawSelect = outer ? outer.sawSelect : false;
                describePending = outer ? outer.describePending : false;
                stmtFirst = outer ? outer.stmtFirst : '';
                expectTable = false;     // ')' 后面跟的是派生表别名，不是对象名
            } else if (t.text === ',') {
                if (inFrom) expectTable = true;
            } else if (t.text === ';') {
                resetStatement();
                atStmtStart = true;
                continue;
            }
            atStmtStart = false;
            continue;
        }

        if (t.type !== 'ident') {
            // 字符串 / 引号标识符：不能当对象名参与补全
            if (expectTable) expectTable = false;
            atStmtStart = false;
            continue;
        }

        var low = t.text.toLowerCase();
        var firstOfStatement = atStmtStart;
        if (atStmtStart && !stmtFirst) stmtFirst = low;
        atStmtStart = false;

        // 语句开头的 DESC 才是「查看表结构」；ORDER BY x DESC 里的 DESC 不受影响。
        if (firstOfStatement && low === 'desc') {
            expectTable = true;
            describePending = true;
            lastIdent = low;
            continue;
        }

        if (expectTable) {
            if (describePending) {
                if (SQL_DESCRIBE_MODIFIERS[low]) continue;      // 仍是修饰词，继续等对象名
                if (low === 'table') {                          // DESC TABLE ...
                    describePending = false;
                    lastIdent = low;
                    continue;                                   // expectTable 保持
                }
                if (low === 'view' || low === 'function') {     // DESC VIEW / FUNCTION ...
                    describePending = false;
                    expectTable = true;
                    lastIdent = low;
                    continue;
                }
                describePending = false;
            }
            if (SQL_TABLE_REF_SKIP_KEYWORDS[low]) continue;     // IF NOT EXISTS / TABLE 等前缀

            // 收集对象名的各段：a[.b[.c…]]
            var j = i + 1;
            var parts = 1;
            while (j + 1 < tokens.length && tokens[j].type === 'punct' && tokens[j].text === '.'
                    && tokens[j + 1].type === 'ident') {
                parts++;
                j += 2;
            }
            expectTable = false;
            describePending = false;
            if (parts === 2) {
                var first = t.text.toLowerCase();
                if (first !== catalogLower && schemaSet[first]) inserts.push(t.start);
            }
            i = j - 1;   // parts 段已消费（含点号）
            continue;
        }

        if (low === 'select') sawSelect = true;

        // INSERT OVERWRITE db.t（Hive 允许省略 TABLE）—— DIRECTORY 分支不会误补：
        // `OVERWRITE DIRECTORY 'x'` 里 directory 会被当作一个「一段名」消费掉，不会触发补全。
        if (low === 'overwrite' && stmtFirst === 'insert') {
            expectTable = true;
            lastIdent = low;
            continue;
        }
        // MERGE INTO t USING db.s：USING 后面是源表（JOIN ... USING (col) 由 stmtFirst 排除）。
        if (low === 'using' && stmtFirst === 'merge') {
            expectTable = true;
            lastIdent = low;
            continue;
        }
        // ALTER TABLE t RENAME TO db.s
        if (low === 'to' && lastIdent === 'rename') {
            expectTable = true;
            lastIdent = low;
            continue;
        }
        // SHOW COLUMNS IN db.t（FROM 由下面的 isTableFrom 处理）
        if (low === 'in' && (lastIdent === 'columns' || lastIdent === 'fields')) {
            expectTable = true;
            lastIdent = low;
            continue;
        }

        if (SQL_TABLE_REF_KEYWORDS[low]) {
            // ★ FROM 有两种：语句级 `SELECT … FROM t` / `DELETE FROM t` / `SHOW COLUMNS FROM t`
            //   才是表引用；函数内部的 `TRIM(x FROM col)` / `EXTRACT(year FROM col)` 不是。
            var isTableFrom = low !== 'from'
                    || sawSelect
                    || lastIdent === 'delete'
                    || lastIdent === 'columns'
                    || lastIdent === 'fields';
            if (isTableFrom) {
                if (low === 'from' || low === 'join') inFrom = true;
                expectTable = true;
                describePending = low === 'describe';
            }
            lastIdent = low;
            continue;
        }
        if (SQL_TABLE_REF_END_KEYWORDS[low]) {
            inFrom = false;
            expectTable = false;
            describePending = false;
        }
        lastIdent = low;
    }

    if (!inserts.length) return text;
    inserts.sort(function (a, b) { return b - a; });
    var out = text;
    for (var k = 0; k < inserts.length; k++) {
        out = out.slice(0, inserts[k]) + catalogName + '.' + out.slice(inserts[k]);
    }
    return out;
}

/**
 * 轻量 SQL 词法切分：只区分「标识符 / 标点 / 其它（字符串、引号标识符）」，
 * 字符串与 `--`、`/* *\/` 注释整段吞掉 —— 补全绝不能改到它们的内容。
 *
 * @return {Array<{type:string, text:string, start:number, end:number}>}
 */
function tokenizeSqlText(text) {
    var out = [];
    var i = 0;
    var n = text.length;
    function isIdentStart(ch) { return /[A-Za-z_]/.test(ch); }
    function isIdentPart(ch) { return /[A-Za-z0-9_$]/.test(ch); }

    while (i < n) {
        var ch = text.charAt(i);
        if (/\s/.test(ch)) { i++; continue; }
        if (ch === '-' && text.charAt(i + 1) === '-') {
            i += 2;
            while (i < n && text.charAt(i) !== '\n') i++;
            continue;
        }
        if (ch === '/' && text.charAt(i + 1) === '*') {
            i += 2;
            while (i < n && !(text.charAt(i) === '*' && text.charAt(i + 1) === '/')) i++;
            i = Math.min(n, i + 2);
            continue;
        }
        if (ch === "'" || ch === '"' || ch === '`' || ch === '[') {
            var close = ch === '[' ? ']' : ch;
            var qs = i++;
            while (i < n) {
                if (text.charAt(i) === close) {
                    // `''` / `""` / `` `` `` 为转义，继续吞
                    if (close !== ']' && text.charAt(i + 1) === close) { i += 2; continue; }
                    i++;
                    break;
                }
                i++;
            }
            out.push({ type: 'other', text: text.slice(qs, i), start: qs, end: i });
            continue;
        }
        if (isIdentStart(ch)) {
            var s = i++;
            while (i < n && isIdentPart(text.charAt(i))) i++;
            out.push({ type: 'ident', text: text.slice(s, i), start: s, end: i });
            continue;
        }
        out.push({ type: 'punct', text: ch, start: i, end: i + 1 });
        i++;
    }
    return out;
}
