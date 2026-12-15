// ==================== SQL 编辑器自动补全（DataGrip / DBeaver 式） ====================
//
// 目标：在裸 <textarea> 编辑器上给出主流 client 的基本补全 —— 边打字边弹、Ctrl/⌘+Space 强制、
// ↑/↓ 选、Tab/Enter 接受、Esc 收；候选覆盖 **SQL 关键字 + 函数（内置 + 自定义）+ 表名
// （catalog.schema.table）+ 字段名（带类型）**，输入 `别名.` / `schema.` 时自动切到列名 / 下一级。
//
// 两个关键取舍：
//   1. **光标定位用「镜像 div」**（textarea-caret-position 同款）。项目在 catalog.js 里刻意避开了
//      `caretRangeFromPoint` / 隐藏量尺 —— 那是给「失焦后找 drop 落点」用的；补全时 textarea 有焦点、
//      `selectionStart` 可用，镜像 div 是最可靠的做法，且不动现有高亮垫层（垫层负责显色，镜像只负责测量）。
//   2. **元数据首次触发时整树预取 + 内存缓存**。目录 API 是逐级懒加载的，补全要在本地过滤，所以
//      第一次唤起时并发拉齐 catalogs→schemas→tables→columns，**外加函数目录 `/api/functions`**
//      （内置 + 自定义统一由后端给出，前端不再维护静态函数表），之后纯本地匹配。失败逐级降级、不阻断。
//
// 依赖：utils.js 的 httpGet；sql-highlight.js 的 SQL_KEYWORDS（脚本顺序见 index.html）。

/** 输入防抖（ms）：太久不弹显得迟钝，太短则每键一次重算。 */
var AC_DEBOUNCE_MS = 200;

/** 元数据索引里的路径分隔符（避免与标识符里可能出现的 `.` 混淆）。 */
var AC_SEP = '\u0001';

/** 候选上限：弹窗再长也没人翻，够用即可。 */
var AC_MAX_ITEMS = 60;

/** 常用多词片段（单字关键字由 SQL_KEYWORDS 覆盖，这里只补「连写更有用」的组合）。 */
var AC_EXTRA_KEYWORDS = [
    'GROUP BY', 'ORDER BY', 'LEFT JOIN', 'RIGHT JOIN', 'INNER JOIN', 'FULL OUTER JOIN',
    'INSERT INTO', 'CREATE TABLE', 'CREATE CATALOG', 'SHOW CATALOGS', 'SHOW SCHEMAS', 'SHOW TABLES'
];

// ---------------- 模块状态 ----------------

var acMenuEl = null;          // 弹窗单例 DOM
var acMenuBound = false;      // 全局收起监听是否已绑
var acRows = [];              // 行 DOM（供高亮切换）
var acItems = [];             // 当前候选
var acActive = 0;             // 高亮下标
var acCtx = null;             // 当前补全上下文（含替换范围）
var acTimer = null;           // 防抖定时器
var acSkipNextInput = false;  // 接受补全后合成 input 事件，避免又立刻弹一次
var acPending = false;        // 元数据未就绪时曾请求过弹窗 → 就绪后补弹

var acMirrorEl = null;        // 测量光标像素用的隐藏镜像
var acMirrorKey = '';         // 镜像已拷贝的排版度量指纹

var acMeta = null;            // { catalogs, schemas{cat:[s]}, tables{cat|s:[t]}, columns{cat|s|t:[col]}, functions:[{name,source,kind,backend,detail}] }
/** 元数据里的表扁平索引（加载一次算好，补全时不再每次 split/join 几千个 key）。 */
var acTableIndex = null;
/** 小写全名（catalog.schema.table）→ 列索引键：acFindColumnsKey 的 O(1) 快速路径。 */
var acColumnsLowerIndex = null;
var acMetaLoading = false;
var acMetaFailed = false;
/** 引用表字段的按需补拉：targetKey → 最近一次发起/失败时间；targetKey → 在途标记。 */
var acColFetchTried = {};
var acColFetchInflight = {};
/** 当前这次补全是否在等引用表字段补拉回来（回来后自动重弹）。 */
var acRefWaiting = false;
/** 整树预取中的共享 Promise（补全与 catalog 搜索同时触发时只拉一次）。 */
var acMetaPromise = null;

// ---------------- 初始化 ----------------

/** 绑定编辑器补全（首页初始化时调一次）。 */
function bindSqlAutocomplete() {
    var input = document.getElementById('query-input');
    if (!input) return;
    acEnsureMenu();
    input.addEventListener('input', function () { acOnInput(input); });
    input.addEventListener('keydown', function (e) { acOnKeydown(e, input); });
    // 失焦 / 编辑器自身滚动 → 收起（位置会失效）
    input.addEventListener('blur', function () { acRefWaiting = false; acHide(); });
    input.addEventListener('scroll', function () { acRefWaiting = false; acHide(); });
}

function acOnInput(input) {
    if (acSkipNextInput) { acSkipNextInput = false; return; }   // 这是 acAccept 合成的，别接着弹
    if (acTimer) { clearTimeout(acTimer); }
    acTimer = setTimeout(function () {
        acTimer = null;
        acMaybeShow(input, false);
    }, AC_DEBOUNCE_MS);
}

function acOnKeydown(e, input) {
    // Ctrl/⌘ + Enter = 运行：让给提交逻辑，顺手把补全收起（否则会盖在结果上）
    if ((e.ctrlKey || e.metaKey) && e.key === 'Enter') { acRefWaiting = false; acHide(); return; }
    // Ctrl/⌘ + Space：强制弹出（含默认被系统输入法占用的情况，先 preventDefault）
    if ((e.ctrlKey || e.metaKey) && !e.altKey && (e.key === ' ' || e.code === 'Space')) {
        e.preventDefault();
        acRefWaiting = false;
        acHide();
        acMaybeShow(input, true);
        return;
    }
    if (!acVisible()) return;
    if (e.key === 'ArrowDown') { e.preventDefault(); acMove(1); }
    else if (e.key === 'ArrowUp') { e.preventDefault(); acMove(-1); }
    else if ((e.key === 'Enter' || e.key === 'Tab') && !e.ctrlKey && !e.metaKey && !e.altKey) {
        // 注意排除 Ctrl/⌘+Enter —— 那是「运行」，不能让补全把它吃掉。
        // 弹窗未打开时上面已 return，Tab 归编辑器缩进（见 dashboard.js bindSqlEditor）。
        e.preventDefault();
        acAccept();
    } else if (e.key === 'Escape') {
        e.preventDefault();
        acRefWaiting = false;
        acHide();
    }
}

// ---------------- 展示判定 ----------------

/**
 * 计算候选并决定是否弹出。
 *
 * @param {HTMLTextAreaElement} input
 * @param {boolean} force true = Ctrl/⌘+Space 强制（空半词也弹）
 */
function acMaybeShow(input, force) {
    if (!input) input = document.getElementById('query-input');
    if (!input) return;
    acRefWaiting = false;   // 本次重算；引用表缺字段时 acEnsureRefColumns 会重新置位
    if (!force && document.activeElement !== input) { acHide(); return; }
    if (input.selectionStart !== input.selectionEnd) { acHide(); return; }   // 有选区不补全

    var ctx = acContext(input);
    // 自动模式：既没在打字（无半词）也没在点路径（无限定符）→ 不打扰
    if (!force && !ctx.word && !ctx.qualifier) { acHide(); return; }

    if (!acMeta && !acMetaFailed) acEnsureMetadata();

    var items = acBuildItems(ctx);
    var loading = !acMeta && acMetaLoading;
    if (!items.length && !loading) { acHide(); return; }

    acCtx = ctx;
    acItems = items;
    acActive = 0;
    acPending = !acMeta && acMetaLoading;
    acRender(input, loading);
}

function acVisible() {
    return !!(acMenuEl && !acMenuEl.classList.contains('hidden'));
}

function acHide() {
    if (acTimer) { clearTimeout(acTimer); acTimer = null; }
    acPending = false;
    acCtx = null;
    acItems = [];
    acRows = [];
    acActive = 0;
    if (acMenuEl) acMenuEl.classList.add('hidden');
}

function acMove(delta) {
    if (!acItems.length) return;
    acActive = (acActive + delta + acItems.length) % acItems.length;
    for (var i = 0; i < acRows.length; i++) {
        if (i === acActive) acRows[i].classList.add('active');
        else acRows[i].classList.remove('active');
    }
    var row = acRows[acActive];
    if (row && row.scrollIntoView) {
        try { row.scrollIntoView({ block: 'nearest' }); } catch (err) { /* 老浏览器忽略 */ }
    }
}

// ---------------- 上下文判定 ----------------

/** 半词字符（限定符路径里只认标识符与点）。 */
function acIsWordChar(c) {
    return !!c && (c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9'
        || c === '_' || c === '$');
}

/**
 * 取光标处半词与左侧限定符。
 *
 * <p>`u.|` → word=''、qualifier='u'；`mysql.dga.|` → qualifier='mysql.dga'；
 * `sel|` → word='sel'、qualifier=null。</p>
 */
function acTokenAt(value, pos) {
    var s = pos;
    while (s > 0 && acIsWordChar(value.charAt(s - 1))) s--;
    var word = value.slice(s, pos);
    var qualifier = null;
    if (s > 0 && value.charAt(s - 1) === '.') {
        var qe = s - 1;
        var qs = qe;
        while (qs > 0 && (acIsWordChar(value.charAt(qs - 1)) || value.charAt(qs - 1) === '.')) qs--;
        qualifier = value.slice(qs, qe);
    }
    return { start: s, end: pos, word: word, qualifier: qualifier };
}

var AC_REF_RE = /\b(?:from|join|into|update)\s+([A-Za-z_][\w$]*(?:\.[A-Za-z_][\w$]*){0,2})(?:\s+(?:as\s+)?([A-Za-z_][\w$]*))?/gi;

/**
 * 扫 query 里出现过的表引用，建立「别名/表名 → 列索引键」映射，并收集去重后的表键。
 * 用于「输入 `u.` 弹出 users 的字段」与默认上下文里只列相关表的字段。
 */
function acTableRefs(value) {
    var refs = { aliasRefs: {}, tableKeys: [], refs: [] };
    if (!acMeta) return refs;
    AC_REF_RE.lastIndex = 0;
    var m;
    while ((m = AC_REF_RE.exec(value)) !== null) {
        var path = m[1];
        var alias = m[2];
        var key = acFindColumnsKey(path);
        var entry = { path: path, key: key };
        refs.refs.push(entry);
        // 正则的别名组会把「from t where」里的 where 也吃进来 —— 关键字不算别名，
        // 此时按「无别名」登记表名本身，免得 `t.` 只能靠后缀匹配撞到别的 schema 里的同名表。
        var aliasIsKeyword = alias && SQL_KEYWORDS.hasOwnProperty(alias.toUpperCase());
        if (alias && !aliasIsKeyword) {
            refs.aliasRefs[alias.toLowerCase()] = entry;
        } else {
            var last = path.split('.').pop();
            if (!SQL_KEYWORDS.hasOwnProperty(last.toUpperCase())) {
                refs.aliasRefs[last.toLowerCase()] = entry;
            }
        }
        if (key && refs.tableKeys.indexOf(key) < 0) refs.tableKeys.push(key);
    }
    return refs;
}

/** 建/重建「小写全名 → 列索引键」快速路径索引。 */
function acBuildColumnsLowerIndex(meta) {
    var idx = {};
    if (!meta || !meta.columns) return idx;
    Object.keys(meta.columns).forEach(function (k) {
        idx[k.split(AC_SEP).join('.').toLowerCase()] = k;
    });
    return idx;
}

/** catalog.schema.table（大小写不敏感）→ 元数据列索引键 "c\u0001s\u0001t"；先精确、后后缀匹配。 */
function acFindColumnsKey(path) {
    if (!acMeta) return null;
    var q = path.toLowerCase();
    if (!acColumnsLowerIndex) acColumnsLowerIndex = acBuildColumnsLowerIndex(acMeta);
    var exact = acColumnsLowerIndex[q];
    if (exact) return exact;
    var keys = Object.keys(acMeta.columns);
    for (var i = 0; i < keys.length; i++) {
        var full = keys[i].split(AC_SEP).join('.').toLowerCase();
        if (full.length > q.length && full.charAt(full.length - q.length - 1) === '.'
                && full.slice(-q.length) === q) return keys[i];
    }
    return null;
}

/** 数组里大小写不敏感地找一个元素（返回原始大小写）。 */
function acFindCI(arr, lower) {
    for (var i = 0; i < arr.length; i++) {
        if (arr[i].toLowerCase() === lower) return arr[i];
    }
    return null;
}

/** 哪个 catalog 下有这个 schema（单段限定符是 schema 名时用）。 */
function acFindCatalogOfSchema(schemaLower) {
    if (!acMeta) return null;
    var cats = Object.keys(acMeta.schemas);
    for (var i = 0; i < cats.length; i++) {
        if (acFindCI(acMeta.schemas[cats[i]] || [], schemaLower)) return cats[i];
    }
    return null;
}

/**
 * 把 SQL 里写的表路径（table / schema.table / catalog.schema.table）解析成可请求列信息的
 * {cat, schema, table}；名字按元数据大小写归一，元数据里没有时保留原样（视图 / 预取遗漏的表）。
 */
function acResolveTableTarget(path) {
    if (!acMeta || !path) return null;
    var parts = path.split('.');
    function pickCI(arr, name) { return acFindCI(arr || [], name.toLowerCase()) || name; }
    if (parts.length >= 3) {
        var cat = pickCI(acMeta.catalogs, parts[0]);
        var sch = pickCI(acMeta.schemas ? acMeta.schemas[cat] : null, parts[1]);
        return { cat: cat, schema: sch, table: parts[2] };
    }
    var keys = Object.keys(acMeta.tables || {});
    var i, kp, list, hit;
    if (parts.length === 2) {
        for (i = 0; i < keys.length; i++) {
            kp = keys[i].split(AC_SEP);
            if (kp.length !== 2 || kp[1].toLowerCase() !== parts[0].toLowerCase()) continue;
            list = acMeta.tables[keys[i]] || [];
            hit = acFindCI(list, parts[1].toLowerCase());
            if (hit) return { cat: kp[0], schema: kp[1], table: hit };
        }
        var catOf = acFindCatalogOfSchema(parts[0].toLowerCase());
        if (!catOf) return null;
        var schName = acFindCI((acMeta.schemas || {})[catOf] || [], parts[0].toLowerCase());
        return schName ? { cat: catOf, schema: schName, table: parts[1] } : null;
    }
    if (parts.length === 1) {
        for (i = 0; i < keys.length; i++) {
            kp = keys[i].split(AC_SEP);
            if (kp.length !== 2) continue;
            list = acMeta.tables[keys[i]] || [];
            hit = acFindCI(list, parts[0].toLowerCase());
            if (hit) return { cat: kp[0], schema: kp[1], table: hit };
        }
    }
    return null;
}

/** 把补拉到的字段写回元数据缓存（字段键 / 表索引 / 快速路径索引同步更新）。 */
function acRegisterTableColumns(cat, schema, table, cols) {
    if (!acMeta) return;
    var key = cat + AC_SEP + schema + AC_SEP + table;
    acMeta.columns[key] = cols;
    if (!acMeta.tables) acMeta.tables = {};
    var tk = cat + AC_SEP + schema;
    if (!acMeta.tables[tk]) acMeta.tables[tk] = [];
    if (acMeta.tables[tk].indexOf(table) < 0) acMeta.tables[tk].push(table);
    if (!acColumnsLowerIndex) acColumnsLowerIndex = acBuildColumnsLowerIndex(acMeta);
    acColumnsLowerIndex[key.split(AC_SEP).join('.').toLowerCase()] = key;
    if (!acTableIndex) acTableIndex = acBuildTableIndex(acMeta);
    var full = cat + '.' + schema + '.' + table;
    for (var i = 0; i < acTableIndex.length; i++) {
        if (acTableIndex[i].full === full) return;
    }
    acTableIndex.push({ cat: cat, schema: schema, name: table, full: full });
}

/**
 * 引用表在元数据里没有字段（视图没被 listTables 列举 / 整树预取个别请求失败 / 新建表）时，
 * 按需直接请求该表的字段接口补回缓存；成功后重算当前补全弹窗。
 */
function acEnsureRefColumns(ref) {
    if (!acMeta || !ref || !ref.path) return;
    var target = acResolveTableTarget(ref.path);
    if (!target) return;
    var key = target.cat + AC_SEP + target.schema + AC_SEP + target.table;
    if (acMeta.columns[key] && acMeta.columns[key].length) return;
    if (acColFetchInflight[key]) { acRefWaiting = true; return; }
    var now = Date.now();
    if (acColFetchTried[key] && now - acColFetchTried[key] < 15000) return;
    acColFetchTried[key] = now;
    acColFetchInflight[key] = true;
    acRefWaiting = true;
    httpGet('/api/metadata/catalogs/' + encodeURIComponent(target.cat)
            + '/schemas/' + encodeURIComponent(target.schema)
            + '/tables/' + encodeURIComponent(target.table) + '/columns')
        .then(function (cd) {
            delete acColFetchInflight[key];
            var cols = (cd && cd.columns) || [];
            if (!cols.length || !acMeta) return;
            acRegisterTableColumns(target.cat, target.schema, target.table, cols);
            var input = document.getElementById('query-input');
            if (acRefWaiting && input && document.activeElement === input) {
                acMaybeShow(input, false);
            }
        })
        .catch(function () { delete acColFetchInflight[key]; });
}

/**
 * 判定当前补全场景。
 *
 * <p>kind ∈ default（关键字+函数+表+相关列）/ table / column / schema / metadata（限定符识别不出）。</p>
 */
function acContext(input) {
    var value = input.value;
    var caret = input.selectionStart;
    var tok = acTokenAt(value, caret);
    var ctx = {
        start: tok.start, end: caret, word: tok.word, qualifier: tok.qualifier,
        kind: 'default', columnsKey: null, qualified: false, pathCat: null, pathSchema: null,
        ref: null, refs: acTableRefs(value)
    };

    if (tok.qualifier) {
        var q = tok.qualifier.toLowerCase();
        // ① 别名 / 表名 → 该表字段（元数据里没字段时由 acBuildItems 按需补拉）
        var aliasRef = ctx.refs.aliasRefs[q];
        if (!aliasRef && acMeta) {
            var key = acFindColumnsKey(tok.qualifier);
            if (key) aliasRef = { path: tok.qualifier, key: key };
        }
        if (aliasRef) {
            ctx.kind = 'column';
            ctx.columnsKey = aliasRef.key;
            ctx.ref = aliasRef;
            return ctx;
        }
        // ② 元数据路径 → 下一级
        if (acMeta) {
            var parts = q.split('.');
            if (parts.length === 1) {
                var cat = acFindCI(acMeta.catalogs, q);
                if (cat) { ctx.kind = 'schema'; ctx.pathCat = cat; return ctx; }
                var catOfSchema = acFindCatalogOfSchema(q);
                if (catOfSchema) {
                    ctx.kind = 'table'; ctx.qualified = true;
                    ctx.pathCat = catOfSchema;
                    ctx.pathSchema = acFindCI(acMeta.schemas[catOfSchema] || [], q);
                    return ctx;
                }
            } else if (parts.length === 2) {
                var cat2 = acFindCI(acMeta.catalogs, parts[0]);
                if (cat2 && acMeta.schemas[cat2]) {
                    var sch2 = acFindCI(acMeta.schemas[cat2], parts[1]);
                    if (sch2) {
                        ctx.kind = 'table'; ctx.qualified = true;
                        ctx.pathCat = cat2; ctx.pathSchema = sch2;
                        return ctx;
                    }
                }
            }
            // ③ 完整的 schema.table / catalog.schema.table（元数据没收录的表，如视图）：按字段场景按需补拉
            if (tok.qualifier.indexOf('.') > 0 && acResolveTableTarget(tok.qualifier)) {
                ctx.kind = 'column';
                ctx.columnsKey = null;
                ctx.ref = { path: tok.qualifier, key: null };
                return ctx;
            }
        }
        ctx.kind = 'metadata';   // 有 `.` 但认不出 → 只给元数据类，不给关键字
        return ctx;
    }

    // 无限定符：看是否紧跟 FROM/JOIN/INTO/UPDATE（表位）
    var before = value.slice(0, tok.start);
    if (/\b(?:from|join|into|update)\s+$/i.test(before)) { ctx.kind = 'table'; return ctx; }
    return ctx;
}

// ---------------- 候选构建 ----------------

function acBuildItems(ctx) {
    var out = [];
    var p = (ctx.word || '').toLowerCase();

    // ★前缀过滤放在 add 之前：目录很大（几千张表 × 几十列）时，先建对象再 filter 等于
    //   每次停顿都白白分配几千个临时对象 —— 长 SQL 下这是补全弹窗的隐性卡顿源。
    function matches(text) {
        if (!p) return true;
        var t = text.toLowerCase();
        if (t.indexOf(p) === 0) return true;
        var last = t.lastIndexOf('.');
        return last >= 0 && t.slice(last + 1).indexOf(p) === 0;
    }
    function add(text, kind, meta, insert, back) {
        if (!matches(text)) return;
        out.push({ text: text, kind: kind, meta: meta || '', insert: insert || text, back: back || 0 });
    }
    // bare=true 时插入/显示裸表名（已带 catalog/schema 前缀的场景），否则插入全限定名
    function addTables(onlyCat, onlySchema, bare) {
        if (!acTableIndex && acMeta) acTableIndex = acBuildTableIndex(acMeta);
        if (!acTableIndex) return;
        for (var i = 0; i < acTableIndex.length; i++) {
            var t = acTableIndex[i];
            if (onlyCat != null && !(t.cat === onlyCat && t.schema === onlySchema)) continue;
            add(bare ? t.name : t.full, 'table', t.cat + '.' + t.schema, bare ? t.name : t.full);
        }
    }

    if (ctx.kind === 'column' && acMeta) {
        var colKey = ctx.columnsKey || (ctx.ref ? ctx.ref.key : null);
        var colList = colKey ? (acMeta.columns[colKey] || []) : [];
        colList.forEach(function (c) {
            add(c.name, 'column', c.dataType || '');
        });
        // 引用的表在元数据里还没字段（视图 / 预取遗漏）→ 按需补拉，回来重弹
        if (!colList.length && ctx.ref) acEnsureRefColumns(ctx.ref);
    } else if (ctx.kind === 'table') {
        addTables(ctx.qualified ? ctx.pathCat : null, ctx.pathSchema, ctx.qualified);
    } else if (ctx.kind === 'schema') {
        ((acMeta && acMeta.schemas[ctx.pathCat]) || []).forEach(function (s) {
            add(s, 'schema', ctx.pathCat);
        });
    } else if (ctx.kind === 'metadata') {
        addTables(null, null, true);
    } else {
        // default：关键字 + 函数 + 表 + 查询里相关表的字段（全部走 add()，按已输入前缀过滤）
        acPushKeywords(add);
        acPushFunctions(add);
        addTables(null, null, false);
        if (acMeta) {
            (ctx.refs.tableKeys || []).forEach(function (k) {
                (acMeta.columns[k] || []).forEach(function (c) {
                    add(c.name, 'column', c.dataType || '');
                });
            });
            // 引用了但元数据里没字段的表（视图没被列举 / 预取失败）：按需补拉，回来重弹
            (ctx.refs.refs || []).forEach(function (r) {
                if (r.key && acMeta.columns[r.key] && acMeta.columns[r.key].length) return;
                acEnsureRefColumns(r);
            });
        }
    }

    // 去重（同名同类只留一个）——前缀过滤已在 add() 内完成
    var seen = {}, uniq = [];
    out.forEach(function (it) {
        var k = it.kind + '\u0000' + it.text.toLowerCase();
        if (seen[k]) return;
        seen[k] = 1;
        uniq.push(it);
    });

    // 排序：字段 / 表 优先，再函数、关键字；同类按字母
    var order = { column: 0, table: 1, schema: 0, function: 2, keyword: 3 };
    uniq.sort(function (a, b) {
        var oa = order[a.kind] == null ? 9 : order[a.kind];
        var ob = order[b.kind] == null ? 9 : order[b.kind];
        if (oa !== ob) return oa - ob;
        var ta = a.text.toLowerCase(), tb = b.text.toLowerCase();
        return ta < tb ? -1 : ta > tb ? 1 : 0;
    });

    return uniq.slice(0, AC_MAX_ITEMS);
}

function acPushKeywords(add) {
    Object.keys(SQL_KEYWORDS).forEach(function (k) {
        add(k, 'keyword', '', k, 0);
    });
    AC_EXTRA_KEYWORDS.forEach(function (k) {
        add(k, 'keyword', '', k, 0);
    });
}

function acPushFunctions(add) {
    if (!acMeta) return;
    (acMeta.functions || []).forEach(function (f) {
        if (!f || !f.name) return;
        var meta = f.source === 'custom'
                ? ('自定义' + (f.backend ? '·' + f.backend : ''))
                : ('内置' + (f.kind === 'aggregate' ? '·聚合' : f.kind === 'window' ? '·窗口' : ''));
        add(f.name, 'function', meta, f.name + '()', 1);
    });
}

// ---------------- 接受补全 ----------------

function acAccept(index) {
    if (!acCtx) return;
    var it = acItems[index == null ? acActive : index];
    if (!it) return;
    var input = document.getElementById('query-input');
    if (!input) return;

    var start = acCtx.start, end = acCtx.end;
    input.setRangeText(it.insert, start, end, 'end');
    var caret = start + it.insert.length - (it.back || 0);
    try { input.setSelectionRange(caret, caret); } catch (e) { /* 忽略 */ }

    acRefWaiting = false;
    acHide();
    acSkipNextInput = true;
    // 合成一条 input 事件：同时驱动高亮垫层重画（sql-highlight.js）与草稿记忆 + 撤销栈（dashboard.js）
    try { input.dispatchEvent(new Event('input', { bubbles: true })); } catch (e) { acSkipNextInput = false; }
    input.focus();
}

// ---------------- 弹窗渲染 ----------------

function acEnsureMenu() {
    if (acMenuEl) return acMenuEl;
    acMenuEl = document.createElement('div');
    acMenuEl.className = 'ac-menu hidden';
    document.body.appendChild(acMenuEl);
    if (!acMenuBound) {
        acMenuBound = true;
        // 捕获阶段点别处 → 收起（点在菜单内则放过）
        document.addEventListener('mousedown', function (e) {
            if (acMenuEl && !acMenuEl.classList.contains('hidden')
                    && !acMenuEl.contains(e.target)) { acRefWaiting = false; acHide(); }
        }, true);
        document.addEventListener('keydown', function (e) {
            if (e.key === 'Escape') { acRefWaiting = false; acHide(); }
        });
        window.addEventListener('resize', function () { acRefWaiting = false; acHide(); });
        // capture=true：编辑器是内层滚动容器，scroll 不冒泡到 window；菜单自身滚动不算
        window.addEventListener('scroll', function (e) {
            if (acMenuEl && e.target && acMenuEl.contains(e.target)) return;
            acRefWaiting = false;
            acHide();
        }, true);
        window.addEventListener('blur', function () { acRefWaiting = false; acHide(); });
    }
    return acMenuEl;
}

function acRender(input, loading) {
    var el = acEnsureMenu();
    el.innerHTML = '';
    acRows = [];

    acItems.forEach(function (it, i) {
        var row = document.createElement('div');
        row.className = 'ac-item' + (i === acActive ? ' active' : '');

        var name = document.createElement('span');
        name.className = 'ac-name';
        name.textContent = it.text;
        row.appendChild(name);

        if (it.meta) {
            var meta = document.createElement('span');
            meta.className = 'ac-meta';
            meta.textContent = it.meta;
            row.appendChild(meta);
        }
        var kind = document.createElement('span');
        kind.className = 'ac-kind';
        kind.textContent = acKindLabel(it.kind);
        row.appendChild(kind);

        // mousedown 而非 click：避免 textarea 先失焦再落点
        row.addEventListener('mousedown', function (e) {
            e.preventDefault();
            acAccept(i);
        });
        el.appendChild(row);
        acRows.push(row);
    });

    if (loading) {
        var tip = document.createElement('div');
        tip.className = 'ac-empty';
        tip.textContent = '正在加载元数据\u2026';
        el.appendChild(tip);
    }

    el.classList.remove('hidden');
    acPlace(input);
}

function acKindLabel(kind) {
    if (kind === 'keyword') return '关键字';
    if (kind === 'function') return '函数';
    if (kind === 'table') return '表';
    if (kind === 'column') return '字段';
    if (kind === 'schema') return '模式';
    if (kind === 'catalog') return '目录';
    return kind;
}

/** 把弹窗钉在光标下方；越界则往（上 / 左）收，保证整块在视口内。 */
function acPlace(input) {
    if (!acMenuEl) return;
    var pos = acCaretPixel(input, input.selectionStart);
    var mw = acMenuEl.offsetWidth, mh = acMenuEl.offsetHeight;
    var vw = document.documentElement.clientWidth, vh = document.documentElement.clientHeight;
    var left = pos.left;
    if (left + mw + 8 > vw) left = Math.max(4, vw - mw - 8);
    if (left < 4) left = 4;
    var top = pos.bottom + 2;
    if (top + mh + 8 > vh) top = Math.max(4, pos.top - mh - 2);
    acMenuEl.style.left = left + 'px';
    acMenuEl.style.top = top + 'px';
}

// ---------------- 光标 → 像素（镜像 div） ----------------

/** 取（或重建）排版与 textarea 完全一致的隐藏镜像；度量指纹变了就重建。 */
function acEnsureMirror(input) {
    var style = window.getComputedStyle(input);
    // 滚动条占掉的宽度：textarea 出滚动条后正文窄了一截，镜像必须补上同样的 padding-right，
    // 否则接近折行点的长行两边折在不同位置，算出来的光标 x 就偏了（垫层 syncSqlHighlight 同理）。
    var sbw = Math.max(0, input.offsetWidth - input.clientWidth);
    var key = [style.width, style.height, style.paddingTop, style.paddingRight, style.paddingBottom,
        style.paddingLeft, style.borderTopWidth, style.borderRightWidth, style.borderBottomWidth,
        style.borderLeftWidth, style.fontFamily, style.fontSize, style.fontWeight, style.lineHeight,
        style.letterSpacing, style.wordSpacing, style.boxSizing, sbw].join('|');
    if (acMirrorEl && acMirrorKey === key) return acMirrorEl;
    if (acMirrorEl && acMirrorEl.parentNode) acMirrorEl.parentNode.removeChild(acMirrorEl);

    var d = document.createElement('div');
    ['fontFamily', 'fontSize', 'fontWeight', 'fontStyle', 'letterSpacing', 'wordSpacing', 'lineHeight',
        'textTransform', 'textIndent', 'paddingTop', 'paddingRight', 'paddingBottom', 'paddingLeft',
        'borderTopWidth', 'borderRightWidth', 'borderBottomWidth', 'borderLeftWidth', 'borderStyle',
        'boxSizing', 'width', 'height', 'direction', 'tabSize'].forEach(function (p) {
        try { d.style[p] = style[p]; } catch (e) { /* 个别属性名不支持则跳过 */ }
    });
    var padRight = parseFloat(style.paddingRight) || 0;
    d.style.paddingRight = (padRight + sbw) + 'px';
    d.style.position = 'absolute';
    d.style.top = '0';
    d.style.left = '0';
    d.style.visibility = 'hidden';
    d.style.pointerEvents = 'none';
    d.style.whiteSpace = 'pre-wrap';
    d.style.wordWrap = 'break-word';
    d.style.overflowWrap = 'break-word';
    d.style.overflow = 'hidden';
    d.style.zIndex = '-1';
    document.body.appendChild(d);
    acMirrorEl = d;
    acMirrorKey = key;
    return d;
}

/**
 * 光标像素位置（视口坐标）。
 *
 * <p><b>优先从高亮垫层取</b>：垫层与 textarea 字体/折行完全一致，且已经是一棵现成的 DOM，
 * 用 {@link Range#getBoundingClientRect} 定位光标所在行即可 —— 不再把「光标前的整段 SQL」
 * 拷进镜像 div 再整段排版（几百行时那次 layout 是补全弹窗卡顿的主要来源）。
 * 垫层文本与输入框不一致（刚输入、尚未重画）时才退回镜像 div 兜底。</p>
 *
 * @returns {{left:number, top:number, bottom:number}} bottom 是光标行下沿，用来把弹窗贴在其下方
 */
function acCaretPixel(input, pos) {
    var fast = acCaretPixelFromOverlay(input, pos);
    if (fast) return fast;

    var mirror = acEnsureMirror(input);
    mirror.textContent = input.value.slice(0, pos);
    var marker = document.createElement('span');
    marker.textContent = '\u200b';
    mirror.appendChild(marker);

    var rect = input.getBoundingClientRect();
    var lh = parseFloat(window.getComputedStyle(input).lineHeight);
    if (!isFinite(lh) || lh <= 0) lh = 21;
    var left = rect.left + marker.offsetLeft - input.scrollLeft;
    var top = rect.top + marker.offsetTop - input.scrollTop;
    return { left: left, top: top, bottom: top + lh };
}

/** 用高亮垫层里光标所在位置的 Range 直接取像素；垫层不可用 / 文本不一致时返回 null。 */
function acCaretPixelFromOverlay(input, pos) {
    if (typeof sqlHl === 'undefined' || !sqlHl || sqlHl.text !== input.value) return null;
    var code = document.getElementById('sql-highlight-code');
    var starts = sqlHl.lineStarts;
    if (!code || !starts || !starts.length || pos < 0 || pos > sqlHl.text.length) return null;

    // 二分找光标所在行（行起点数组严格递增）
    var lo = 0, hi = starts.length - 1;
    while (lo < hi) {
        var mid = (lo + hi + 1) >> 1;
        if (starts[mid] <= pos) lo = mid; else hi = mid - 1;
    }
    var lineNode = sqlHl.nodes[lo];
    if (!lineNode || !lineNode.parentNode) return null;
    var remain = pos - starts[lo];
    if (remain < 0) remain = 0;

    var node = null, offset = 0;
    var walker = document.createTreeWalker(lineNode, NodeFilter.SHOW_TEXT, null, false);
    var textNode;
    while ((textNode = walker.nextNode())) {
        var len = textNode.nodeValue.length;
        if (remain <= len) {
            node = textNode;
            offset = remain;
            break;
        }
        remain -= len;
    }
    if (!node) return null;   // 光标落在行尾换行之后：交给镜像兜底

    var range = document.createRange();
    range.setStart(node, offset);
    range.setEnd(node, offset);
    var r = range.getBoundingClientRect();
    // 部分浏览器对折叠 Range 在空行 / 行首返回全 0 矩形 —— 交给镜像兜底
    if (!r || (r.left === 0 && r.top === 0 && r.width === 0 && r.height === 0)) return null;
    var lh = parseFloat(window.getComputedStyle(input).lineHeight);
    if (!isFinite(lh) || lh <= 0) lh = 21;
    return { left: r.left, top: r.top, bottom: r.top + (r.height > 0 ? r.height : lh) };
}

// ---------------- 元数据预取 ----------------

function acEnsureMetadata() {
    // 失败也吞掉（补全等就绪后补弹；失败则本次会话不再尝试，直到 invalidateSqlMetadata）
    sqlMetadataReady().catch(function () { });
}

/**
 * 等整树元数据就绪（首次调用触发预取，之后返回缓存）。
 *
 * <p>补全与 catalog 浏览搜索共用同一份缓存：同时触发时共享同一个预取 Promise，
 * 不会重复拉全量元数据。</p>
 *
 * @return {Promise<Object>} resolve 为 acMeta；加载失败时 reject（缓存失效后重试）
 */
function sqlMetadataReady() {
    if (acMeta) return Promise.resolve(acMeta);
    if (acMetaPromise) return acMetaPromise;
    if (acMetaFailed) return Promise.reject(new Error('元数据加载失败'));
    acMetaLoading = true;
    acMetaPromise = acFetchAll().then(function (meta) {
        acMeta = meta;
        acTableIndex = acBuildTableIndex(meta);
        acColumnsLowerIndex = acBuildColumnsLowerIndex(meta);
        acMetaLoading = false;
        acMetaPromise = null;
        // 弹窗在等元数据 → 就绪后原地补弹一次
        if (acPending) {
            acPending = false;
            acMaybeShow(document.getElementById('query-input'), true);
        }
        return meta;
    }).catch(function (err) {
        acMetaLoading = false;
        acMetaPromise = null;
        acMetaFailed = true;
        throw err;
    });
    return acMetaPromise;
}

/** 元数据 → 扁平表索引：{cat, schema, name, full}。只在加载/失效时算一次。 */
function acBuildTableIndex(meta) {
    var out = [];
    if (!meta || !meta.columns) return out;
    Object.keys(meta.columns).forEach(function (k) {
        var parts = k.split(AC_SEP);
        if (parts.length < 3) return;
        out.push({
            cat: parts[0], schema: parts[1], name: parts[2],
            full: parts[0] + '.' + parts[1] + '.' + parts[2]
        });
    });
    return out;
}

/**
 * 整树预取：catalogs → schemas → tables → columns，**并与函数目录 `/api/functions` 并行**。
 * 逐级 catch，单点失败不影响其余（函数接口失败 → 空数组，仅少一类候选）。
 */
function acFetchAll() {
    var meta = { catalogs: [], schemas: {}, tables: {}, columns: {}, functions: [] };
    function get(url) {
        return httpGet(url).catch(function () { return null; });
    }

    var tree = get('/api/metadata/catalogs').then(function (d) {
        var cats = (d && d.catalogs) || [];
        meta.catalogs = cats;
        return Promise.all(cats.map(function (c) {
            return get('/api/metadata/catalogs/' + encodeURIComponent(c) + '/schemas').then(function (sd) {
                var schemas = (sd && sd.schemas) || [];
                meta.schemas[c] = schemas;
                return Promise.all(schemas.map(function (s) {
                    return get('/api/metadata/catalogs/' + encodeURIComponent(c)
                            + '/schemas/' + encodeURIComponent(s) + '/tables').then(function (td) {
                        var tables = (td && td.tables) || [];
                        meta.tables[c + AC_SEP + s] = tables;
                        return Promise.all(tables.map(function (t) {
                            return get('/api/metadata/catalogs/' + encodeURIComponent(c)
                                    + '/schemas/' + encodeURIComponent(s)
                                    + '/tables/' + encodeURIComponent(t) + '/columns').then(function (cd) {
                                meta.columns[c + AC_SEP + s + AC_SEP + t] = (cd && cd.columns) || [];
                            });
                        }));
                    });
                }));
            });
        }));
    });

    var fns = get('/api/functions').then(function (d) {
        return (d && d.functions) || [];
    });

    return Promise.all([tree, fns]).then(function (r) {
        meta.functions = r[1] || [];
        return meta;
    });
}

/** 目录树刷新后清空缓存，下次触发重新预取（catalog.js 的刷新按钮调用）。 */
function invalidateSqlMetadata() {
    acMeta = null;
    acTableIndex = null;
    acColumnsLowerIndex = null;
    acColFetchTried = {};
    acColFetchInflight = {};
    acRefWaiting = false;
    acMetaFailed = false;
    acMetaLoading = false;
    acMetaPromise = null;
}
