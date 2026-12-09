// ==================== 首页：catalog → schema → table → column 目录树 ====================
// 数据源：GET /api/metadata/catalogs
//         GET /api/metadata/catalogs/{c}/schemas
//         GET /api/metadata/catalogs/{c}/schemas/{s}/tables
//         GET /api/metadata/catalogs/{c}/schemas/{s}/tables/{t}/columns
// 懒加载：点开才拉下一级。展开到表级别后，点表把「列信息」逐行铺在表下面。
// 表引用（catalog.schema.table）只通过**拖拽**落到 SQL 编辑器（点表不再回填）。
// 右键节点 → 「刷新」：重拉该节点的下一级（服务端不推送元数据变更，新建的表靠这个刷出来）。
// catalog 节点额外有「编辑 Catalog」（预填当前配置，更新连接属性）与「删除 Catalog」
// （二次确认后执行 DROP CATALOG，只注销元数据，不动数据源数据）。
// 标题栏放大镜 → 搜索条：跨 catalog / schema / 表 / 字段实时过滤（见下文「Catalog 浏览搜索」）。

var CATALOG_ARROW_OPEN = '\u2212';    // −（已展开）
var CATALOG_ARROW_CLOSED = '+';       // +（可展开）

/**
 * 加载顶层 catalog 列表并渲染整棵树。
 *
 * @return {Promise} 加载完成（含失败）后 resolve —— 供刷新按钮转动图标用
 */
function loadCatalogTree() {
    var box = document.getElementById('catalog-tree');
    if (!box) return Promise.resolve();
    box.innerHTML = '<div class="catalog-loading">加载中\u2026</div>';
    return httpGet('/api/metadata/catalogs')
        .then(function (d) {
            var cats = (d && d.catalogs) || [];
            // 编辑器右侧的「默认 catalog」下拉框与目录树同源，同一份列表一起刷新
            populateSqlCatalogSelect(cats);
            if (!cats.length) {
                box.innerHTML = '<div class="catalog-empty">（无 catalog）</div>';
                return;
            }
            box.innerHTML = '';
            cats.forEach(function (c) {
                box.appendChild(buildTreeNode(c, 'catalog', [c]));
            });
        })
        .catch(function (err) {
            populateSqlCatalogSelect([]);
            box.innerHTML = '<div class="catalog-error">目录加载失败：'
                + esc(oneLine(err && err.message ? err.message : err, 100)) + '</div>';
        });
}

/**
 * 「Catalog 浏览」标题右侧刷新按钮：<b>整棵树重拉</b>。
 *
 * <p>与节点右键的「刷新」分工不同 —— 右键刷新的是该节点的下一级（新表 / 新列），而这里重拉顶层
 * catalog 列表本身：新建 / 删除 catalog 之后，点它就能看到最新的 catalog 状态。
 * 副作用是已展开的层级会被收起（节点全部重建），这正是「重新拉一份最新的」的语义。</p>
 */
function refreshCatalogTree() {
    var btn = document.getElementById('catalog-refresh-btn');
    if (btn) { btn.disabled = true; btn.classList.add('spinning'); }
    // 搜索 / 补全共用一份整树缓存：树重拉后缓存一并失效，下次搜索按新元数据重建索引
    if (typeof invalidateSqlMetadata === 'function') invalidateSqlMetadata();
    loadCatalogTree().then(function () {
        if (btn) { btn.disabled = false; btn.classList.remove('spinning'); }
        // 搜索条开着：按新元数据重跑一遍当前关键字（隐藏目录树原样保留展开状态）
        var row = document.getElementById('catalog-search-row');
        if (row && !row.classList.contains('hidden')) runCatalogSearch();
    });
}

// ==================== Catalog 浏览搜索 ====================
//
// 标题栏放大镜 → 标题下方瞬间展开搜索条，输入关键字实时匹配 catalog / schema / 表 / 字段。
// 数据来源与 SQL 补全同一份整树缓存（sql-autocomplete.js 的 sqlMetadataReady()）：
// 首次搜索才触发预取，之后纯本地过滤，不再发请求。
// 结果行的交互与目录树节点一致：点击 / 拖拽把引用插进 SQL 编辑器
// （目录 = name，schema = c.s，表 = c.s.t，字段 = 列名）。
// 搜索期间结果列表顶替目录树显示；收起搜索后原树（含展开状态）原样回来。

/** 结果条数上限：再多也没人翻，超过时给出「请缩小关键字」提示。 */
var CATALOG_SEARCH_MAX = 120;

/** 搜索结果排序用的级别次序：目录 → 模式 → 表 → 字段。 */
var CATALOG_SEARCH_KIND_ORDER = { catalog: 0, schema: 1, table: 2, column: 3 };

var catSearchBound = false;      // 输入 / 清除按钮是否已绑
var catSearchIndex = null;       // 扁平检索索引（按需构建，元数据换了重建）
var catSearchIndexMeta = null;   // 索引对应的元数据对象（身份比较）
var catSearchTimer = null;       // 输入防抖定时器
var catSearchItems = [];         // 当前渲染出的结果条目（与 DOM 行一一对应）
var catSearchActive = -1;        // 键盘高亮行下标（-1 = 无）

/** 绑定搜索条的输入事件（首页初始化调一次）。 */
function bindCatalogSearch() {
    var input = document.getElementById('catalog-search-input');
    var clear = document.getElementById('catalog-search-clear');
    if (!input || catSearchBound) return;
    catSearchBound = true;
    input.addEventListener('input', function () {
        if (catSearchTimer) clearTimeout(catSearchTimer);
        catSearchTimer = setTimeout(function () {
            catSearchTimer = null;
            runCatalogSearch();
        }, 120);
    });
    input.addEventListener('keydown', onCatalogSearchKeydown);
    if (clear) {
        clear.onclick = function () {
            input.value = '';
            runCatalogSearch();
            input.focus();
        };
    }
}

/**
 * 展开 / 收起搜索条（放大镜按钮的切换行为）。
 *
 * @param {boolean=} force true = 展开，false = 收起；缺省切换
 */
function toggleCatalogSearch(force) {
    var row = document.getElementById('catalog-search-row');
    var btn = document.getElementById('catalog-search-btn');
    var input = document.getElementById('catalog-search-input');
    if (!row || !btn || !input) return;
    var open = (typeof force === 'boolean') ? force : row.classList.contains('hidden');
    if (!open) { closeCatalogSearch(); return; }
    row.classList.remove('hidden');
    btn.setAttribute('aria-expanded', 'true');
    // 上次的关键字还在就选中它，直接输入即替换；没有就等用户敲
    input.focus();
    if (input.value) input.select();
    runCatalogSearch();
}

/** 收起搜索条：隐藏结果、恢复目录树（树 DOM 未动过，展开状态原样）。 */
function closeCatalogSearch() {
    var row = document.getElementById('catalog-search-row');
    var btn = document.getElementById('catalog-search-btn');
    if (catSearchTimer) { clearTimeout(catSearchTimer); catSearchTimer = null; }
    if (row) row.classList.add('hidden');
    if (btn) btn.setAttribute('aria-expanded', 'false');
    syncCatalogSearchPanels(false);
}

/** 结果区与目录树二选一：showResults=true 时结果顶替树。 */
function syncCatalogSearchPanels(showResults) {
    var tree = document.getElementById('catalog-tree');
    var results = document.getElementById('catalog-search-results');
    if (tree) tree.classList.toggle('hidden', !!showResults);
    if (results) results.classList.toggle('hidden', !showResults);
}

/** 搜索条是否开着且关键字仍是最新的那个（异步返回时丢弃过期结果）。 */
function catalogSearchStillCurrent(q) {
    var row = document.getElementById('catalog-search-row');
    var input = document.getElementById('catalog-search-input');
    return !!row && !row.classList.contains('hidden') && !!input
        && (input.value || '').trim() === q;
}

/** 按当前输入跑一次搜索：空关键字 = 回到目录树；否则等元数据就绪后本地过滤渲染。 */
function runCatalogSearch() {
    var input = document.getElementById('catalog-search-input');
    var results = document.getElementById('catalog-search-results');
    var row = document.getElementById('catalog-search-row');
    if (!input || !results) return;
    // 搜索条已收起（防抖计时器在关闭后才烧完的情形）：结果区不得顶掉目录树
    if (!row || row.classList.contains('hidden')) { syncCatalogSearchPanels(false); return; }
    var q = (input.value || '').trim();
    catSearchItems = [];
    catSearchActive = -1;
    if (!q) {
        syncCatalogSearchPanels(false);
        return;
    }
    syncCatalogSearchPanels(true);
    results.innerHTML = '<div class="catalog-search-hint">正在加载元数据…</div>';
    sqlMetadataReady().then(function (meta) {
        if (!catalogSearchStillCurrent(q)) return;
        renderCatalogSearchResults(meta, q);
    }).catch(function (err) {
        if (!catalogSearchStillCurrent(q)) return;
        results.innerHTML = '<div class="catalog-search-hint error">元数据加载失败：'
            + esc(oneLine(err && err.message ? err.message : err, 100))
            + '（点标题栏的刷新按钮重试）</div>';
    });
}

/**
 * 元数据 → 扁平检索索引（同一次元数据只建一次）。
 * 每条: {kind, label, full, ref, parent, type, ll, lf}（ll / lf 为预转小写的匹配字段）。
 */
function buildCatalogSearchIndex(meta) {
    if (catSearchIndex && catSearchIndexMeta === meta) return catSearchIndex;
    var out = [];
    function add(kind, label, full, ref, parent, type) {
        out.push({
            kind: kind, label: label, full: full, ref: ref,
            parent: parent || '', type: type || '',
            ll: String(label).toLowerCase(), lf: String(full).toLowerCase()
        });
    }
    (meta.catalogs || []).forEach(function (c) {
        add('catalog', c, c, c, '', '');
    });
    Object.keys(meta.schemas || {}).forEach(function (c) {
        (meta.schemas[c] || []).forEach(function (s) {
            add('schema', s, c + '.' + s, c + '.' + s, c, '');
        });
    });
    Object.keys(meta.tables || {}).forEach(function (key) {
        var parts = key.split(AC_SEP);
        if (parts.length < 2) return;
        (meta.tables[key] || []).forEach(function (t) {
            var full = parts[0] + '.' + parts[1] + '.' + t;
            add('table', t, full, full, parts[0] + '.' + parts[1], '');
        });
    });
    Object.keys(meta.columns || {}).forEach(function (key) {
        var parts = key.split(AC_SEP);
        if (parts.length < 3) return;
        var tableFull = parts[0] + '.' + parts[1] + '.' + parts[2];
        (meta.columns[key] || []).forEach(function (col) {
            if (!col || !col.name) return;
            add('column', col.name, tableFull + '.' + col.name, col.name,
                tableFull, col.dataType || '');
        });
    });
    catSearchIndex = out;
    catSearchIndexMeta = meta;
    return out;
}

/**
 * 过滤 + 排序：名称精确 > 名称前缀 > 名称包含 > 全路径包含；
 * 同级按「目录 → 模式 → 表 → 字段」再按路径字母序。
 *
 * @return {Array<{e:Object, rank:number}>} 未截断的全部命中
 */
function catalogSearchMatches(index, q) {
    var ql = q.toLowerCase();
    var hits = [];
    for (var i = 0; i < index.length; i++) {
        var e = index[i];
        var rank;
        if (e.ll === ql) rank = 0;
        else if (e.ll.indexOf(ql) === 0) rank = 1;
        else if (e.ll.indexOf(ql) >= 0) rank = 2;
        else if (e.lf.indexOf(ql) >= 0) rank = 3;
        else continue;
        hits.push({ e: e, rank: rank });
    }
    hits.sort(function (a, b) {
        if (a.rank !== b.rank) return a.rank - b.rank;
        var ka = CATALOG_SEARCH_KIND_ORDER[a.e.kind] == null ? 9 : CATALOG_SEARCH_KIND_ORDER[a.e.kind];
        var kb = CATALOG_SEARCH_KIND_ORDER[b.e.kind] == null ? 9 : CATALOG_SEARCH_KIND_ORDER[b.e.kind];
        if (ka !== kb) return ka - kb;
        return a.e.lf < b.e.lf ? -1 : a.e.lf > b.e.lf ? 1 : 0;
    });
    return hits;
}

/** 渲染命中列表（最多 CATALOG_SEARCH_MAX 条 + 截断提示）。 */
function renderCatalogSearchResults(meta, q) {
    var results = document.getElementById('catalog-search-results');
    if (!results) return;
    var hits = catalogSearchMatches(buildCatalogSearchIndex(meta), q);
    catSearchItems = [];
    catSearchActive = -1;
    results.innerHTML = '';
    if (!hits.length) {
        results.innerHTML = '<div class="catalog-search-hint">没有匹配项</div>';
        return;
    }
    hits.slice(0, CATALOG_SEARCH_MAX).forEach(function (h) {
        results.appendChild(buildCatalogSearchRow(h.e));
    });
    if (hits.length > CATALOG_SEARCH_MAX) {
        var more = document.createElement('div');
        more.className = 'catalog-search-hint';
        more.textContent = '仅显示前 ' + CATALOG_SEARCH_MAX
            + ' 条（共 ' + hits.length + ' 条），请小范围关键字';
        results.appendChild(more);
    }
}

/** 结果行：级别徽标 + 名称 +（字段类型），下方一行父路径。点击 / 拖拽 = 插入编辑器。 */
function buildCatalogSearchRow(e) {
    var row = document.createElement('div');
    row.className = 'catalog-search-item';
    row.title = e.full + '（点击插入到编辑器，也可拖拽）';

    var head = document.createElement('div');
    head.className = 'csi-head';
    var kind = document.createElement('span');
    kind.className = 'csi-kind';
    kind.textContent = catalogSearchKindLabel(e.kind);
    head.appendChild(kind);
    var label = document.createElement('span');
    label.className = 'csi-label';
    label.textContent = e.label;
    head.appendChild(label);
    if (e.type) {
        var type = document.createElement('span');
        type.className = 'csi-type';
        type.textContent = e.type;
        head.appendChild(type);
    }
    row.appendChild(head);

    if (e.parent) {
        var path = document.createElement('div');
        path.className = 'csi-path';
        path.textContent = e.parent;
        row.appendChild(path);
    }

    row.onclick = function () {
        var input = document.getElementById('query-input');
        if (input) insertRefAtCaret(input, e.ref);
    };
    bindTreeDrag(row, e.ref, e.ref);

    catSearchItems.push(e);
    return row;
}

function catalogSearchKindLabel(kind) {
    if (kind === 'catalog') return '目录';
    if (kind === 'schema') return '模式';
    if (kind === 'table') return '表';
    if (kind === 'column') return '字段';
    return kind;
}

/** 搜索框键盘操作：↑/↓ 选、Enter 插入高亮项（无高亮则第一条）、Esc 清关键字 / 收起。 */
function onCatalogSearchKeydown(e) {
    var input = e.target;
    if (e.key === 'Escape') {
        e.preventDefault();
        if (input.value) {
            input.value = '';
            runCatalogSearch();
        } else {
            closeCatalogSearch();
        }
        return;
    }
    var rows = document.querySelectorAll('#catalog-search-results .catalog-search-item');
    if (!rows.length) return;
    if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
        e.preventDefault();
        var delta = e.key === 'ArrowDown' ? 1 : -1;
        catSearchActive = catSearchActive < 0
            ? (delta > 0 ? 0 : rows.length - 1)
            : (catSearchActive + delta + rows.length) % rows.length;
        for (var i = 0; i < rows.length; i++) {
            rows[i].classList.toggle('active', i === catSearchActive);
        }
        if (rows[catSearchActive].scrollIntoView) {
            try { rows[catSearchActive].scrollIntoView({ block: 'nearest' }); } catch (err) { /* 老浏览器忽略 */ }
        }
    } else if (e.key === 'Enter') {
        e.preventDefault();
        var it = catSearchItems[catSearchActive >= 0 ? catSearchActive : 0];
        if (!it) return;
        var editor = document.getElementById('query-input');
        if (editor) insertRefAtCaret(editor, it.ref);
    }
}

/**
 * 删除 catalog 的二次确认弹窗（危险操作，绝不点一下就删）。
 *
 * <p>确认后调 {@code DELETE /api/catalog/{name}}（服务端执行 DROP CATALOG）：只注销
 * 元数据注册，数据源里的数据原样保留；删除成功重拉整棵树与默认 catalog 下拉框。</p>
 */
function confirmDeleteCatalog(catalog) {
    var overlay = mgModal('删除 Catalog',
        '<div class="mg-confirm">'
        + '<span class="mg-confirm-ico">'
        + '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.9"'
        + ' stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">'
        + '<path d="M10.3 3.9 1.9 18a2 2 0 0 0 1.7 3h16.8a2 2 0 0 0 1.7-3L13.7 3.9a2 2 0 0 0-3.4 0z"/>'
        + '<path d="M12 9v5"/><path d="M12 17.6h.01"/></svg></span>'
        + '<div class="mg-confirm-main">'
        + '<div class="mg-confirm-title">确定删除 Catalog「<b>' + esc(catalog) + '</b>」？</div>'
        + '<div class="mg-confirm-desc">只会注销元数据注册，<b>不会删除数据源中的任何数据</b>。'
        + '删除后该 Catalog 下的表将无法再通过 Dojao 访问，且此操作不可撤销。</div>'
        + '</div></div>'
        + '<div class="mg-actions">'
        + '<button type="button" class="mg-btn" data-act="cancel">取消</button>'
        + '<button type="button" class="mg-btn danger" data-act="delete">删除 Catalog</button>'
        + '</div>');
    overlay.querySelector('.mg-modal').classList.add('mg-modal-sm');
    overlay.querySelector('[data-act="cancel"]').onclick = mgClose;
    overlay.querySelector('[data-act="delete"]').onclick = function () {
        var btn = overlay.querySelector('[data-act="delete"]');
        var cancel = overlay.querySelector('[data-act="cancel"]');
        btn.disabled = true;
        cancel.disabled = true;
        btn.textContent = '删除中\u2026';
        httpDelete('/api/catalog/' + encodeURIComponent(catalog))
            .then(function (d) {
                mgClose();
                showToast((d && d.message) || ('Catalog ' + catalog + ' 已删除'));
                refreshCatalogTree();
            })
            .catch(function (err) {
                btn.disabled = false;
                cancel.disabled = false;
                btn.textContent = '删除';
                showToast('删除失败：' + (err && err.message ? err.message : err));
            });
    };
}

// ==================== 编辑器默认 catalog：两段式 schema.table 自动补全 ====================
//
// 编辑器工具栏右侧的 catalog 下拉框 = 「当前 catalog」。选中后用户可以直接写两段式
// `schema.table`，提交前补全成引擎要的三段式 `catalog.schema.table`（见
// completeCatalogQualifiers，由 dashboard.js 的 doSubmitQuery 调用）。
//
// ★补全只在「表引用位置」进行（FROM / JOIN / INTO / UPDATE / TABLE 之后，以及 FROM 列表的
//   逗号之后），且两段的第一段必须是该 catalog 下真实的 schema —— 否则 `SELECT u.user_id`
//   这类「别名.列」会被误补成 `catalog.u.user_id`。

var SQL_CATALOG_PREF_KEY = 'dojao.sql.catalog';
/** catalog -> [schema]（选中时预取，供「第一段是不是 schema」判定）。 */
var sqlCatalogSchemas = {};

/** 当前选中的默认 catalog（'' = 未选择 / 未加载）。 */
function sqlCatalogSelection() {
    var sel = document.getElementById('sql-catalog-select');
    return sel ? sel.value : '';
}

/**
 * 用顶层 catalog 列表刷新下拉框（记住上次选择；已不存在的选择退回第一个）。
 * 由 {@link loadCatalogTree} 调用 —— 目录树与下拉框永远来自同一份列表。
 */
function populateSqlCatalogSelect(catalogs) {
    var sel = document.getElementById('sql-catalog-select');
    if (!sel) return;
    var cats = catalogs || [];
    var saved = '';
    try { saved = localStorage.getItem(SQL_CATALOG_PREF_KEY) || ''; } catch (e) { saved = ''; }
    sel.innerHTML = '';
    if (!cats.length) {
        var none = document.createElement('option');
        none.value = '';
        none.textContent = '（无 catalog）';
        sel.appendChild(none);
        sel.disabled = true;
        sel.title = '没有可用的 catalog：需写完整的 catalog.schema.table';
        syncSqlCatalogPick();
        return;
    }
    sel.disabled = false;
    cats.forEach(function (c) {
        var opt = document.createElement('option');
        opt.value = c;
        opt.textContent = c;
        sel.appendChild(opt);
    });
    sel.value = cats.indexOf(saved) >= 0 ? saved : cats[0];
    try { localStorage.setItem(SQL_CATALOG_PREF_KEY, sel.value); } catch (e) { /* 隐私模式忽略 */ }
    syncSqlCatalogPick();
    loadSqlCatalogSchemas(sel.value);
}

/** 下拉框切换：记住选择 + 预取该 catalog 的 schema 列表。 */
function onSqlCatalogChange() {
    var sel = document.getElementById('sql-catalog-select');
    if (!sel) return;
    try { localStorage.setItem(SQL_CATALOG_PREF_KEY, sel.value || ''); } catch (e) { /* 隐私模式忽略 */ }
    syncSqlCatalogPick();
    loadSqlCatalogSchemas(sel.value);
}

// ---------------- 自绘 catalog 下拉（原生 select 只作为数据源）----------------

/** 把隐藏 select 的当前值 / 可用性 / 提示同步到自绘胶囊。 */
function syncSqlCatalogPick() {
    var sel = document.getElementById('sql-catalog-select');
    var pick = document.getElementById('sql-catalog-pick');
    var btn = document.getElementById('sql-catalog-btn');
    var cur = document.getElementById('sql-catalog-current');
    if (!sel || !pick || !btn || !cur) return;
    cur.textContent = sel.value || '（无 catalog）';
    btn.disabled = !!sel.disabled;
    pick.title = sel.title || '当前 catalog';
    pick.classList.toggle('disabled', !!sel.disabled);
    if (sel.disabled) closeSqlCatalogMenu();
}

/** 按 select 的 options 渲染下拉弹层（当前项高亮）。 */
function renderSqlCatalogMenu() {
    var sel = document.getElementById('sql-catalog-select');
    var menu = document.getElementById('sql-catalog-menu');
    if (!sel || !menu) return;
    menu.innerHTML = '';
    if (!sel.options.length) {
        menu.innerHTML = '<div class="sql-catalog-opt-empty">（无 catalog）</div>';
        return;
    }
    Array.prototype.forEach.call(sel.options, function (opt) {
        var row = document.createElement('div');
        var active = (opt.value === sel.value);
        row.className = 'sql-catalog-opt' + (active ? ' active' : '');
        row.setAttribute('role', 'option');
        row.setAttribute('aria-selected', active ? 'true' : 'false');
        row.textContent = opt.textContent;
        row.title = opt.value;
        row.onclick = function () {
            sel.value = opt.value;
            closeSqlCatalogMenu();
            onSqlCatalogChange();   // 记住选择 + 预取 schema + 同步胶囊
        };
        menu.appendChild(row);
    });
}

/** 开 / 关下拉弹层。 */
function toggleSqlCatalogMenu(force) {
    var menu = document.getElementById('sql-catalog-menu');
    var pick = document.getElementById('sql-catalog-pick');
    var btn = document.getElementById('sql-catalog-btn');
    if (!menu || !pick || !btn || btn.disabled) return;
    var open = (typeof force === 'boolean') ? force : menu.classList.contains('hidden');
    if (!open) { closeSqlCatalogMenu(); return; }
    renderSqlCatalogMenu();
    menu.classList.remove('hidden');
    pick.classList.add('open');
    btn.setAttribute('aria-expanded', 'true');
}

/** 收起下拉弹层（幂等）。 */
function closeSqlCatalogMenu() {
    var menu = document.getElementById('sql-catalog-menu');
    var pick = document.getElementById('sql-catalog-pick');
    var btn = document.getElementById('sql-catalog-btn');
    if (menu) menu.classList.add('hidden');
    if (pick) pick.classList.remove('open');
    if (btn) btn.setAttribute('aria-expanded', 'false');
}

/** 绑定自绘下拉（首页初始化调一次）。 */
function bindSqlCatalogPicker() {
    var btn = document.getElementById('sql-catalog-btn');
    if (!btn || btn.dataset.bound) return;
    btn.dataset.bound = '1';
    btn.onclick = function (e) {
        e.stopPropagation();
        toggleSqlCatalogMenu();
    };
    // 点胶囊外面收起（捕获阶段：内部点击先判定 contains，弹层选项不受影响）
    document.addEventListener('mousedown', function (e) {
        var pick = document.getElementById('sql-catalog-pick');
        if (pick && !pick.contains(e.target)) closeSqlCatalogMenu();
    }, true);
    document.addEventListener('keydown', function (e) {
        if (e.key === 'Escape') closeSqlCatalogMenu();
    });
    window.addEventListener('resize', closeSqlCatalogMenu);
    window.addEventListener('scroll', closeSqlCatalogMenu, true);
    syncSqlCatalogPick();
}

/** 拉某 catalog 的 schema 名字（只用于补全判定，不做任何展示）。 */
function loadSqlCatalogSchemas(catalog) {
    var sel = document.getElementById('sql-catalog-select');
    if (!catalog) {
        if (sel) sel.title = '未选择 catalog：需写完整的 catalog.schema.table';
        syncSqlCatalogPick();
        return Promise.resolve();
    }
    return httpGet('/api/metadata/catalogs/' + encodeURIComponent(catalog) + '/schemas')
        .then(function (d) {
            sqlCatalogSchemas[catalog] = ((d && d.schemas) || []).slice();
            if (sel) {
                sel.title = '当前 catalog：' + catalog
                    + '（编辑器可直接写 schema.table，提交时自动补全为 ' + catalog + '.schema.table）';
            }
            syncSqlCatalogPick();
        })
        .catch(function () {
            sqlCatalogSchemas[catalog] = [];
            if (sel) sel.title = '当前 catalog：' + catalog + '（schema 列表加载失败，不会自动补全）';
            syncSqlCatalogPick();
        });
}

/**
 * 把编辑器 SQL 里的两段式表引用补全成三段式（当前 catalog）。
 *
 * <p>词法切分与各语句形态的状态机在 {@code sql-catalog-qualify.js} 的
 * {@code completeCatalogQualifiersFor(sql, catalog, schemas)}；这里只负责取
 * 「当前 catalog + 该 catalog 的 schema 列表」。</p>
 *
 * @param {string} sql 用户书写的 SQL（可能按分号分成多条）
 * @return {string} 补全后的 SQL；未选 catalog / schema 列表不可用时原样返回
 */
function completeCatalogQualifiers(sql) {
    var catalog = sqlCatalogSelection();
    var text = String(sql || '');
    if (!catalog) return text;
    var schemas = sqlCatalogSchemas[catalog];
    if (!schemas || !schemas.length) return text;
    return completeCatalogQualifiersFor(text, catalog, schemas);
}

/**
 * 给一个树行挂上「拖到右侧工作区」的能力。
 *
 * <p>拖拽载荷用 {@code text/plain}（跨组件通用，编辑器侧 {@code bindSqlDropZone} 按它判类型）。
 * 并用一个临时浮层做<b>自定义拖拽影像</b> —— 默认影像是整行截图，左侧栏本来就窄，
 * 拖到半路几乎看不出拖的是哪一项；这里直接把「将要插入的文本」显示出来。</p>
 *
 * @param {HTMLElement} row  树行（catalog / schema / table / column 通用）
 * @param {string} ref       落下时写进编辑器的文本（表引用或列名）
 * @param {string} hint      拖拽影像上显示的文字
 */
function bindTreeDrag(row, ref, hint) {
    row.draggable = true;
    row.ondragstart = function (e) {
        e.dataTransfer.setData('text/plain', ref);
        e.dataTransfer.effectAllowed = 'copy';
        row.classList.add('dragging');

        // 拖拽影像必须此刻在 DOM 里且可见，浏览器截完图立刻就能删（下一拍）。
        var ghost = document.createElement('div');
        ghost.className = 'tree-drag-ghost';
        ghost.textContent = hint;
        document.body.appendChild(ghost);
        if (e.dataTransfer.setDragImage) {
            try { e.dataTransfer.setDragImage(ghost, 8, 10); } catch (err) { /* 忽略：退回默认影像 */ }
        }
        setTimeout(function () {
            if (ghost.parentNode) ghost.parentNode.removeChild(ghost);
        }, 0);
    };
    row.ondragend = function () { row.classList.remove('dragging'); };
}

/**
 * 构造一个树节点（catalog / schema / table / column 四级通用）。
 *
 * @param {string} label 显示名
 * @param {string} level catalog | schema | table | column
 * @param {string[]} path [catalog] / [catalog,schema] / [catalog,schema,table] / 再加列名
 * @param {Object=} meta 列节点附加信息 {dataType, nullable, comment}
 */
function buildTreeNode(label, level, path, meta) {
    meta = meta || null;
    var node = document.createElement('div');
    node.className = 'tree-node tree-' + level;

    var row = document.createElement('div');
    row.className = 'tree-row';

    var arrow = document.createElement('span');
    arrow.className = 'tree-arrow';
    arrow.textContent = (level === 'column') ? '' : CATALOG_ARROW_CLOSED;
    row.appendChild(arrow);

    var name = document.createElement('span');
    name.className = 'tree-label';
    name.textContent = label;
    row.appendChild(name);

    // 列节点：名字后面跟一个类型小标签 + 字段注释，title 里带完整信息
    if (level === 'column') {
        var type = document.createElement('span');
        type.className = 'tree-col-type';
        type.textContent = (meta && meta.dataType) ? meta.dataType : '';
        row.appendChild(type);
        // 字段注释（如 users.name -> 「名字」）：有才展示。左侧看板窄，超长交给 CSS 省略号截断，
        // 完整内容仍在下面的 row.title 里（hover 可见）。
        if (meta && meta.comment) {
            var note = document.createElement('span');
            note.className = 'tree-col-comment';
            note.textContent = meta.comment;
            row.appendChild(note);
        }
        var bits = [path.join('.')];
        if (meta && meta.dataType) bits.push(meta.dataType);
        bits.push((meta && meta.nullable === false) ? 'NOT NULL' : 'NULL');
        if (meta && meta.comment) bits.push(meta.comment);
        bits.push('\uff08\u53ef\u62d6\u5230\u53f3\u4fa7\u7f16\u8f91\u5668\uff09');
        row.title = bits.join('  ');
    } else {
        row.title = path.join('.') + '\uff08\u53ef\u62d6\u5230\u53f3\u4fa7\u7f16\u8f91\u5668\uff09';
    }
    node.appendChild(row);

    // 列是叶子：不展开子节点，但同样可拖 —— 拖进编辑器的是**列名**（裸标识符，
    // 直接落到 SELECT / WHERE 里就能用），不像表节点要带 catalog.schema.table 前缀。
    if (level === 'column') {
        bindTreeDrag(row, label, label + '（列）');
        return node;
    }

    // catalog / schema / table 都可拖到右侧工作区：落下后写入 catalog[.schema[.table]]
    bindTreeDrag(row, path.join('.'), path.join('.'));

    var children = document.createElement('div');
    children.className = 'tree-children hidden';
    node.appendChild(children);

    var expanded = false;
    var loaded = false;

    /** 拉取本节点下一级并铺开（**强制重拉**：不看 loaded，直接丢弃旧子节点重建）。 */
    function loadChildren() {
        loaded = true;
        expanded = true;
        children.classList.remove('hidden');
        arrow.textContent = CATALOG_ARROW_OPEN;
        children.innerHTML = '<div class="catalog-loading">加载中\u2026</div>';
        fetchCatalogChildren(level, path)
            .then(function (items) {
                children.innerHTML = '';
                if (!items.length) {
                    children.innerHTML = '<div class="catalog-empty">（空）</div>';
                    return;
                }
                items.forEach(function (it) {
                    children.appendChild(buildTreeNode(it.label, it.level, it.path, it.meta));
                });
            })
            .catch(function (err) {
                loaded = false;   // 允许重试
                children.innerHTML = '<div class="catalog-error">加载失败：'
                    + esc(oneLine(err && err.message ? err.message : err, 80)) + '</div>';
            });
    }

    row.onclick = function () {
        if (!loaded) {
            loadChildren();
            return;
        }
        expanded = !expanded;
        children.classList.toggle('hidden', !expanded);
        arrow.textContent = expanded ? CATALOG_ARROW_OPEN : CATALOG_ARROW_CLOSED;
    };

    // 右键菜单：刷新本节点的下一级 —— 走的是同一套懒加载，重新拉一次并原地重建，
    // 用于把「刚在别处新建的库 / 表 / 列」刷出来（服务端元数据不推送，只能手动重拉）。
    // 只重拉本节点一层：schema 上的刷新 = 重拉 table 列表（新表即刻出现），
    // 已展开的更深层级会随之重建，需要时再点开即可。
    var menuLabel = level === 'catalog' ? '刷新 Schema 列表'
        : (level === 'schema' ? '刷新 Table 列表' : '刷新 Column 列表');
    row.oncontextmenu = function (e) {
        e.preventDefault();      // 屏蔽浏览器原生菜单
        e.stopPropagation();
        var items = [{ label: menuLabel, onClick: loadChildren }];
        // catalog 节点额外提供编辑 / 删除；schema / table 只刷新
        if (level === 'catalog') {
            items.push({ sep: true });
            items.push({
                label: '编辑 Catalog',
                onClick: function () { openCatalogEditDialog(path[0]); }
            });
            items.push({
                label: '删除 Catalog',
                danger: true,
                onClick: function () { confirmDeleteCatalog(path[0]); }
            });
        }
        showContextMenu(items, e.clientX, e.clientY);
    };

    return node;
}

/**
 * 拉取某节点的下一级。
 *
 * @return {Promise<Array<{label:string, level:string, path:string[], meta:Object}>>}
 */
function fetchCatalogChildren(level, path) {
    var base = '/api/metadata/catalogs/' + encodeURIComponent(path[0]);
    if (level === 'catalog') {
        return httpGet(base + '/schemas').then(function (d) {
            return ((d && d.schemas) || []).map(function (s) {
                return { label: s, level: 'schema', path: path.concat([s]) };
            });
        });
    }
    if (level === 'schema') {
        var url = base + '/schemas/' + encodeURIComponent(path[1]) + '/tables';
        return httpGet(url).then(function (d) {
            return ((d && d.tables) || []).map(function (t) {
                return { label: t, level: 'table', path: path.concat([t]) };
            });
        });
    }
    // table → 列信息
    var curl = base + '/schemas/' + encodeURIComponent(path[1])
        + '/tables/' + encodeURIComponent(path[2]) + '/columns';
    return httpGet(curl).then(function (d) {
        return ((d && d.columns) || []).map(function (c) {
            return {
                label: c.name, level: 'column', path: path.concat([c.name]),
                meta: { dataType: c.dataType, nullable: c.nullable, comment: c.comment }
            };
        });
    });
}

// ==================== SQL 编辑器「光标记忆」 ====================
//
// 从左侧目录树拖表名进来时，浏览器先处理树节点的 mousedown —— 一次按下就让 textarea 失焦
// （树行不可聚焦，焦点直接落到 body）。等 drop 事件到达时 `document.activeElement` 早已不是
// textarea、`selectionStart` 也就无从读起 —— 这正是「拖进来的表名永远贴在末尾」的根因。
//
// 好在**失焦那一刻光标仍在原处**：这里在 blur（外加键入 / 点选 / 选区变化的日常一拍）把
// `{start, end}` 记下来，drop 时按它落点。刻意不做坐标反查
// （`caretRangeFromPoint` / 隐藏量尺）—— 在「透明文字 + 垫层」这套结构里各家实现并不可靠。

/** 编辑器最近一次的光标 / 选区快照；null = 还没编辑过（落点退回末尾）。 */
var sqlCaretMemory = null;

/** 记下编辑器当前光标 / 选区（失焦时就靠这份快照落点）。 */
function rememberSqlCaret(input) {
    if (!input) return;
    var s = input.selectionStart;
    if (s === null || s === undefined || s < 0 || s > input.value.length) return;
    var e = input.selectionEnd;
    if (e === null || e === undefined || e < s || e > input.value.length) e = s;
    sqlCaretMemory = { start: s, end: e };
}

/** 绑定光标记忆（首页初始化时调一次）。 */
function bindSqlCaretMemory() {
    var input = document.getElementById('query-input');
    if (!input) return;
    ['keyup', 'mouseup', 'click', 'select', 'input'].forEach(function (evt) {
        input.addEventListener(evt, function () { rememberSqlCaret(input); });
    });
    // blur 是拖拽场景的关键一拍：mousedown 落左树 → textarea 失焦，此刻光标仍在原处。
    input.addEventListener('blur', function () { rememberSqlCaret(input); });
}

/**
 * 把引用文本写到 SQL 输入框。
 *
 * <p>编辑器仍有焦点时插在光标处；已被拖拽弄失焦时退回<b>光标记忆</b>里那一格，
 * 而不是无脑追加到末尾。若记忆里是一段选区，则整段替换掉（等同「把表名打进选区」）。</p>
 */
function insertRefAtCaret(input, ref) {
    var v = input.value || '';
    var focused = (document.activeElement === input);
    var start = focused ? input.selectionStart
        : (sqlCaretMemory ? sqlCaretMemory.start : v.length);
    var end = focused ? input.selectionEnd
        : (sqlCaretMemory ? sqlCaretMemory.end : start);
    if (start === null || start === undefined || start < 0 || start > v.length) start = v.length;
    if (end === null || end === undefined || end < start || end > v.length) end = start;

    var before = v.slice(0, start);
    var after = v.slice(end);
    var pad = (before && !/\s$/.test(before)) ? ' ' : '';
    var tail = (after && !/^\s/.test(after)) ? ' ' : '';

    input.value = before + pad + ref + tail + after;
    var caret = before.length + pad.length + ref.length;
    input.focus();
    input.setSelectionRange(caret, caret);
    sqlCaretMemory = { start: caret, end: caret };   // 连续拖第二张表 → 接在刚才那张后面
    // 程序化赋值不触发 input 事件：手动补一个，让编辑器的「草稿记忆 / Ctrl+Z 撤销栈」把这次
    // 拖拽也记成一（可撤销的）步 —— 否则拖进来的内容既存不进草稿，也撤不掉。
    input.dispatchEvent(new Event('input', { bubbles: true }));
}

/**
 * 让右侧工作区接受从左侧目录树拖来的引用。
 *
 * <p>落点判定框是整个 {@code .home-main}（编辑器 + 结果区），而不是只圈住编辑器外框 ——
 * 只圈外框时，手抖落到编辑器下面几像素就整段白拖，用户得瞄得很准。高亮仍打在编辑器外框上，
 * 让人一眼看到「会插到哪里」。</p>
 */
function bindSqlDropZone() {
    var zone = document.querySelector('.home-main') || document.querySelector('.sql-editor-wrap');
    var wrap = document.querySelector('.sql-editor-wrap');
    var input = document.getElementById('query-input');
    if (!zone || !input) return;

    function hasText(e) {
        var types = (e.dataTransfer && e.dataTransfer.types) || [];
        return Array.prototype.indexOf.call(types, 'text/plain') >= 0;
    }

    function highlight(on) {
        if (wrap) wrap.classList.toggle('drop-target', !!on);
    }

    zone.addEventListener('dragover', function (e) {
        if (!hasText(e)) return;
        e.preventDefault();                       // 允许落下
        e.dataTransfer.dropEffect = 'copy';
        highlight(true);
    });
    zone.addEventListener('dragleave', function (e) {
        // 在子元素之间移动不算离开
        if (e.relatedTarget && zone.contains(e.relatedTarget)) return;
        highlight(false);
    });
    zone.addEventListener('drop', function (e) {
        if (!hasText(e)) return;
        e.preventDefault();
        highlight(false);
        var ref = e.dataTransfer.getData('text/plain');
        if (ref) insertRefAtCaret(input, ref);
    });
}
