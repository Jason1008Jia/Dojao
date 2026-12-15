// ==================== SQL 编辑器：Alt + 拖拽列选择（Notepad++ 式「拉直线」） ====================
//
// 交互：按住 Alt（macOS 上是 Option，浏览器里同为 altKey）在编辑器里按下左键拖拽，画出竖向
// 「直线」选区；松手后选区保持，可整列复制 / 剪切，或直接输入让文字落到每一行的同一列。
//
// 坐标怎么来：不自己按字宽换算（软折行、tab-size、滚动、HIDPI 都会算偏），而是**借浏览器原生
// 拖选**：Alt+按下不拦截默认行为，浏览器照常把光标落到点上、拖拽中扩展线性选区；这里逐帧读
// selectionStart / selectionEnd，换算成 (行, 列) 的矩形。行号 / 列号因此与原生选区严格一致，
// 拖出编辑框时还白拿原生的自动滚动。视觉上：拖拽期间把原生蓝条用 CSS 藏掉，按矩形重画半透明
// 色块（几何量自高亮垫层的同字体文本节点，折行时用 Range.getClientRects() 拿逐段矩形）。
//
// 选区生效期间（松手后）：
//   · 输入字符 → 每行在列位插入（零宽列选择 = 多行同列插入，SQL 对齐常用）；
//   · 有宽度的列选择 → 每行替换该段；
//   · Backspace / Delete → 逐行删列段（零宽时删列位前 / 后一个字符）；
//   · Ctrl+C / Ctrl+X / 右键「复制」「剪切」→ 只取矩形内的文本；
//   · Esc / 普通点击 / 方向键 / Ctrl+A / 撤销重做 → 清掉列选区，回到原生行为。
// 所有编辑都走「改 value + 派发 input」：撤销栈 / 草稿持久化 / 高亮垫层 / 控制台脏态照常接手。
//
// 注：Linux 部分窗口管理器会把 Alt+拖拽当成「移动窗口」抢走，这是桌面环境的保留手势，页面拦不住。

/** 列选择状态（整页只有一个物理编辑器）。 */
var sqlColSelState = {
    active: false,       // 松手后仍有列选区
    dragging: false,     // 正在拖拽取矩形
    applying: false,     // 本模块程序化改文本中（input 监听据此不误清）
    input: null,
    body: null,
    anchorLine: 0, anchorCol: 0,
    focusLine: 0, focusCol: 0,
    raf: 0,
    lastKey: ''
};

/** 绑定编辑器列选择（首页初始化时调一次；须在高亮垫层初始化之后）。 */
function bindSqlColSelection() {
    var input = document.getElementById('query-input');
    var body = document.querySelector('.sql-editor-body');
    if (!input || !body) return;
    sqlColSelState.input = input;
    sqlColSelState.body = body;

    input.addEventListener('mousedown', sqlColSelOnMouseDown);
    input.addEventListener('beforeinput', sqlColSelOnBeforeInput);
    input.addEventListener('paste', sqlColSelOnPaste);
    input.addEventListener('copy', sqlColSelOnCopy);
    input.addEventListener('cut', sqlColSelOnCut);
    input.addEventListener('keydown', sqlColSelOnKeyDown);
    input.addEventListener('compositionstart', function () { sqlColSelClear(); });

    // 文本被**非本模块**的途径改了（Tab 缩进 / 拖拽插入 / 补全 / 原生编辑…）→ 列选区立即作废，
    // 否则行号列号会指向别的字符
    input.addEventListener('input', function () {
        if (sqlColSelState.active && !sqlColSelState.applying) sqlColSelClear();
    });

    input.addEventListener('scroll', function () {
        if (sqlColSelState.active) sqlColSelPaint();
    });
    window.addEventListener('resize', function () {
        if (sqlColSelState.active) sqlColSelPaint();
    });
    if (window.ResizeObserver) {
        new ResizeObserver(function () {
            if (sqlColSelState.active) sqlColSelPaint();
        }).observe(input);
    }
    // 拖拽中切走窗口（Alt+Tab）可能收不到 mouseup：按当前选区就地收尾
    window.addEventListener('blur', function () {
        if (sqlColSelState.dragging) sqlColSelFinishDrag();
    });
}

// ==================== 拖拽取矩形 ====================

function sqlColSelOnMouseDown(e) {
    if (e.button !== 0) return;
    // Windows 用 Alt；macOS 的 Option 在浏览器里同样报 altKey。
    // 带 Ctrl / Meta 的按下不算列选择（Windows 的 AltGr = Ctrl+Alt，排除掉）。
    var altDrag = e.altKey && !e.ctrlKey && !e.metaKey;
    if (!altDrag) {
        if (sqlColSelState.active) sqlColSelClear();   // 普通左键点击 → 回到原生
        return;
    }
    // 不 preventDefault：让浏览器原生落光标并拖选，我们只借它的选区读数定位（见文件头）
    sqlColSelClear();
    sqlColSelState.dragging = true;
    sqlColSelState.body.classList.add('sql-colsel-dragging');
    document.addEventListener('mouseup', sqlColSelOnMouseUp);
    if (!sqlColSelState.raf) {
        sqlColSelState.raf = window.requestAnimationFrame(sqlColSelFrame);
    }
}

/** 逐帧采样原生选区并重画。拖到编辑框外时原生自动滚动没有 mousemove，逐帧读才不会停。 */
function sqlColSelFrame() {
    sqlColSelState.raf = 0;
    if (!sqlColSelState.dragging) return;
    var input = sqlColSelState.input;
    var text = input.value || '';
    var a = sqlColSelOffsetToLineCol(text, input.selectionStart);
    var b = sqlColSelOffsetToLineCol(text, input.selectionEnd);
    var key = a.line + ',' + a.col + ',' + b.line + ',' + b.col
            + ',' + input.scrollTop + ',' + input.scrollLeft;
    if (key !== sqlColSelState.lastKey) {
        sqlColSelState.lastKey = key;
        sqlColSelState.anchorLine = a.line;
        sqlColSelState.anchorCol = a.col;
        sqlColSelState.focusLine = b.line;
        sqlColSelState.focusCol = b.col;
        sqlColSelState.active = true;
        sqlColSelPaint();
    }
    sqlColSelState.raf = window.requestAnimationFrame(sqlColSelFrame);
}

function sqlColSelOnMouseUp() {
    if (!sqlColSelState.dragging) return;
    sqlColSelFinishDrag();
}

function sqlColSelFinishDrag() {
    document.removeEventListener('mouseup', sqlColSelOnMouseUp);
    if (sqlColSelState.raf) {
        window.cancelAnimationFrame(sqlColSelState.raf);
        sqlColSelState.raf = 0;
    }
    var input = sqlColSelState.input;
    var text = input.value || '';
    var a = sqlColSelOffsetToLineCol(text, input.selectionStart);
    var b = sqlColSelOffsetToLineCol(text, input.selectionEnd);
    sqlColSelState.anchorLine = a.line;
    sqlColSelState.anchorCol = a.col;
    sqlColSelState.focusLine = b.line;
    sqlColSelState.focusCol = b.col;
    sqlColSelState.dragging = false;
    sqlColSelState.active = true;
    sqlColSelState.lastKey = '';
    sqlColSelState.body.classList.remove('sql-colsel-dragging');
    sqlColSelState.body.classList.add('sql-colsel-active');
    // 收掉原生线性选区：只留拖拽焦点处的塌缩光标（不收的话后续输入 / Ctrl+C 会按线性选区来）
    var focusOff = input.selectionDirection === 'backward' ? input.selectionStart : input.selectionEnd;
    try { input.setSelectionRange(focusOff, focusOff); } catch (e) { /* 隐藏控件可能不支持 */ }
    sqlColSelPaint();
}

/** 清掉列选区（只清本模块的视觉与状态，不动编辑器的原生内容 / 选区）。 */
function sqlColSelClear() {
    if (sqlColSelState.raf) {
        window.cancelAnimationFrame(sqlColSelState.raf);
        sqlColSelState.raf = 0;
    }
    document.removeEventListener('mouseup', sqlColSelOnMouseUp);
    sqlColSelState.dragging = false;
    sqlColSelState.active = false;
    sqlColSelState.lastKey = '';
    if (sqlColSelState.body) {
        sqlColSelState.body.classList.remove('sql-colsel-dragging');
        sqlColSelState.body.classList.remove('sql-colsel-active');
    }
    var layer = document.getElementById('sql-colsel-layer');
    if (layer) layer.innerHTML = '';
}

/** 是否处于列选区（供右键菜单 / 复制剪切入口判断）。 */
function sqlColSelActive() {
    return sqlColSelState.active;
}

/** 当前矩形（两端取 min/max，向上拖与向下拖效果一致）。 */
function sqlColSelBox() {
    return {
        l0: Math.min(sqlColSelState.anchorLine, sqlColSelState.focusLine),
        l1: Math.max(sqlColSelState.anchorLine, sqlColSelState.focusLine),
        c0: Math.min(sqlColSelState.anchorCol, sqlColSelState.focusCol),
        c1: Math.max(sqlColSelState.anchorCol, sqlColSelState.focusCol)
    };
}

// ==================== 复制 / 剪切 / 粘贴 ====================

/** 列选区文本：逐行取矩形内的片段，行间用 \n 连接（空的选中行保留空行）。 */
function sqlColSelText() {
    if (!sqlColSelState.active) return '';
    var box = sqlColSelBox();
    if (box.c1 === box.c0) return '';          // 零宽列光标没有可复制内容
    var lines = (sqlColSelState.input.value || '').split('\n');
    var out = [];
    for (var i = box.l0; i <= box.l1; i++) {
        var line = lines[i] || '';
        out.push(line.slice(Math.min(box.c0, line.length), Math.min(box.c1, line.length)));
    }
    return out.join('\n');
}

function sqlColSelCopy() {
    var box = sqlColSelBox();
    var text = sqlColSelText();
    if (!text) {
        showToast('列选区为空，没有可复制的内容');
        return;
    }
    var count = box.l1 - box.l0 + 1;
    copyText(text, function (ok) {
        showToast(ok ? '已复制列选区（' + count + ' 行）' : '复制失败');
    });
}

function sqlColSelCut() {
    var text = sqlColSelText();
    if (!text) {
        showToast('列选区为空，没有可剪切的内容');
        return;
    }
    copyText(text, function (ok) {
        if (!ok) { showToast('剪切失败：无法写入剪贴板'); return; }
        sqlColSelApplyDelete(0);
        showToast('已剪切列选区');
    });
}

function sqlColSelOnCopy(e) {
    if (!sqlColSelState.active) return;
    e.preventDefault();
    sqlColSelCopy();
}

function sqlColSelOnCut(e) {
    if (!sqlColSelState.active) return;
    e.preventDefault();
    sqlColSelCut();
}

function sqlColSelOnPaste(e) {
    if (!sqlColSelState.active) return;
    var cd = e.clipboardData || window.clipboardData;
    var text = cd ? cd.getData('text/plain') : '';
    if (!text) return;          // 非文本内容交回原生
    e.preventDefault();
    sqlColSelPasteText(text);
}

/**
 * 按列选区粘贴：单行文本逐行插入；行数与选区行数一致则逐行一一对应；否则退回普通粘贴
 * （不把整段多行内容复制到每一行）。
 */
function sqlColSelPasteText(text) {
    if (!sqlColSelState.active) {
        sqlColSelNativePaste(text);
        return;
    }
    var parts = String(text).replace(/\r\n/g, '\n').replace(/\r/g, '\n').split('\n');
    var box = sqlColSelBox();
    var count = box.l1 - box.l0 + 1;
    if (parts.length === 1) {
        sqlColSelApplyInsert(parts[0]);
        return;
    }
    if (parts.length === count) {
        var input = sqlColSelState.input;
        var lines = (input.value || '').split('\n');
        var firstEnd = 0;
        for (var i = 0; i < count; i++) {
            var line = lines[box.l0 + i] || '';
            var cs = Math.min(box.c0, line.length);
            var ce = Math.min(box.c1, line.length);
            lines[box.l0 + i] = line.slice(0, cs) + parts[i] + line.slice(ce);
            if (i === 0) firstEnd = cs + parts[i].length;
        }
        input.value = lines.join('\n');
        // 各行粘贴内容长度不同 → 不再有公共列位：收掉列选区，光标停在第一行插入点之后
        try { input.setSelectionRange(sqlColSelLineColToOffset(lines, box.l0, firstEnd),
                sqlColSelLineColToOffset(lines, box.l0, firstEnd)); } catch (e4) { /* 隐藏控件可能不支持 */ }
        sqlColSelDispatchEdit();
        sqlColSelClear();
        input.focus();
        return;
    }
    showToast('粘贴内容行数与列选区不一致，已按普通粘贴处理');
    sqlColSelNativePaste(text);
}

/** 普通（非列）粘贴：插到当前原生光标处。 */
function sqlColSelNativePaste(text) {
    var input = sqlColSelState.input;
    sqlColSelClear();
    var s = input.selectionStart, e = input.selectionEnd;
    input.value = input.value.slice(0, s) + text + input.value.slice(e);
    var pos = s + text.length;
    try { input.setSelectionRange(pos, pos); } catch (err) { /* 隐藏控件可能不支持 */ }
    sqlColSelDispatchEdit();
    input.focus();
}

// ==================== 编辑（逐行插入 / 删除） ====================

function sqlColSelOnBeforeInput(e) {
    if (!sqlColSelState.active || sqlColSelState.dragging || sqlColSelState.applying) return;
    var type = e.inputType || '';
    if (type === 'insertText') {
        if (!e.data || /[\r\n]/.test(e.data)) {   // 数据缺失 / 多行 → 交回原生
            sqlColSelClear();
            return;
        }
        e.preventDefault();
        sqlColSelApplyInsert(e.data);
        return;
    }
    if (type === 'deleteContentBackward') {
        e.preventDefault();
        sqlColSelApplyDelete(-1);
        return;
    }
    if (type === 'deleteContentForward') {
        e.preventDefault();
        sqlColSelApplyDelete(1);
        return;
    }
    // 回车 / 输入法 / 拖放 / 历史撤销等一律交回原生
    sqlColSelClear();
}

/** 有宽度 → 每行替换该段；零宽 → text 插到每行列位（列位超过行尾时夹到行尾）。 */
function sqlColSelApplyInsert(text) {
    var box = sqlColSelBox();
    var lines = (sqlColSelState.input.value || '').split('\n');
    for (var i = box.l0; i <= box.l1; i++) {
        var line = lines[i] || '';
        var cs = Math.min(box.c0, line.length);
        var ce = Math.min(box.c1, line.length);
        lines[i] = line.slice(0, cs) + text + line.slice(ce);
    }
    // 选区变成「刚插入的这一段」覆盖原来的行范围：连续输入时下一个字符在每行替换 / 追加，
    // 而不是像普通光标一样只落在单行（列编辑的核心手感）
    sqlColSelWrite(lines, box.l0, box.l1, box.c0, box.c0 + text.length);
}

/** dir < 0 = Backspace，dir > 0 = Delete，0 = 删整个列段。 */
function sqlColSelApplyDelete(dir) {
    var box = sqlColSelBox();
    var lines = (sqlColSelState.input.value || '').split('\n');
    var changed = false;
    var newCol = box.c0;
    if (box.c1 > box.c0) {
        for (var i = box.l0; i <= box.l1; i++) {
            var line = lines[i] || '';
            var cs = Math.min(box.c0, line.length);
            var ce = Math.min(box.c1, line.length);
            if (ce > cs) {
                lines[i] = line.slice(0, cs) + line.slice(ce);
                changed = true;
            }
        }
    } else if (dir !== 0) {
        for (var j = box.l0; j <= box.l1; j++) {
            var ln = lines[j] || '';
            var p = Math.min(box.c0, ln.length);
            if (dir < 0) {
                if (p > 0) { lines[j] = ln.slice(0, p - 1) + ln.slice(p); changed = true; }
            } else if (p < ln.length) {
                lines[j] = ln.slice(0, p) + ln.slice(p + 1);
                changed = true;
            }
        }
        if (dir < 0) newCol = Math.max(0, box.c0 - 1);
    }
    if (!changed) {
        sqlColSelPaint();
        return;
    }
    // 行范围保持不变：连续 Backspace / Delete 要一串一串作用到每一行
    sqlColSelWrite(lines, box.l0, box.l1, newCol, newCol);
}

/**
 * 把逐行编辑结果写回编辑器，并把列选区改为新的 [l0,l1]×[c0,c1]（两端可以相等 = 零宽列光标）。
 * 编辑后保持「整段行范围 + 相应的列范围」，连续输入 / 连续删除才对每一行持续生效。
 * 走 input 事件让撤销栈 / 草稿 / 高亮垫层 / 控制台脏态统一接手。
 */
function sqlColSelWrite(lines, l0, l1, c0, c1) {
    var input = sqlColSelState.input;
    var value = lines.join('\n');
    if (value !== input.value) {
        input.value = value;
        var off = sqlColSelLineColToOffset(lines, l1, c1);
        try { input.setSelectionRange(off, off); } catch (err) { /* 隐藏控件可能不支持 */ }
        sqlColSelDispatchEdit();
    }
    sqlColSelState.anchorLine = l0;
    sqlColSelState.anchorCol = c0;
    sqlColSelState.focusLine = l1;
    sqlColSelState.focusCol = c1;
    sqlColSelState.active = true;
    sqlColSelState.lastKey = '';
    if (sqlColSelState.body) sqlColSelState.body.classList.add('sql-colsel-active');
    sqlColSelPaint();
    input.focus();
}

/** 派发 input 事件并同步重画垫层（本模块程序化改文本的统一出口）。 */
function sqlColSelDispatchEdit() {
    sqlColSelState.applying = true;
    try {
        sqlColSelState.input.dispatchEvent(new Event('input', { bubbles: true }));
        renderSqlHighlight();   // 同步更新垫层，下面按新几何画选区
    } finally {
        sqlColSelState.applying = false;
    }
}

// ==================== 键盘 ====================

function sqlColSelOnKeyDown(e) {
    if (!sqlColSelState.active) return;
    if (e.key === 'Escape') {
        e.preventDefault();
        sqlColSelClear();
        return;
    }
    if ((e.ctrlKey || e.metaKey) && !e.altKey) {
        var k = (e.key || '').toLowerCase();
        // 复制 / 剪切直接处理：不依赖 copy / cut 事件（无选区时个别浏览器不派发）
        if (k === 'c') {
            e.preventDefault();
            sqlColSelCopy();
            return;
        }
        if (k === 'x') {
            e.preventDefault();
            sqlColSelCut();
            return;
        }
        // 粘贴不清选区：交给随后的 paste 事件按列逐行插入（Ctrl+V / Shift+Insert 同此）
        if (k === 'v' || k === 'insert') return;
        // 其余快捷键（撤销 / 全选 / 复制行…）先清列选区再走原逻辑
        sqlColSelClear();
        return;
    }
    // 移动光标类按键：清掉列选区，交回原生
    if (['ArrowLeft', 'ArrowRight', 'ArrowUp', 'ArrowDown',
         'Home', 'End', 'PageUp', 'PageDown'].indexOf(e.key) >= 0) {
        sqlColSelClear();
    }
}

// ==================== 绘制 ====================

function sqlColSelPaint() {
    var state = sqlColSelState;
    var body = state.body;
    if (!body) return;
    var layer = document.getElementById('sql-colsel-layer');
    if (!layer) {
        layer = document.createElement('div');
        layer.id = 'sql-colsel-layer';
        layer.className = 'sql-colsel-layer';
        // 垫在高亮垫层之下：色块在文字下面，字色不被染蓝
        body.insertBefore(layer, body.firstChild);
    }
    layer.innerHTML = '';
    if (!state.active) return;

    var input = state.input;
    var lines = (input.value || '').split('\n');
    if (!sqlHl.nodes || sqlHl.nodes.length !== lines.length) {
        renderSqlHighlight();
        if (!sqlHl.nodes || sqlHl.nodes.length !== lines.length) return;
    }
    var nodes = sqlHl.nodes;
    var box = sqlColSelBox();
    var l0 = Math.max(0, Math.min(box.l0, lines.length - 1));
    var l1 = Math.max(l0, Math.min(box.l1, lines.length - 1));
    var layerRect = layer.getBoundingClientRect();
    if (layerRect.width <= 0 || layerRect.height <= 0) return;
    // 整段选区都在可视区外（滚远了）→ 不画；二分会夹到边界行，画出来的只是无效量测
    if (nodes[l1].getBoundingClientRect().bottom < layerRect.top
            || nodes[l0].getBoundingClientRect().top > layerRect.bottom) return;

    var vis = sqlColSelVisibleLines(nodes, l0, l1, layerRect.top, layerRect.bottom);
    if (vis.first > vis.last) return;
    var frag = document.createDocumentFragment();
    for (var i = vis.first; i <= vis.last; i++) {
        var line = lines[i] || '';
        var cs = Math.min(box.c0, line.length);
        var ce = Math.min(box.c1, line.length);
        if (ce > cs) {
            var rects = sqlColSelTextRects(nodes[i], cs, ce);
            for (var k = 0; rects && k < rects.length; k++) {
                sqlColSelAddSeg(frag, layerRect, rects[k], false);
            }
        } else {
            sqlColSelAddSeg(frag, layerRect, sqlColSelCaretRect(nodes[i], cs), true);
        }
    }
    layer.appendChild(frag);
}

/** 只画可视行：行盒纵向单调，二分出与可视区相交的 [first, last]，超长选择不逐行量。 */
function sqlColSelVisibleLines(nodes, l0, l1, top, bottom) {
    var a = l0, b = l1;
    while (a < b) {
        var m = (a + b) >> 1;
        if (nodes[m].getBoundingClientRect().bottom >= top) b = m;
        else a = m + 1;
    }
    var first = a;
    a = l0; b = l1;
    while (a < b) {
        var m2 = (a + b + 1) >> 1;
        if (nodes[m2].getBoundingClientRect().top <= bottom) a = m2;
        else b = m2 - 1;
    }
    return { first: first, last: a };
}

function sqlColSelAddSeg(frag, layerRect, r, thin) {
    if (!r) return;
    var w = thin ? 2 : r.width;
    var h = r.height;
    if (h <= 0 || (w <= 0 && !thin)) return;
    var d = document.createElement('div');
    d.className = 'sql-colsel-seg';
    d.style.left = (r.left - layerRect.left) + 'px';
    d.style.top = (r.top - layerRect.top) + 'px';
    d.style.width = Math.max(1, w) + 'px';
    d.style.height = Math.max(1, h) + 'px';
    frag.appendChild(d);
}

/** 行内第 index 个字符处的光标矩形（取不到时退回行盒左缘）。 */
function sqlColSelCaretRect(root, index) {
    var pos = sqlColSelLocate(root, index);
    if (pos.node) {
        var r = document.createRange();
        try {
            r.setStart(pos.node, pos.offset);
            r.collapse(true);
            var rect = r.getBoundingClientRect();
            if (rect && rect.height > 0) return rect;
        } catch (e) { /* 落到行盒兜底 */ }
    }
    var lr = root.getBoundingClientRect();
    return { left: lr.left, top: lr.top, right: lr.left, bottom: lr.bottom, width: 0, height: lr.height };
}

/** 行内 [start, end) 的文本矩形（折行时一段一行）。 */
function sqlColSelTextRects(root, start, end) {
    var a = sqlColSelLocate(root, start);
    var b = sqlColSelLocate(root, end);
    if (!a.node || !b.node) return null;
    var r = document.createRange();
    try {
        r.setStart(a.node, a.offset);
        r.setEnd(b.node, b.offset);
        return r.getClientRects();
    } catch (e) {
        return null;
    }
}

/** 行元素里按字符序号定位到文本节点 + 偏移；空行返回 node:null。 */
function sqlColSelLocate(root, index) {
    var walker = document.createTreeWalker(root, NodeFilter.SHOW_TEXT, null);
    var pos = 0, node, last = null, lastLen = 0;
    while ((node = walker.nextNode())) {
        var len = node.nodeValue.length;
        if (index <= pos + len) return { node: node, offset: Math.max(0, index - pos) };
        pos += len;
        last = node;
        lastLen = len;
    }
    return last ? { node: last, offset: lastLen } : { node: null, offset: 0 };
}

// ==================== 坐标换算 ====================

function sqlColSelOffsetToLineCol(text, off) {
    off = Math.max(0, Math.min(off || 0, text.length));
    var line = 0, start = 0;
    for (;;) {
        var nl = text.indexOf('\n', start);
        if (nl < 0 || nl >= off) break;
        line++;
        start = nl + 1;
    }
    return { line: line, col: off - start };
}

function sqlColSelLineColToOffset(lines, line, col) {
    line = Math.max(0, Math.min(line, lines.length - 1));
    var off = 0;
    for (var i = 0; i < line; i++) off += (lines[i] || '').length + 1;
    return off + Math.min(col, (lines[line] || '').length);
}
