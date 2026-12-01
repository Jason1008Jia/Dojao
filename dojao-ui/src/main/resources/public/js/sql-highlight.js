// ==================== SQL 语法高亮（textarea + 垫层） ====================
//
// 做法：编辑器本体仍是原生 <textarea> —— 光标、选区、输入法组字、浏览器原生滚动全部保持原生行为；
// 高亮靠它**背后**垫一层字体度量完全相同的 <pre>：textarea 的文字设为透明、只留光标色（caret-color），
// 于是眼睛看到的颜色全部来自垫层，而交互仍由 textarea 负责（垫层 pointer-events:none）。
//
// 为什么不上 contenteditable / 第三方编辑器（CodeMirror 之类）：
//   · contenteditable 会破坏原生撤销栈与输入法组字，还要自己实现光标/选区/粘贴；
//   · 引第三方编辑器 = 加依赖 + 重写「草稿记忆 / 自建撤销栈 / 拖拽落点」这套已跑通的接线；
//   · 本仓前端只有一个 vendored vis-network（DAG 图专用），编辑器这点高亮不值得再加一个。
//
// 染色范围只做三件事（用户口径）：**注释灰、字符串灰、关键字蓝**。字符串里的关键字、注释里的
// 关键字都不能被点亮 —— 所以必须按 token 切分，而不是对整段文本做全局替换。
//
// ★性能：几百行 SQL 也要「丝滑」。旧实现每次按键把整段 SQL 正则 token 化两遍并重建**整棵**高亮
// DOM（几百行 = 几千个节点），一次输入 10~40ms，长 SQL 明显掉帧。现在：
//   · 按行增量：只对「文本改动的行」跑一次扫描（O(改动行)），其余行直接复用缓存的 token / DOM；
//   · 行状态机只在必要时向后传播（块注释 / 跨行字符串的结束状态变了才继续扫下一行）；
//   · 每行包在**块级** <span> 里（display:block + min-height:1lh）—— 每行独立排版，
//     改一行只重排这一行；若用 display:contents 把所有行融进同一个内联流，改一个字符会让
//     整篇（几千行）重新折行，长 SQL 下每次按键都是十几~几十 ms 的强制布局；
//     DOM 按签名做「公共前缀 / 后缀」diff，只替换真正变了的那几行；
//   · 光标移动只重画括号配对涉及的 1~2 行，连扫描都不做（括号配对按需整篇扫一次，仅在光标
//     紧邻括号时发生）；
//   · input/keyup/click/select 合并到一次 requestAnimationFrame，一帧最多重画一次；
//   · ★输入路径不在「写完垫层 DOM 之后」读任何布局属性：滚动条宽度 / 滚动位移都在写 DOM
//     之前预读（此刻布局干净，读不触发重排），transform 值没变就不写（避免无谓的样式失效）。
//     写完垫层 DOM 再读 scrollTop / offsetWidth 会强制同步布局 —— 实测 3000 行时单次按键因此多花 50ms+。

/**
 * 高亮的关键字表（比较时统一转大写，故这里只写大写）。
 *
 * <p>取自 dojao-grammar 的 <code>SqlBase.g4</code> 里日常会写到的关键字，
 * 不求穷尽（多词关键字如 <code>GROUP BY</code> 会被逐个词点亮，视觉上即一整段）。</p>
 */
var SQL_KEYWORDS = {
    SELECT: 1, FROM: 1, WHERE: 1, GROUP: 1, BY: 1, ORDER: 1, HAVING: 1, LIMIT: 1, OFFSET: 1,
    JOIN: 1, INNER: 1, OUTER: 1, LEFT: 1, RIGHT: 1, FULL: 1, CROSS: 1, NATURAL: 1, ON: 1, USING: 1,
    AS: 1, AND: 1, OR: 1, NOT: 1, NULL: 1, IS: 1, IN: 1, BETWEEN: 1, LIKE: 1, EXISTS: 1,
    DISTINCT: 1, ALL: 1, UNION: 1, EXCEPT: 1, INTERSECT: 1, ANY: 1, SOME: 1,
    CASE: 1, WHEN: 1, THEN: 1, ELSE: 1, END: 1, IF: 1,
    ASC: 1, DESC: 1, NULLS: 1, FIRST: 1, LAST: 1,
    WITH: 1, OVER: 1, PARTITION: 1, ROWS: 1, RANGE: 1, PRECEDING: 1, FOLLOWING: 1,
    UNBOUNDED: 1, CURRENT: 1, ROW: 1, WINDOW: 1,
    ROLLUP: 1, CUBE: 1, GROUPING: 1, SETS: 1, CAST: 1, TYPE: 1,
    CREATE: 1, TABLE: 1, VIEW: 1, CATALOG: 1, SCHEMA: 1, DATABASE: 1, FUNCTION: 1, INDEX: 1,
    DROP: 1, ALTER: 1, ADD: 1, COLUMN: 1, RENAME: 1, COMMENT: 1,
    INSERT: 1, INTO: 1, VALUES: 1, UPDATE: 1, SET: 1, DELETE: 1, OVERWRITE: 1, REPLACE: 1,
    SHOW: 1, DESCRIBE: 1, DESC: 1, EXPLAIN: 1, USE: 1, CATALOGS: 1, SCHEMAS: 1, TABLES: 1, COLUMNS: 1,
    PRIMARY: 1, KEY: 1, UNIQUE: 1, DEFAULT: 1, EXTERNAL: 1, LOCATION: 1, STORED: 1, FORMAT: 1,
    TRUE: 1, FALSE: 1, INTERVAL: 1, ESCAPE: 1
};

/** 右括号 → 左括号。 */
var SQL_BRACKET_OPEN_OF = { ')': '(', ']': '[', '}': '{' };

/** 行首状态：普通 / 块注释续行 / 单引号字符串续行 / 双引号字符串续行。 */
var SQL_S_NORMAL = 0, SQL_S_BLOCK = 1, SQL_S_SINGLE = 2, SQL_S_DOUBLE = 3;

function sqlIsBracketChar(ch) {
    return ch === '(' || ch === ')' || ch === '[' || ch === ']' || ch === '{' || ch === '}';
}

/**
 * 编辑器高亮状态（整个页面只有一个物理编辑器）。
 *
 * <p>按行缓存：<code>texts[i]</code> / <code>starts[i]</code>（行首续行状态）/
 * <code>ends[i]</code>（行尾状态）/ <code>pieces[i]</code>（token 片段）/
 * <code>sigs[i]</code>（签名）。编辑时只重算受影响的行，其余行原样复用。</p>
 */
var sqlHl = {
    text: null,
    texts: [],
    starts: [],
    ends: [],
    pieces: [],
    sigs: [],
    lineStarts: [],
    nodes: [],
    pairs: null,
    braceLine: null,
    bracketA: -1,
    bracketB: -1,
    padBase: null,
    padRight: null,
    sbw: -1,
    scrollLeft: 0,
    scrollTop: 0,
    transform: '',
    pending: false,
    remeasure: false
};

// ==================== 单行扫描（状态机） ====================
//
// 只扫一行：行首状态由上一行给出（块注释 / 跨行字符串），行尾状态交给下一行。
// 比「整篇正则 exec」快一个数量级，也是「按行增量」成立的前提。
//
// 输出走共享对象 sqlScanOut（避免每次扫描分配结果对象）；需要括号时把栈 / 映射 / 行号表
// 临时挂到 sqlScanStack / sqlScanPairs / sqlScanBraceLine 上。

var sqlScanOut = { pieces: null, endState: SQL_S_NORMAL };
var sqlScanStack = null;
var sqlScanPairs = null;
var sqlScanBraceLine = null;

/**
 * 扫描一行 SQL。
 *
 * @param {string}  line       行文本（不含换行）
 * @param {number}  lineNo     行号（括号高亮用）
 * @param {number}  base       本行首字符在全文中的绝对偏移
 * @param {number}  startState 行首状态（SQL_S_*）
 * @param {boolean} withPieces true = 产出 token 片段（渲染用）
 * @param {boolean} withBracket true = 顺便做括号配对
 */
function sqlScanLine(line, lineNo, base, startState, withPieces, withBracket) {
    var pieces = withPieces ? [] : null;
    var state = startState;
    var i = 0, n = line.length;

    function add(cls, text) {
        if (!pieces || !text) return;
        pieces.push({ t: text, cls: cls });
    }

    /** 普通字符合进上一个「无色」片段，减少节点数（空白 / 标点连成一段）。 */
    function addPlain(text) {
        if (!pieces || !text) return;
        var last = pieces.length ? pieces[pieces.length - 1] : null;
        if (last && last.cls === '' && !last.br) {
            last.t += text;
        } else {
            pieces.push({ t: text, cls: '' });
        }
    }

    function bracket(ch, abs) {
        if (!withBracket) return;
        sqlScanBraceLine[abs] = lineNo;
        if (ch === '(' || ch === '[' || ch === '{') {
            sqlScanStack.push({ ch: ch, idx: abs });
        } else if (sqlScanStack.length
                && sqlScanStack[sqlScanStack.length - 1].ch === SQL_BRACKET_OPEN_OF[ch]) {
            var open = sqlScanStack.pop().idx;
            sqlScanPairs[open] = abs;
            sqlScanPairs[abs] = open;
        }
    }

    // ---- 行首续行状态 ----
    if (state === SQL_S_BLOCK) {
        var blockEnd = line.indexOf('*/');
        if (blockEnd < 0) {
            add('sql-tok-comment', line);
            sqlScanOut.pieces = pieces;
            sqlScanOut.endState = state;
            return;
        }
        add('sql-tok-comment', line.slice(0, blockEnd + 2));
        i = blockEnd + 2;
        state = SQL_S_NORMAL;
    } else if (state === SQL_S_SINGLE || state === SQL_S_DOUBLE) {
        var q0 = state === SQL_S_SINGLE ? "'" : '"';
        var closed0 = false;
        while (i < n) {
            var c0 = line.charAt(i);
            if (c0 === '\\') { i += 2; continue; }
            if (c0 === q0) {
                if (i + 1 < n && line.charAt(i + 1) === q0) { i += 2; continue; }   // '' / "" 转义
                i++;
                closed0 = true;
                break;
            }
            i++;
        }
        add('sql-tok-string', line.slice(0, i));
        if (!closed0) {
            sqlScanOut.pieces = pieces;
            sqlScanOut.endState = state;
            return;
        }
        state = SQL_S_NORMAL;
    }

    // ---- 行内 ----
    while (i < n) {
        var ch = line.charAt(i);

        // -- 行注释：到行尾
        if (ch === '-' && line.charAt(i + 1) === '-') {
            add('sql-tok-comment', line.slice(i));
            i = n;
            break;
        }
        // /* 块注释：可能延续到下一行
        if (ch === '/' && line.charAt(i + 1) === '*') {
            var commentEnd = line.indexOf('*/', i + 2);
            if (commentEnd < 0) {
                add('sql-tok-comment', line.slice(i));
                state = SQL_S_BLOCK;
                i = n;
                break;
            }
            add('sql-tok-comment', line.slice(i, commentEnd + 2));
            i = commentEnd + 2;
            continue;
        }
        // 字符串：可能延续到下一行
        if (ch === "'" || ch === '"') {
            var quote = ch;
            var stringStart = i;
            var closed = false;
            i++;
            while (i < n) {
                var c = line.charAt(i);
                if (c === '\\') { i += 2; continue; }
                if (c === quote) {
                    if (i + 1 < n && line.charAt(i + 1) === quote) { i += 2; continue; }
                    i++;
                    closed = true;
                    break;
                }
                i++;
            }
            add('sql-tok-string', line.slice(stringStart, i));
            if (!closed) {
                state = quote === "'" ? SQL_S_SINGLE : SQL_S_DOUBLE;
                break;   // i == n
            }
            continue;
        }
        // 反引号标识符：不染色，整段吞（不跨行）
        if (ch === '`') {
            var tickEnd = line.indexOf('`', i + 1);
            var tickTo = tickEnd < 0 ? n : tickEnd + 1;
            addPlain(line.slice(i, tickTo));
            i = tickTo;
            continue;
        }
        // 数字
        if (ch >= '0' && ch <= '9') {
            var numStart = i;
            i++;
            while (i < n) {
                var nd = line.charAt(i);
                if ((nd >= '0' && nd <= '9') || nd === '.') i++;
                else break;
            }
            addPlain(line.slice(numStart, i));
            continue;
        }
        // 标识符 / 关键字
        if ((ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || ch === '_') {
            var wordStart = i;
            i++;
            while (i < n) {
                var wc = line.charAt(i);
                if ((wc >= 'a' && wc <= 'z') || (wc >= 'A' && wc <= 'Z')
                        || (wc >= '0' && wc <= '9') || wc === '_' || wc === '$') i++;
                else break;
            }
            var word = line.slice(wordStart, i);
            if (SQL_KEYWORDS.hasOwnProperty(word.toUpperCase())) {
                add('sql-tok-keyword', word);
            } else {
                addPlain(word);
            }
            continue;
        }
        // 括号：登记配对（只在普通状态出现，字符串/注释里不会走到这里）。
        // 单独成片段（br=true，不参与普通文本合并），渲染时才能按绝对偏移加配对背景。
        if (sqlIsBracketChar(ch)) {
            bracket(ch, base + i);
            if (pieces) pieces.push({ t: ch, cls: '', br: true });
            i++;
            continue;
        }
        // 其它单字符 / 空白
        addPlain(ch);
        i++;
    }

    sqlScanOut.pieces = pieces;
    sqlScanOut.endState = state;
}

/** 一行的 token 签名：内容 + 颜色都没变就复用旧 DOM。 */
function sqlLineSignature(pieces) {
    var s = '';
    for (var i = 0; i < pieces.length; i++) {
        s += pieces[i].cls + '\u0001' + pieces[i].t + '\u0002';
    }
    return s;
}

/**
 * 用一行 token 片段建一个块级 <span>（一行一个盒子，排版按行隔离）。
 *
 * <p>不再在行尾补 '\n' 文本节点：块级元素自带断行；空行的高度由 CSS 的
 * {@code min-height:1lh} 保住（BFC 内没有行盒的块高度为 0，与 textarea 的空行对不齐）。</p>
 */
function buildSqlLineNode(pieces, lineStart) {
    var span = document.createElement('span');
    span.className = 'sql-line';
    var plain = '';
    var pos = lineStart;
    for (var i = 0; i < pieces.length; i++) {
        var p = pieces[i];
        var abs = pos;
        pos += p.t.length;
        var cls = p.cls;
        // 只有光标旁那一对括号加背景；不改变字宽（CSS 只用背景/阴影）。
        // ★绝对偏移由「行起点 + 片段累计长度」现算，不能用扫描时缓存的偏移 ——
        //   在文件头部插入一行后，后面所有行的绝对偏移都会平移，缓存值会失效。
        if (p.br && (abs === sqlHl.bracketA || abs === sqlHl.bracketB)) {
            cls = 'sql-bracket-match';
        }
        if (!cls) {
            plain += p.t;
            continue;
        }
        if (plain) {
            span.appendChild(document.createTextNode(plain));
            plain = '';
        }
        var el = document.createElement('span');
        el.className = cls;
        el.textContent = p.t;
        span.appendChild(el);
    }
    if (plain) span.appendChild(document.createTextNode(plain));
    return span;
}

/** 括号配对（按需整篇扫一次；只在光标紧邻括号时才调用，正常打字不会触发）。 */
function ensureSqlBracketPairs() {
    if (sqlHl.pairs) return;
    var pairs = Object.create(null);
    var braceLine = Object.create(null);
    var stack = [];
    var state = SQL_S_NORMAL;
    var base = 0;
    var texts = sqlHl.texts;

    sqlScanStack = stack;
    sqlScanPairs = pairs;
    sqlScanBraceLine = braceLine;
    for (var i = 0; i < texts.length; i++) {
        sqlScanLine(texts[i], i, base, state, false, true);
        state = sqlScanOut.endState;
        base += texts[i].length + 1;      // + '\n'
    }
    sqlScanStack = null;
    sqlScanPairs = null;
    sqlScanBraceLine = null;

    sqlHl.pairs = pairs;
    sqlHl.braceLine = braceLine;
}

/** 取光标旁那个括号的配对（有选区时不配对）。 */
function sqlBracketPairAt(input, text) {
    if (input.selectionStart !== input.selectionEnd) return null;
    var caret = input.selectionStart;
    if (!text || caret < 0) return null;
    var idx = -1;
    if (sqlIsBracketChar(text.charAt(caret))) idx = caret;
    else if (caret > 0 && sqlIsBracketChar(text.charAt(caret - 1))) idx = caret - 1;
    if (idx < 0) return null;
    ensureSqlBracketPairs();
    var other = sqlHl.pairs[idx];
    if (other === undefined) return null;
    return [Math.min(idx, other), Math.max(idx, other)];
}

/** 旧行 DOM 按签名做公共前缀 / 后缀复用，只重建中间真正变了的行。 */
function diffSqlDom(code, oldSigs, oldNodes, newSigs, n) {
    var oldN = oldSigs.length;

    var p = 0;
    while (p < n && p < oldN && newSigs[p] === oldSigs[p]) p++;
    var s = 0;
    while (s < n - p && s < oldN - p && newSigs[n - 1 - s] === oldSigs[oldN - 1 - s]) s++;

    for (var i = p; i < oldN - s; i++) {
        var gone = oldNodes[i];
        if (gone && gone.parentNode === code) code.removeChild(gone);
    }

    var anchor = s > 0 ? oldNodes[oldN - s] : null;
    if (anchor && anchor.parentNode !== code) anchor = null;

    var merged = oldNodes.slice(0, p);
    for (i = p; i < n - s; i++) {
        var node = buildSqlLineNode(sqlHl.pieces[i], sqlHl.lineStarts[i]);
        if (anchor) code.insertBefore(node, anchor);
        else code.appendChild(node);
        merged.push(node);
    }
    for (i = n - s; i < n; i++) merged.push(oldNodes[oldN - (n - i)]);

    sqlHl.nodes = merged;
    sqlHl.sigs = newSigs;
}

/**
 * 文本变化：按行做增量重算。
 *
 * <p>先按<b>行文本</b>找公共前缀 / 后缀；只扫描中间变更的行，并在「行尾续行状态」变化时
 * 向后传播（例如新插入了一个未闭合的 <code>/*</code>，后面的行都要按注释重算）。</p>
 */
function updateSqlText(code, input, text) {
    var newTexts = text.split('\n');
    var n = newTexts.length;
    var oldTexts = sqlHl.texts;
    var oldN = oldTexts.length;
    var oldSigs = sqlHl.sigs;
    var oldNodes = sqlHl.nodes;

    var p = 0;
    while (p < n && p < oldN && newTexts[p] === oldTexts[p]) p++;
    var s = 0;
    while (s < n - p && s < oldN - p && newTexts[n - 1 - s] === oldTexts[oldN - 1 - s]) s++;

    var starts = oldTexts.length ? sqlHl.starts.slice(0, p) : [];
    var ends = oldTexts.length ? sqlHl.ends.slice(0, p) : [];
    var pieces = oldTexts.length ? sqlHl.pieces.slice(0, p) : [];
    var sigs = oldTexts.length ? sqlHl.sigs.slice(0, p) : [];
    var lineStarts = oldTexts.length ? sqlHl.lineStarts.slice(0, p) : [];

    var state = p === 0 ? SQL_S_NORMAL : sqlHl.ends[p - 1];
    var base = p === 0 ? 0 : (sqlHl.lineStarts[p - 1] + oldTexts[p - 1].length + 1);
    var i = p;

    // 中段：逐行重扫，行尾状态变了就继续向后传播
    for (; i < n; i++) {
        var oldIdx = oldN - (n - i);   // 与后缀对齐的旧行号（可能 < 0）
        if (i >= n - s && oldIdx >= 0 && oldIdx < oldN
                && state === sqlHl.starts[oldIdx]) {
            // 状态收敛：剩余后缀行完全一致（文本相同 + 行首状态相同）→ 整段复用
            for (var k = i; k < n; k++) {
                var src = oldN - (n - k);
                starts.push(sqlHl.starts[src]);
                ends.push(sqlHl.ends[src]);
                pieces.push(sqlHl.pieces[src]);
                sigs.push(sqlHl.sigs[src]);
                lineStarts.push(base);
                base += newTexts[k].length + 1;
            }
            break;
        }

        sqlScanLine(newTexts[i], i, base, state, true, false);
        var linePieces = sqlScanOut.pieces;
        starts.push(state);
        pieces.push(linePieces);
        sigs.push(sqlLineSignature(linePieces));
        lineStarts.push(base);
        state = sqlScanOut.endState;
        ends.push(state);
        base += newTexts[i].length + 1;
    }

    // 更新全局状态
    sqlHl.text = text;
    sqlHl.texts = newTexts;
    sqlHl.starts = starts;
    sqlHl.ends = ends;
    sqlHl.pieces = pieces;
    sqlHl.sigs = sigs;
    sqlHl.lineStarts = lineStarts;
    sqlHl.pairs = null;          // 文本变了 → 括号配对失效，等光标靠近括号时再算
    sqlHl.braceLine = null;

    // 新光标处的配对（仅在紧邻括号时才真正扫描；否则 sqlHl.bracket* = -1）
    var pair = sqlBracketPairAt(input, text);
    sqlHl.bracketA = pair ? pair[0] : -1;
    sqlHl.bracketB = pair ? pair[1] : -1;

    diffSqlDom(code, oldSigs, oldNodes, sigs, n);
}

/** 光标移动：只重建「旧配对 / 新配对」涉及的那几行（通常 1~2 行），不扫描文本。 */
function updateSqlBrackets(code, input, text) {
    var pair = sqlBracketPairAt(input, text);
    var a = pair ? pair[0] : -1;
    var b = pair ? pair[1] : -1;
    if (a === sqlHl.bracketA && b === sqlHl.bracketB) return;

    var affected = [];
    function add(offset) {
        if (offset < 0) return;
        var line = sqlHl.braceLine ? sqlHl.braceLine[offset] : undefined;
        if (line === undefined) return;
        if (affected.indexOf(line) < 0) affected.push(line);
    }
    add(sqlHl.bracketA);
    add(sqlHl.bracketB);
    add(a);
    add(b);
    sqlHl.bracketA = a;
    sqlHl.bracketB = b;

    for (var i = 0; i < affected.length; i++) {
        var line = affected[i];
        var node = buildSqlLineNode(sqlHl.pieces[line], sqlHl.lineStarts[line]);
        var old = sqlHl.nodes[line];
        if (old && old.parentNode === code) code.replaceChild(node, old);
        sqlHl.nodes[line] = node;
    }
}

/** 垫层右内边距（textarea 右 padding + 滚动条宽度）。padding 只量一次，滚动条宽度输入时量。 */
function measureSqlHighlight(input, host, force) {
    if (force || sqlHl.padBase == null) {
        sqlHl.padBase = parseFloat(window.getComputedStyle(input).paddingRight) || 0;
    }
    var width = input.offsetWidth;
    if (width <= 0) return;   // 控件隐藏（切去了别的标签页）时量不出滚动条，保留上一次的值
    var sbw = Math.max(0, width - input.clientWidth);
    if (sbw !== sqlHl.sbw) {
        sqlHl.sbw = sbw;
        var pad = sqlHl.padBase + sbw;
        if (pad !== sqlHl.padRight) {
            sqlHl.padRight = pad;
            host.style.paddingRight = pad + 'px';
        }
    }
}

/**
 * 对齐垫层：滚动位移 + 右内边距。
 *
 * <p>位移用 <code>transform</code> 加在内层 <code>code</code> 上，而<b>不是</b>给垫层设
 * <code>scrollTop</code>：后者要求「内容确实溢出了盒」才有效，一旦盒高写成 auto 就静默失效
 * ——垫层不滚、textarea 滚，于是选中的阴影在文字上滑动、点击落点也整体错位。
 * transform 没有这个前提，垫层是 <code>overflow:hidden</code> 的定高盒时一定生效。</p>
 *
 * <p><b>输入路径只写不读</b>：刚重建过垫层 DOM 时读 scrollTop/offsetWidth 会强制同步布局，
 * 3000 行时一次多花 50ms+。所以 typed 路径由 {@link renderSqlHighlight} 在写 DOM <b>之前</b>
 * 预读滚动位移（此刻布局是干净的），这里传 <code>readScroll=false</code> 只用缓存；滚动事件里
 * 没有待处理 DOM 写入，直接传 true 现读。transform 值没变则跳过写入，避免无谓的样式失效。</p>
 */
function syncSqlHighlight(input, host, readScroll) {
    if (readScroll !== false) {
        sqlHl.scrollLeft = input.scrollLeft;
        sqlHl.scrollTop = input.scrollTop;
    }
    var code = document.getElementById('sql-highlight-code');
    if (code) {
        var transform = 'translate(' + (-sqlHl.scrollLeft) + 'px,'
                + (-sqlHl.scrollTop) + 'px)';
        if (transform !== sqlHl.transform) {
            sqlHl.transform = transform;
            code.style.transform = transform;
        }
    }
    if (host && sqlHl.padRight == null) measureSqlHighlight(input, host);
}

/** 真正重画的入口（外部也会直接调用，例如撤销 / 切标签后）。 */
function renderSqlHighlight() {
    var host = document.getElementById('sql-highlight');
    var code = document.getElementById('sql-highlight-code');
    var input = document.getElementById('query-input');
    if (!host || !code || !input) return;

    // ★在写 DOM 之前量滚动条宽度 / 预读滚动位移：measure 里的 offsetWidth 读过之后布局是干净的，
    // 此时读 scrollLeft/scrollTop 不花额外代价；等重建完垫层 DOM 再读就是一次全篇强制同步布局。
    measureSqlHighlight(input, host);
    sqlHl.scrollLeft = input.scrollLeft;
    sqlHl.scrollTop = input.scrollTop;

    var text = input.value || '';
    if (text !== sqlHl.text) {
        updateSqlText(code, input, text);
    } else {
        updateSqlBrackets(code, input, text);
    }
    syncSqlHighlight(input, host, false);

    // 本帧写 DOM 可能让滚动条出现 / 消失（content 高度变化）→ 下一帧布局稳定后再校正一次
    // padding-right（只改样式，不重建 DOM）。
    if (!sqlHl.remeasure) {
        sqlHl.remeasure = true;
        var fix = function () {
            sqlHl.remeasure = false;
            measureSqlHighlight(input, host);
            syncSqlHighlight(input, host);
        };
        if (window.requestAnimationFrame) window.requestAnimationFrame(fix);
        else setTimeout(fix, 0);
    }
}

/** 合并到下一帧：打字 / 光标移动再频繁，一帧最多重画一次。 */
function scheduleSqlHighlight() {
    if (sqlHl.pending) return;
    sqlHl.pending = true;
    var run = function () {
        sqlHl.pending = false;
        renderSqlHighlight();
    };
    if (window.requestAnimationFrame) window.requestAnimationFrame(run);
    else setTimeout(run, 0);
}

/** 绑定编辑器高亮（首页初始化时调一次）。 */
function bindSqlHighlight() {
    var input = document.getElementById('query-input');
    var host = document.getElementById('sql-highlight');
    var body = document.querySelector('.sql-editor-body');
    if (!input || !host || !body) return;

    input.addEventListener('input', function () {
        // 输入法组字期间 value 还没更新、垫层画不出来；结束（compositionend）后再重画
        if (body.classList.contains('sql-composing')) return;
        scheduleSqlHighlight();
    });
    // 光标移动不触发 input：点击、方向键、拖选都要重算「光标旁是哪一对括号」。
    // 括号更新只重建涉及的 1~2 行；文本没变时不扫描。
    input.addEventListener('click', scheduleSqlHighlight);
    input.addEventListener('keyup', scheduleSqlHighlight);
    input.addEventListener('select', scheduleSqlHighlight);
    // 滚动只要跟住位移（只写 transform，不重画 DOM、不读布局）
    input.addEventListener('scroll', function () { syncSqlHighlight(input, host); });

    // 输入法组字期间浏览器还没把候选串写进 value，垫层也就画不出来 —— 而 textarea 的文字是透明的，
    // 组字中的字会「看不见」。故组字期间把自带颜色还给 textarea、先把垫层藏起来，结束再换回来。
    input.addEventListener('compositionstart', function () { body.classList.add('sql-composing'); });
    input.addEventListener('compositionend', function () {
        body.classList.remove('sql-composing');
        renderSqlHighlight();
    });

    // 盒子一变（拖编辑器高度把手、窗口缩放、滚动条出现/消失）折行位置与滚动条宽度就变了。
    // 只需重量尺寸 + 跟住滚动，**不要**重建高亮 DOM（内容没变，重建纯属浪费）。
    function onResize() {
        measureSqlHighlight(input, host, true);
        syncSqlHighlight(input, host);
    }
    if (window.ResizeObserver) {
        new ResizeObserver(onResize).observe(input);
    }
    window.addEventListener('resize', onResize);

    measureSqlHighlight(input, host, true);
    renderSqlHighlight();
}
