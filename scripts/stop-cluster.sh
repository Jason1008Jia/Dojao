#!/usr/bin/env bash
# ============================================================================
# Dojao 集群关闭脚本 —— kill -9（每台节点先搜出 dojao 进程，再逐个强杀）
#
# 做的事（每台节点一次 ssh）：
#   1. ps 搜出「java 进程且命令行含 dojao」的 PID
#      （bin/dojao 是 exec java；both 模式下 ClusterMain 及其拉起的 Master/Worker
#        子 JVM 都匹配）
#   2. 打印搜到的进程（PID / 已运行时长 / 命令行）
#   3. 对每个 PID 执行 kill -9
#   4. 复查：仍有残留则列出该节点并让整个脚本以非 0 退出
#
# 用法：
#   ./stop-cluster.sh                        # 关默认三节点（逆序：Master 最后）
#   NODES="hostA hostB" ./stop-cluster.sh    # 只关指定节点
#   ORDER=as-is ./stop-cluster.sh            # 按 NODES 原顺序关（默认逆序）
#
# 注意：kill -9 不做任何收尾 —— 正在执行的查询直接死亡、spill 临时目录留在
#       <DOJAO_HOME>/spill/ 下不会清理。仅用于「卡死 / 必须立刻停」的场景。
# ============================================================================
set -uo pipefail

# ---------------------------- 可调参数 ----------------------------
NODES="${NODES:-uc-hb2-zqkj-hdp-gateway02 uc-hb2-zqkj-hdp-gateway03 uc-hb2-zqkj-hdp-gateway04}"
SSH_OPTS="${SSH_OPTS:--o ConnectTimeout=10}"
# 默认逆序：Master 一般是 NODES 第一个（gateway02），放最后杀，避免 Worker 先死后反复重连。
ORDER="${ORDER:-reverse}"

log() { printf '\n\033[1;34m===== 关闭 %s =====\033[0m\n' "$*"; }

# 用字符串而不是数组拼节点列表：bash 4.4 之前 set -u 下空数组 "${arr[@]}" 会报
# "unbound variable"（CentOS 7 自带 bash 4.2 就是这样）。
if [ "$ORDER" = "as-is" ]; then
    TARGETS="$NODES"
else
    TARGETS=""
    for node in $NODES; do TARGETS="$node${TARGETS:+ $TARGETS}"; done
fi

FAILED=0
for node in $TARGETS; do
    log "$node"
    if ! ssh $SSH_OPTS "$node" bash -s <<'REMOTE'
set -u
# 匹配 java 进程（命令行含 dojao）。[j]ava / [d]ojao 字符类保证 ps 输出里
# 本命令自身的 shell / grep 不会被匹配到；-ww 关掉 ps 的宽度截断（宽 classpath
# 会把 cmdline 截到 80 列，导致漏搜）。
# 排除 dojao-cli：那是交互式客户端，不是集群进程。
LIST=$(ps -eww -o pid=,etime=,args= | grep -E '[j]ava .*[d]ojao' | grep -v 'DojaoCli')
if [ -z "$LIST" ]; then
    echo "  (无 dojao 进程)"
    exit 0
fi
echo "  搜到进程："
echo "$LIST" | sed 's/^/    /'
for pid in $(echo "$LIST" | awk '{print $1}'); do
    if kill -9 "$pid" 2>/dev/null; then
        echo "  kill -9 $pid  完成"
    else
        echo "  kill -9 $pid  失败（进程已退出 / 无权限）"
    fi
done
sleep 1
LEFT=$(ps -eww -o pid=,args= | grep -E '[j]ava .*[d]ojao' | grep -v 'DojaoCli')
if [ -n "$LEFT" ]; then
    echo "  [残留] 仍有 dojao 进程未退出："
    echo "$LEFT" | sed 's/^/    /'
    exit 1
fi
echo "  已全部退出"
REMOTE
    then
        FAILED=1
    fi
done

if [ "$FAILED" -eq 0 ]; then
    printf '\n\033[1;32m全部节点已关闭。\033[0m\n'
else
    printf '\n\033[1;31m有节点存在残留进程或 ssh 失败，见上方输出。\033[0m\n' >&2
    exit 1
fi
