#!/usr/bin/env bash
# ECMP 改表演练 —— 连续改表 + 超限保留原表 的 curl 走查脚本。
#
# 用法（先 docker compose up --build，或本地起 uvicorn）：
#   bash scripts/demo_flow.sh
#   BASE_URL=http://127.0.0.1:8000 bash scripts/demo_flow.sh
#
# 同样的参数可以直接填到 http://localhost:8000/docs 的 Swagger 表单里。
set -u

BASE_URL="${BASE_URL:-http://127.0.0.1:8000}"

say() { printf '\n== %s ==\n' "$1"; }
post() { curl -s -X POST "$BASE_URL$1" -H 'Content-Type: application/json' -d "$2"; }
show() {
  if command -v jq >/dev/null 2>&1; then jq "$@"; else cat; fi
}

say "0. 健康检查 / 重置"
curl -s "$BASE_URL/health" | show
post /reset '{}' | show '{table: .table, port_counts: .port_counts}'

say "1. 按连接号 + 已算好的桶号接入 5 条连接"
post /connections '{"connection_id":"C1001","bucket":1}' | show '{cid:.connection_id,bucket,egress:.egress_port}'
post /connections '{"connection_id":"C1002","bucket":4}' | show '{cid:.connection_id,bucket,egress:.egress_port}'
post /connections '{"connection_id":"C1003","bucket":0}' | show '{cid:.connection_id,bucket,egress:.egress_port}'
post /connections '{"connection_id":"C1004","bucket":6}' | show '{cid:.connection_id,bucket,egress:.egress_port}'
post /connections '{"connection_id":"C1005","bucket":2}' | show '{cid:.connection_id,bucket,egress:.egress_port}'

say "2. 查询 C1001 的出口（固化出口 + 当前桶表端口 + 是否例外）"
curl -s "$BASE_URL/connections/C1001/egress" | show

say "3. 第一次改表：目标 [4,2,2]，例外上限 0（桶数与固化出口可兼顾，0 例外启用）"
post /rebalance '{"target_counts":[4,2,2],"exception_cap":0}' \
  | show '{status,applied,minimum_exceptions,in_use_table,port_counts,reason}'

say "4. 第二次连续改表：目标 [3,2,3]，上限 100（再次无例外切换）"
post /rebalance '{"target_counts":[3,2,3],"exception_cap":100}' \
  | show '{status,applied,minimum_exceptions,in_use_table,port_counts,reason}'

say "5. 第三次改表：把 port2 压到 0 个桶（目标 [4,4,0]），上限 0 —— C1005 必然变例外，保留原表"
BEFORE=$(curl -s "$BASE_URL/table" | jq -c '.in_use_table' 2>/dev/null || true)
echo "改前在用桶表: $BEFORE"
post /rebalance '{"target_counts":[4,4,0],"exception_cap":0}' \
  | show '{status,applied,minimum_exceptions,exception_cap,candidate_table,in_use_table,reason}'
AFTER=$(curl -s "$BASE_URL/table" | jq -c '.in_use_table' 2>/dev/null || true)
echo "改后在用桶表: $AFTER"
[ "$BEFORE" = "$AFTER" ] && echo "✅ 超限后原表未变" || echo "❌ 桶表发生了变化"

say "6. 同一目标把上限放宽到 4 —— 启用"
post /rebalance '{"target_counts":[4,4,0],"exception_cap":4}' \
  | show '{status,applied,minimum_exceptions,in_use_table,port_counts,reason}'

say "7. 查看当前例外；结束一条例外连接后再看"
curl -s "$BASE_URL/exceptions" | show '{count,exceptions:[.exceptions[]|{connection_id,bucket,egress_port,table_port}]}'
VICTIM=$(curl -s "$BASE_URL/exceptions" | jq -r '.exceptions[0].connection_id // empty' 2>/dev/null || true)
if [ -n "$VICTIM" ]; then
  curl -s -X DELETE "$BASE_URL/connections/$VICTIM" | show
  curl -s "$BASE_URL/exceptions" | show '{count}'
fi

say "8. 试算（dry_run）不改表"
post /rebalance '{"target_counts":[2,2,4],"exception_cap":0,"dry_run":true}' \
  | show '{status,applied,minimum_exceptions,candidate_table,in_use_table}'

say "完成。打开 $BASE_URL/docs 可在 Swagger UI 中重复以上操作。"
