#!/usr/bin/env bash
# fake_cli.sh — 伪 Claude Code CLI，用于 runner 端到端测试。
#
# 行为由参数决定：
#   ok        打印 3 条 stream-json 事件后正常退出
#   slow N    每隔 N 秒打印一条事件，直到收到信号或打印完 100 条
#   big N     打印一行 N 字节的 JSON（验证 Scanner buffer）
#   hang      不读 stdin 也不退出，配合测试超时
#   child     再 spawn 一个 sleep 子进程，测试 Setpgid + kill pgid
#
# 始终从 stdin 读一行（如果有），以模拟 "claude -p -" 的行为。
set -u

MODE="${1:-ok}"

# 尽量读一下 stdin（非阻塞），让 runner 的 stdin 写入能 drain。
if [[ ! -t 0 ]]; then
  # 丢弃 stdin，避免 Go 侧 stdin writer 被阻塞
  cat >/dev/null &
  CAT_PID=$!
  # shellcheck disable=SC2064
  trap "kill $CAT_PID 2>/dev/null || true" EXIT
fi

emit() {
  # 打印一行 JSON，带 flush
  printf '%s\n' "$1"
}

case "$MODE" in
  ok)
    emit '{"type":"system","subtype":"init","session_id":"fake-1"}'
    emit '{"type":"assistant","message":{"content":[{"type":"text","text":"{\"summary\":\"hi\"}"}]},"usage":{"input_tokens":10,"output_tokens":5}}'
    emit '{"type":"result","subtype":"success","result":"done","usage":{"input_tokens":100,"output_tokens":20}}'
    exit 0
    ;;

  slow)
    INTERVAL="${2:-1}"
    # bash 在等待前台子进程时不会立刻处理 trap，因此把 sleep 放到后台
    # 再 wait，这样 SIGTERM 能立即触发 trap 并优雅退出。
    trap 'emit "{\"type\":\"system\",\"subtype\":\"sigterm\"}"; exit 0' TERM INT
    for i in $(seq 1 100); do
      emit "{\"type\":\"system\",\"subtype\":\"tick\",\"n\":$i}"
      sleep "$INTERVAL" &
      wait $! || true
    done
    ;;

  big)
    N="${2:-2000000}" # 2MB 默认
    # 生成一行 N 字节的 JSON text
    PAYLOAD=$(head -c "$N" </dev/zero | tr '\0' 'x')
    emit "{\"type\":\"assistant\",\"message\":{\"content\":[{\"type\":\"text\",\"text\":\"$PAYLOAD\"}]}}"
    emit '{"type":"result","subtype":"success"}'
    exit 0
    ;;

  hang)
    # 永不退出
    while true; do sleep 3600; done
    ;;

  child)
    # 再起一个 long-running 子进程，测试 pgid kill
    (sleep 300) &
    CHILD=$!
    emit "{\"type\":\"system\",\"subtype\":\"child_spawned\",\"pid\":$CHILD}"
    trap 'kill $CHILD 2>/dev/null; exit 0' TERM INT
    wait $CHILD
    ;;

  *)
    echo "unknown mode: $MODE" 1>&2
    exit 2
    ;;
esac
