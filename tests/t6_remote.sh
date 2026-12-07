#!/bin/bash
# T6 remote helper: temporarily enable --scheduling-policy priority on the moe
# engine, with byte-exact backup/restore. Transferred via base64 and executed
# as: bash /tmp/t6_remote.sh <subcommand>
set -u
S=/root/autodl-tmp/scripts/start_moe.sh
B=$S.pacer-t6-backup
PIDF=/root/autodl-tmp/scripts/moe_6017.pid
case "${1:-}" in
  backup)
    cp -a "$S" "$B"
    md5sum "$S" "$B"
    ;;
  enable)
    if grep -q 'scheduling-policy' "$S"; then echo ALREADY_ENABLED; exit 1; fi
    sed -i 's|^  --trust-remote-code \\$|  --trust-remote-code \\\n  --scheduling-policy priority \\|' "$S"
    ADD=$(diff "$B" "$S" | grep -c '^>')
    DEL=$(diff "$B" "$S" | grep -c '^<')
    echo "diff_added=$ADD diff_deleted=$DEL"
    diff "$B" "$S"
    if [ "$ADD" = "1" ] && [ "$DEL" = "0" ]; then echo ENABLE_OK; else echo ENABLE_BAD_DIFF; exit 1; fi
    ;;
  kill_engine)
    PID=$(cat "$PIDF" 2>/dev/null || true)
    if [ -n "$PID" ]; then kill "$PID" 2>/dev/null; fi
    sleep 3
    pkill -f 'vllm.entrypoints.openai.api_server' 2>/dev/null
    for i in $(seq 1 30); do
      if ! pgrep -f 'vllm.entrypoints.openai.api_server' >/dev/null 2>&1; then
        echo ENGINE_DOWN
        exit 0
      fi
      sleep 2
    done
    echo STILL_UP
    exit 1
    ;;
  start_engine)
    bash "$S"
    ;;
  status)
    C=$(curl -s -o /dev/null -w '%{http_code}' --max-time 3 http://127.0.0.1:6017/health || true)
    echo "health=$C"
    echo "pidfile=$(cat $PIDF 2>/dev/null)"
    pgrep -af 'vllm.entrypoints.openai.api_server' | head -2
    ;;
  restore)
    cp -a "$B" "$S"
    if cmp "$B" "$S"; then echo CMP_OK; else echo CMP_FAIL; exit 1; fi
    md5sum "$S"
    ;;
  *)
    echo "usage: $0 backup|enable|kill_engine|start_engine|status|restore"
    exit 2
    ;;
esac
