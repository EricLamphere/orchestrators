#!/usr/bin/env bash
# Tiny process manager used by every project's Taskfile.
#
#   service.sh start  <name> -- <command...>   run command in the background
#   service.sh stop   <name>                   stop it (and all its children)
#   service.sh status <name>                   print running / stopped
#   service.sh wait-http <url> [timeout_s]     block until the URL answers
#   service.sh port-free <port>                fail if something already listens there
#
# Pid and log files live in $RUN_DIR (default: ./.run).
set -euo pipefail

RUN_DIR="${RUN_DIR:-.run}"
STOP_TIMEOUT="${STOP_TIMEOUT:-30}"

die() { echo "service.sh: $*" >&2; exit 1; }
pidfile() { echo "$RUN_DIR/$1.pid"; }
logfile() { echo "$RUN_DIR/$1.log"; }

is_running() {
  local pf pid pgid; pf="$(pidfile "$1")"
  [[ -f "$pf" ]] || return 1
  pid="$(cat "$pf")"
  kill -0 "$pid" 2>/dev/null || return 1
  # Guard against a recycled pid: our leader is always its own process-group leader.
  pgid="$(ps -o pgid= -p "$pid" 2>/dev/null | tr -d ' ')"
  [[ "$pgid" == "$pid" ]]
}

group_alive() { kill -0 -- "-$1" 2>/dev/null; }

cmd_start() {
  local name="${1:?name required}"; shift
  [[ "${1:-}" == "--" ]] && shift
  [[ $# -gt 0 ]] || die "start: no command given for $name"
  mkdir -p "$RUN_DIR"
  if is_running "$name"; then
    echo "$name is already running (pid $(cat "$(pidfile "$name")"))"
    return 0
  fi
  local log; log="$(logfile "$name")"
  echo "---- $(date '+%Y-%m-%d %H:%M:%S') starting: $* ----" >>"$log"
  # `set -m` gives the background job its own process group, so `stop` can
  # signal the whole tree (uv -> python -> webserver/daemon children).
  set -m
  nohup "$@" </dev/null >>"$log" 2>&1 &
  local pid=$!
  set +m
  echo "$pid" >"$(pidfile "$name")"
  sleep 2
  if ! kill -0 "$pid" 2>/dev/null; then
    rm -f "$(pidfile "$name")"
    echo "$name exited immediately. Last log lines:" >&2
    tail -n 30 "$log" >&2
    return 1
  fi
  echo "$name started (pid $pid, log: $log)"
}

cmd_stop() {
  local name="${1:?name required}" pf pid
  pf="$(pidfile "$name")"
  pid="$(cat "$pf" 2>/dev/null || true)"
  # Stop if the leader is alive OR its group still has members (leader died first).
  if [[ -z "$pid" ]] || { ! is_running "$name" && ! group_alive "$pid"; }; then
    rm -f "$pf"
    echo "$name is not running"
    return 0
  fi
  kill -TERM -- "-$pid" 2>/dev/null || true
  # Wait for the whole process group, not just the leader: children (webservers,
  # daemons) may outlive it and still hold ports or the DuckDB lock.
  for _ in $(seq 1 "$STOP_TIMEOUT"); do
    group_alive "$pid" || { rm -f "$pf"; echo "$name stopped"; return 0; }
    sleep 1
  done
  echo "$name did not stop after ${STOP_TIMEOUT}s; sending SIGKILL" >&2
  kill -KILL -- "-$pid" 2>/dev/null || true
  rm -f "$pf"
}

cmd_status() {
  local name="${1:?name required}"
  if is_running "$name"; then echo "$name: running (pid $(cat "$(pidfile "$name")"))"; else echo "$name: stopped"; fi
}

cmd_wait_http() {
  local url="${1:?url required}" timeout="${2:-120}"
  for _ in $(seq 1 "$timeout"); do
    curl -fsS -o /dev/null "$url" 2>/dev/null && return 0
    sleep 1
  done
  die "timed out after ${timeout}s waiting for $url"
}

cmd_port_free() {
  local port="${1:?port required}" owner
  owner="$( (lsof -nP -iTCP:"$port" -sTCP:LISTEN 2>/dev/null || true) | awk 'NR==2 {print $1 " (pid " $2 ")"}')"
  [[ -z "$owner" ]] || die "port $port is already in use by $owner. Stop it, or pick another port (see the Taskfile's PORT var)."
}

case "${1:-}" in
  start) shift; cmd_start "$@" ;;
  stop) shift; cmd_stop "$@" ;;
  status) shift; cmd_status "$@" ;;
  wait-http) shift; cmd_wait_http "$@" ;;
  port-free) shift; cmd_port_free "$@" ;;
  *) die "usage: service.sh {start|stop|status|wait-http|port-free} ..." ;;
esac
