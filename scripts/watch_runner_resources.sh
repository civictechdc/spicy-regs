#!/usr/bin/env bash
# Sample the runner's disk and memory while a long job runs, and stop the job
# cleanly before the runner itself runs dry.
#
# When a GitHub-hosted runner runs out of disk or RAM, GitHub reports only "The
# hosted runner lost communication with the server" and drops the step's log, so
# a failure leaves no trace of which one ran out (runs 46192243625, 46312891785,
# 48410706083). This watcher writes a sample every interval to a log file that a
# later `if: always()` step prints and uploads. If free disk or available memory
# falls under its floor, it logs why and sends SIGTERM to the watched process, so
# the step fails as an ordinary error, the runner survives, and the log is kept.
#
# Usage: watch_runner_resources.sh <log-file> <pkill-pattern>
# Env:   WATCH_INTERVAL_SECONDS (default 30)
#        WATCH_MIN_DISK_MB      (default 2048, free space on the root disk)
#        WATCH_MIN_MEM_MB       (default 512, MemAvailable)
set -u

log_file="${1:?usage: watch_runner_resources.sh <log-file> <pkill-pattern>}"
pattern="${2:?usage: watch_runner_resources.sh <log-file> <pkill-pattern>}"
interval="${WATCH_INTERVAL_SECONDS:-30}"
min_disk_mb="${WATCH_MIN_DISK_MB:-2048}"
min_mem_mb="${WATCH_MIN_MEM_MB:-512}"

stopped=0
while true; do
  now="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  disk_free_mb="$(df -Pm / | awk 'NR==2 {print $4}')"
  disk_used_pct="$(df -P / | awk 'NR==2 {print $5}')"
  mem_avail_mb="$(awk '/^MemAvailable:/ {print int($2/1024)}' /proc/meminfo)"
  swap_used_mb="$(awk '/^SwapTotal:/ {t=$2} /^SwapFree:/ {f=$2} END {print int((t-f)/1024)}' /proc/meminfo)"
  tmp_mb="$(du -sm "${TMPDIR:-/tmp}" 2>/dev/null | awk '{print $1}')"
  top_rss="$(ps -eo rss=,comm= --sort=-rss | head -3 | awk '{printf "%s:%dMB ", $2, $1/1024}')"
  echo "$now disk_free=${disk_free_mb}MB disk_used=${disk_used_pct} mem_avail=${mem_avail_mb}MB swap_used=${swap_used_mb}MB tmp=${tmp_mb:-?}MB top=[${top_rss% }]" >> "$log_file"

  if [ "$stopped" -eq 0 ]; then
    reason=""
    if [ "$disk_free_mb" -lt "$min_disk_mb" ]; then
      reason="free disk ${disk_free_mb}MB is under ${min_disk_mb}MB"
    elif [ "$mem_avail_mb" -lt "$min_mem_mb" ]; then
      reason="available memory ${mem_avail_mb}MB is under ${min_mem_mb}MB"
    fi
    if [ -n "$reason" ]; then
      echo "$now WATCHDOG: $reason; stopping '$pattern' so the runner keeps its log" >> "$log_file"
      echo "::error::Runner resources ran low: $reason. Stopped the job before the runner died; see the resource log."
      # The watcher's own command line holds the pattern too, so skip it.
      for pid in $(pgrep -f "$pattern"); do
        cmd="$(tr '\0' ' ' < "/proc/$pid/cmdline" 2>/dev/null)"
        case "$cmd" in
          *watch_runner_resources*) ;;
          *) kill -TERM "$pid" 2>/dev/null || true ;;
        esac
      done
      stopped=1
    fi
  fi
  sleep "$interval"
done
