#!/usr/bin/env bash
# Decides what one workflow run does, from the clock, not from which cron fired.
# usage: decide.sh EVENT INPUT_PHASE NOW_IST(HH:MM:SS) DOW_IST(1=Mon..7=Sun)
# prints: phase=<preflight|day|final|none> and relay=<true|false>
#
# Why (2026-12-08..10): GitHub delayed the 15:13 IST "final" cron by ~14 hours, so it fired at 03:03-05:51 IST the
# NEXT day, ran as a final phase for that new day, created the day's folder, and every day run then skipped as a
# duplicate. Three sessions were lost. Rules now:
#   - a scheduled run before 15:00 IST is a DAY run, at or after 15:00 a FINAL run, whatever cron it came from;
#   - a scheduled run on Saturday or Sunday (IST) does nothing;
#   - a day run before 08:45 IST does not record: it RELAYS (waits, then dispatches a fresh day run at about 09:05),
#     so an early cron can never burn the 6-hour job limit before the market opens or create the day's folder.
set -eu
EVENT=$1; INPUT=$2; NOW=$3; DOW=$4
if [ "$EVENT" = workflow_dispatch ]; then P=$INPUT
elif [ "$DOW" -ge 6 ]; then P=none
elif [ "$NOW" \< "15:00:00" ]; then P=day
else P=final; fi
RELAY=false
if [ "$P" = day ] && [ "$NOW" \< "08:45:00" ]; then RELAY=true; fi
echo "phase=$P"
echo "relay=$RELAY"
