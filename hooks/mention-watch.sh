#!/usr/bin/env bash
# muse-discord mention watcher (the reply worker's wake hook).
# Polls the queue the monitor writes (zero tokens: no network, no
# secrets of its own) and wakes a worker only for open items that no
# live lease covers:
# - Leases live in one shared file, worker-leases.json (not hook
#   state): three hook installations (this one plus -1 and -2, one per
#   worker chat) poll the same queue, so leases must be shared or the
#   three would triple-hand items. Claim-and-assign runs under flock
#   on reply.lock, so two hooks never claim the same item; each hook
#   wakes only its own share, round-robin over idle chats (idle-skip).
#   A wake carries only items newly claimed in this run, so a
#   message arriving while a worker is busy wakes a second worker
#   for just that message; an item already leased to this chat
#   (its worker is drafting) is never re-woken — the hook stays
#   silent, as the old single-chat hook did ("a worker already
#   holds every open item") — and an item still open after
#   LEASE_SECS (its worker died) is handed out again. Items with
#   a valid outbox entry are never handed out.
# - Capabilities: owner DMs (and fires in them), a heartbeat slot, and
#   an owner's server item holding a command or web watch nonce each
#   wake alone, and only that wake gets their nonces; every item's
#   reply_nonce goes only to the wake holding its lease (PROTOCOL.md).
# - The payload carries the items, the persona text, and the
#   identity text (~/IDENTITY.md), so the worker's happy path is one
#   append per item. Each item also carries `inflight`: the other
#   open items in the same channel with a live lease naming another
#   chat — a worker there is drafting (or about to draft) a reply to
#   them — so the worker can stay silent instead of duplicating a
#   fix already in flight (IN-FLIGHT in the worker prompt).
# - Monitor liveness: when the monitor process is gone (the VM was
#   replaced, say), it starts `watchdog.sh --from-hook` fully detached,
#   with a backoff in the shared lease file (at once, then after 1, 2
#   and 5 minutes, then every 10) and never after a token rejection: the
#   scheduled watchdog run owns that, and everything else.
# It targets Muse's hook runtime ($HATCH_HOOK_RUNTIME; SETUP.md, step 5).
# Other runtimes can poll reply_queue.json themselves (PROTOCOL.md).
set -euo pipefail
# shellcheck source=/dev/null
source "$HATCH_HOOK_RUNTIME"

# The package dir (this hooks/ dir's parent, unless overridden).
PKG_DIR="${MUSE_DISCORD_DIR:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}"
# The package's own Python (bin/install.sh may have made a .venv, and
# marks it .muse-ok once the packages import there).
if [ -x "$PKG_DIR/.venv/bin/python3" ] && [ -e "$PKG_DIR/.venv/.muse-ok" ]; then
    PATH="$PKG_DIR/.venv/bin:$PATH"
fi
# Which worker chat this installation serves: the hook id's suffix
# (-1/-2), or 0 for the original installation (no suffix).
HOOK_INDEX=0
if [[ ${HATCH_HOOK_ID:-} =~ -([0-9]+)$ ]]; then
    HOOK_INDEX="${BASH_REMATCH[1]}"
fi
# Proof for bin/doctor.py that this hook runs (never fails the hook).
touch "$PKG_DIR/.seen-mention-watch-$HOOK_INDEX" 2>/dev/null || true
QUEUE="$PKG_DIR/reply_queue.json"
OUTBOX="$PKG_DIR/reply_outbox.json"
SENDING="$PKG_DIR/reply_outbox.processing.json"
LEASES="$PKG_DIR/worker-leases.json"
LEASE_LOCK="$PKG_DIR/reply.lock"
LEASE_SECS=600
DRY_RUN=0
[ "${HATCH_HOOK_DRY_RUN:-0}" = "1" ] && DRY_RUN=1
printf -v now '%(%s)T' -1

# Engine fan-out config (config.yaml, fresh each run): parallel_workers
# on/off, parallel_channels (canary list, [] = all), parallel_global,
# parallel_per_channel. Defaults are single-chat behaviour, so a config
# without these keys (or an unreadable one) changes nothing.
{
    read -r PAR_ON
    read -r PAR_CHANNELS
    read -r PAR_GLOBAL
    read -r PAR_PER_CHANNEL
} < <(python3 - "$PKG_DIR/config.yaml" 2>/dev/null <<'PY' || printf '0\n[]\n3\n3\n'
import json
import sys

try:
    import yaml

    with open(sys.argv[1]) as f:
        eng = (yaml.safe_load(f) or {}).get("engine") or {}
    if not isinstance(eng, dict):
        eng = {}
    raw = eng.get("parallel_workers", "off")
    on = raw is True or (isinstance(raw, str) and raw.lower() == "on")
    chans = eng.get("parallel_channels") or []
    if not isinstance(chans, list):
        chans = []
    chans = [str(c) for c in chans]
    try:
        glob = int(eng.get("parallel_global", 3))
    except (TypeError, ValueError):
        glob = 3
    try:
        per = int(eng.get("parallel_per_channel", 3))
    except (TypeError, ValueError):
        per = 3
    print(1 if on else 0)
    print(json.dumps(chans, separators=(",", ":")))
    print(max(1, glob))
    print(max(1, per))
except Exception:
    print(0)
    print("[]")
    print(3)
    print(3)
PY
)

# ---- Monitor liveness (zero tokens; see the header) ----
# Alive when monitor.pid names a live monitor.py (read without touching
# its flock: probing the lock could make a monitor that is starting
# right then think another one holds it), else when watchdog.sh's own
# pgrep finds one.
monitor_alive() {
    local pid="" arg1=""
    IFS= read -r pid 2>/dev/null < "$PKG_DIR/monitor.pid" || true
    if [[ $pid =~ ^[0-9]+$ ]] \
        && { IFS= read -r -d '' _ && IFS= read -r -d '' arg1; } \
            2>/dev/null < "/proc/$pid/cmdline" \
        && [[ $arg1 == *monitor.py ]]; then
        return 0
    fi
    pgrep -f '^python3 [m]onitor.py' >/dev/null 2>&1
}

# True after a token rejection: the scheduled watchdog run handles that
# (and alerts), so the hook never retries a refused token on its own.
token_rejected() {
    if tail -c 4096 "$PKG_DIR/monitor.log" 2>/dev/null \
        | grep -q "TOKEN REJECTED"; then
        return 0
    fi
    grep -qs "rejected the token" "$PKG_DIR/watchdog_state.json"
}

# Run watchdog.sh --from-hook fully detached (double fork, new session,
# every inherited descriptor closed, stdio on /dev/null): this script
# returns at once, never waits on it, and a hook-runtime timeout that
# kills this script's process tree cannot take the restart down.
start_watchdog() {
    python3 - "$PKG_DIR" >/dev/null 2>&1 <<'PYEOF'
import os
import sys
d = sys.argv[1]
if os.fork() > 0:
    os._exit(0)
os.setsid()
if os.fork() > 0:
    os._exit(0)
os.chdir(d)
null = os.open(os.devnull, os.O_RDWR)
for fd in (0, 1, 2):
    os.dup2(null, fd)
try:
    fds = [int(x) for x in os.listdir("/proc/self/fd")]
except OSError:
    fds = range(3, 1024)
for fd in fds:
    if fd > 2:
        try:
            os.close(fd)
        except OSError:
            pass
os.execvp("bash", ["bash", os.path.join(d, "watchdog.sh"), "--from-hook"])
PYEOF
}

# ---- Shared leases (worker-leases.json, under flock) ----
# All lease/restart/pointer state lives in this one file, so the three
# hook installations share it. Take the exclusive flock on reply.lock
# (the same lock the monitor and outbox-append take around queue/outbox
# writes); every read-modify-write below happens inside it. The lock
# hold is file operations only, never a network call or a model turn.
# silent/wake exit the script (the runtime's emit ends the run), so a
# silent out of this section releases the lock on process exit.
exec 9>"$LEASE_LOCK"
if ! flock -w 20 9; then
    log "shared lease lock busy" '{}'
    silent "shared lease lock busy" '{}'
fi

# Atomic write of $leases to the shared file (inside the lock).
# Returns 0 on success; on failure the caller logs and goes silent
# (the restart claim, if any, is preserved by the caller's fallback).
write_leases() {
    tmp_leases=$(mktemp "$LEASES.tmp.XXXXXX" 2>/dev/null) || return 1
    printf '%s' "$leases" > "$tmp_leases" \
        && mv -f "$tmp_leases" "$LEASES"
}

# Read the shared file (missing/corrupt -> empty, i.e. today's
# single-chat behaviour with chats [0]). Migrate pre-fan-out
# hook-state leases (chat 0's .woken) in: without this, a deploy
# would re-hand items a worker is already drafting. Idempotent and
# safe to repeat: entries already in the shared map win, and expired
# ones are ignored by the due computation below. All three
# installations' state files are read, so whichever hook runs first
# after the deploy migrates the leases.
leases=$(jq -c 'if type == "object" then . else {} end' "$LEASES" \
    2>/dev/null) || leases='{}'
[ -n "$leases" ] || leases='{}'
leases=$(printf '%s' "$leases" | jq -c '
    . + {chats: (.chats // [0]),
         pointer: (.pointer // 0),
         woken: (.woken // {}),
         last_seen: (.last_seen // {}),
         restart: (.restart // {"next": 0, "fails": 0})}')
STATE_DIR="${HATCH_HOOK_STATE_DIR:-$HOME/hooks/state}"
old_woken='{}'
for f in "$STATE_DIR"/muse-discord-mention-watch*.json; do
    [ -f "$f" ] || continue
    one=$(jq -c '.woken // {} | with_entries(.value =
        {chat: 0, at: (.value | if type == "object" then .at // 0
                       else . // 0 end), woken: true})' "$f" 2>/dev/null) || continue
    old_woken=$(jq -cn --argjson a "$old_woken" --argjson b "$one" \
        '$a + $b')
done
leases=$(printf '%s' "$leases" | jq -c --argjson old "$old_woken" \
    '.woken = ($old + .woken)')

# Monitor liveness, with the restart backoff in the shared file.
restart_json=""
if [ -f "$PKG_DIR/watchdog.sh" ]; then
    rs_next=$(printf '%s' "$leases" | jq -r '.restart.next // 0')
    rs_fails=$(printf '%s' "$leases" | jq -r '.restart.fails // 0')
    [[ $rs_next =~ ^[0-9]+$ ]] || rs_next=0
    [[ $rs_fails =~ ^[0-9]+$ ]] || rs_fails=0
    if monitor_alive; then
        # Up for a whole backoff window: reset the backoff.
        if [ "$rs_next" -gt 0 ] && [ "$now" -ge "$rs_next" ]; then
            restart_json="null"
            log "monitor is running again" '{"attempts":"'"$rs_fails"'"}'
        fi
    elif [ "$now" -ge "$rs_next" ]; then
        if token_rejected; then
            restart_json="{\"next\":$((now + 600)),\"fails\":$rs_fails}"
            log "monitor down after a token rejection; leaving it to the scheduled watchdog run" '{}'
        else
            rs_fails=$((rs_fails + 1))
            case $rs_fails in
                1) wait_secs=60 ;;
                2) wait_secs=120 ;;
                3) wait_secs=300 ;;
                *) wait_secs=600 ;;
            esac
            restart_json="{\"next\":$((now + wait_secs)),\"fails\":$rs_fails}"
            if start_watchdog; then
                log "monitor not running; started watchdog.sh" \
                    '{"attempt":"'"$rs_fails"'","retry_after_secs":"'"$wait_secs"'"}'
            else
                log "monitor not running; could not start watchdog.sh" \
                    '{"attempt":"'"$rs_fails"'"}'
            fi
        fi
    fi
    if [ -n "$restart_json" ]; then
        leases=$(printf '%s' "$leases" | jq -c --argjson r "$restart_json" \
            'if $r == null then del(.restart) else .restart = $r end')
    fi
fi

# Stamp this hook's liveness on every poll run and write the shared
# file back now, inside the lock — so even a queue-empty poll keeps
# the signal fresh. The claim-and-assign idle-skip reads it: a chat
# whose hook has not polled in 600s is dead and gets no new work;
# missing last_seen = alive, so a fresh registration is never
# skipped. Without this write the stamp would only land when the
# hook had items to claim, and a dead chat would look alive forever.
leases=$(printf '%s' "$leases" | jq -c --argjson idx "$HOOK_INDEX" \
    --argjson now "$now" '.last_seen[($idx | tostring)] = $now')
if [ "$DRY_RUN" -eq 0 ] && ! write_leases; then
    log "shared lease file unwritable" '{}'
    # The restart claim above would be lost with the write; chat 0
    # falls back to the old hook-state record so the backoff survives,
    # other chats simply retry next poll.
    if [ "$HOOK_INDEX" -eq 0 ] && [ -n "$restart_json" ]; then
        old_state=$(hook_state_get 2>/dev/null \
            | jq -c 'if type == "object" then . else {} end' \
            2>/dev/null) || old_state='{}'
        printf '%s' "$old_state" | jq -c --argjson r "$restart_json" \
            'if $r == null then del(.restart) else .restart = $r end' \
            | hook_state_set
    fi
    exec 9>&-
    silent "shared lease file unwritable" '{}'
fi

# No queue file yet -> nothing to do
if [ ! -f "$QUEUE" ]; then
    exec 9>&-
    silent "no queue file" '{}'
fi

# The worker's answers so far, read BEFORE the queue: the monitor removes
# an answered item from the queue before it drops the item's outbox
# entry, so this order never sees one without the other. Each is the
# ids it names, the owner-DM nonce and the reply nonce it carries.
answered='[]'
for f in "$OUTBOX" "$SENDING"; do
    [ -f "$f" ] || continue
    ids=$(jq -c '[.[]? | objects | {ids: [(.item, .reply_to) | strings],
        nonce: ([.owner_dm_nonce, (.settings | objects | .nonce)]
            | map(strings) | first),
        reply: ((.reply_nonce | strings) // null)}]' "$f" 2>/dev/null) \
        || ids='[]'
    answered=$(jq -cn --argjson a "$answered" --argjson b "$ids" '$a + $b')
done

# The queue, then the owner-DM nonces (the monitor's private file; see
# the header). In that order: the monitor writes an owner DM's nonce
# before it queues the DM, so every owner DM read here has its nonce
# unless the monitor has yet to mint it (then it waits, below). Read to
# tell a real answer to an owner DM from a forged one; they reach a
# payload only in an owner-DM-only wake.
# An owner's own DM, a reminder or web watch firing in one, or a
# heartbeat slot (kind "proactive"), as jq: prefixed to the filters below
# that hand them out alone and with their nonce.
OWNER_DM='def owner_dm: ((.kind == "dm" or ((.kind == "reminder"
    or .kind == "watch-met") and (.settings.where? // "") == "dm"))
    and (.settings.speaker? // "") == "owner") or .kind == "proactive";'
# An item this hook already woke: a live lease naming this chat,
# stamped when the wake went out. Such an item needs no wake, and
# must not trigger the owner-alone filters below — an owner DM
# mid-draft would otherwise hold every other item for its whole
# draft. An entry with no "woken" flag is pre-fix (the old hook
# woke for every item in `mine` on every poll), so it counts as
# already woken. Needs $w (the lease map), $lease, $now, $my_index.
ALREADY_WOKEN='def already_woken: ((($w[.message_id] | if type ==
    "object" then (.at // 0) else (. // 0) end) + $lease) > $now)
    and (($w[.message_id] | if type == "object" then (.chat // -1)
    else -1 end) == $my_index) and (($w[.message_id] | if type ==
    "object" then (.woken // true) else true end) == true);'
queue=$(jq -c 'if type == "array" then . else [] end' "$QUEUE" \
    2>/dev/null) || queue='[]'
[ -n "$queue" ] || queue='[]'
all_nonces='{}'
if [ -f "$PKG_DIR/owner_dm_nonces.json" ]; then
    all_nonces=$(jq -c 'if type == "object" then . else {} end' \
        "$PKG_DIR/owner_dm_nonces.json" 2>/dev/null) || all_nonces='{}'
    [ -n "$all_nonces" ] || all_nonces='{}'
fi
# A live heartbeat slot's nonce: its own file (never mistaken for an
# owner DM's), used here exactly like one.
if [ -f "$PKG_DIR/proactive_nonce.json" ]; then
    slot_nonce=$(jq -c 'if type == "object" then with_entries(select(
        .value | type == "string")) else {} end' \
        "$PKG_DIR/proactive_nonce.json" 2>/dev/null) || slot_nonce='{}'
    [ -n "$slot_nonce" ] || slot_nonce='{}'
    all_nonces=$(jq -cn --argjson a "$all_nonces" --argjson b "$slot_nonce" \
        '$a + $b')
fi
# The owner-command nonces (the monitor's private owner_items.json,
# written before the item is queued): handed only to an owner-only wake.
# No file at all: a monitor from before it existed (nothing waits).
cmd_nonces='{}'
cmd_file=0
if [ -f "$PKG_DIR/owner_items.json" ]; then
    cmd_file=1
    cmd_nonces=$(jq -c 'if type == "object" then map_values(
        if type == "object" then (.nonce | strings) else strings end)
        else {} end' "$PKG_DIR/owner_items.json" 2>/dev/null) \
        || cmd_nonces='{}'
    [ -n "$cmd_nonces" ] || cmd_nonces='{}'
fi
# Every item's reply_nonce (the monitor's private item_nonces.json,
# written before the item is queued): every outbox item must echo its
# item's, so only the wake holding an item's lease gets it, and only an
# outbox entry carrying it counts as answering the item. No file at
# all: a monitor from before it existed.
reply_nonces='{}'
reply_file=0
if [ -f "$PKG_DIR/item_nonces.json" ]; then
    reply_file=1
    reply_nonces=$(jq -c 'if type == "object" then . else {} end' \
        "$PKG_DIR/item_nonces.json" 2>/dev/null) || reply_nonces='{}'
    [ -n "$reply_nonces" ] || reply_nonces='{}'
fi

# Open items: queued and not answered (a burst may be answered under any
# of its fragments). An item counts as answered only by an entry that
# carries its reply_nonce, and an owner DM only by one that also carries
# its owner-DM nonce: anything else in the outbox naming it is a forgery
# the monitor refuses, and must not keep the item from its own wake.
open=$(printf '%s' "$queue" | jq -c --argjson answered "$answered" \
    --argjson nonces "$all_nonces" --argjson rn "$reply_nonces" \
    "$OWNER_DM"'[.[]? | objects | select(.message_id != null)
    | ($nonces[.message_id | tostring]) as $n
    | (if .kind == "proactive" then null
       else $rn[.message_id | tostring] end) as $r
    | owner_dm as $owner
    | select(([.message_id] + [(.burst_fragments // [])[]? | .message_id])
        as $ids | [$answered[] | select(.ids as $a
            | any($ids[]; . as $i | any($a[]; . == $i)))
          | select(if $n != null then .nonce == $n else ($owner | not)
              end)
          | select($r == null or .reply == $r)] | length == 0)]') \
    || open='[]'
count=$(printf '%s' "$open" | jq 'length')
if [ "$count" -eq 0 ]; then
    exec 9>&-
    silent "queue empty" '{}'
fi

woken=$(printf '%s' "$leases" | jq -c '.woken // {}' 2>/dev/null) \
    || woken='{}'

# Due: open items with no live lease in the shared map, plus items
# whose live lease names this hook's own chat (claimed for me by
# another hook's round, or by a crashed run of mine: pick them up).
due=$(printf '%s' "$open" | jq -c --argjson w "$woken" --argjson now "$now" \
    --argjson lease "$LEASE_SECS" --argjson my_index "$HOOK_INDEX" \
    '[.[] | select(
        ((($w[.message_id] | if type == "object" then (.at // 0)
            else (. // 0) end) + $lease) <= $now)
        or (($w[.message_id] | if type == "object" then (.chat // -1)
            else -1 end) == $my_index))]')
# An owner DM without its nonce yet (the monitor mints one within
# seconds) waits, unleased: a run handed it could not answer it.
nonceless=$(printf '%s' "$due" | jq --argjson nonces "$all_nonces" \
    "$OWNER_DM"'[.[] | select(owner_dm
        and $nonces[.message_id | tostring] == null)] | length')
if [ "$nonceless" -gt 0 ]; then
    log "owner DMs wait for their nonce" '{"items":"'"$nonceless"'"}'
    due=$(printf '%s' "$due" | jq -c --argjson nonces "$all_nonces" \
        "$OWNER_DM"'[.[] | select((owner_dm
            and $nonces[.message_id | tostring] == null) | not)]')
fi
# (A heartbeat slot has no reply_nonce: its slot nonce, above, binds
# it, and only an entry carrying that counts as answering it.)
# Likewise an item whose reply_nonce, or an owner's command whose
# owner_command_nonce, is not written yet: for at most NONCE_WAIT_SECS
# after it was queued (the monitor's upkeep mints a missing one within
# seconds). Past that it is handed out anyway (an owner command without
# owner powers), so a mangled file or an author who is no longer an
# owner never leaves it waiting for good.
NONCE_WAIT_SECS=60
waiting=$(printf '%s' "$due" | jq -c --argjson c "$cmd_nonces" \
    --argjson rn "$reply_nonces" --argjson cf "$cmd_file" \
    --argjson rf "$reply_file" --argjson now "$now" \
    --argjson lim "$NONCE_WAIT_SECS" '[.[] | select(
        ($now - ((.queued_at // 0) | if type == "number" then . else 0
            end)) < $lim
        and (($rf == 1 and .kind != "proactive"
                and $rn[.message_id | tostring] == null)
            or ($cf == 1 and .owner_command == true
                and $c[.message_id | tostring] == null)))
        | .message_id]')
if [ "$waiting" != "[]" ]; then
    log "items wait for their nonce" \
        '{"items":"'"$(printf '%s' "$waiting" | jq 'length')"'"}'
    due=$(printf '%s' "$due" | jq -c --argjson w "$waiting" \
        '[.[] | select(.message_id as $m | $w | index($m) | not)]')
fi
ndue=$(printf '%s' "$due" | jq 'length')
if [ "$ndue" -eq 0 ]; then
    exec 9>&-
    silent "a worker already holds every open item" \
        '{"open":"'"$count"'"}'
fi
# Owner DMs wake alone: a run that handles an owner's DM (which may ask
# to change settings) never also reads a server message or anyone
# else's, so text written by someone else can never share a context
# with an owner's settings request. The rest are handed out on the
# next run, a few seconds later (they keep no lease meanwhile).
# The owner's own messages, a heartbeat slot, and the bot's notices to
# the owners (reminders, watches: they carry text from elsewhere, such as
# a web page's summary) never share a run either: real DMs first, else
# one slot alone, else the notices.
# An item this hook already woke never triggers the alone rule: its
# run is already going (with only that item), so the rest need not
# wait for its draft.
owner_dms=$(printf '%s' "$due" | jq -c --argjson w "$woken" \
    --argjson now "$now" --argjson lease "$LEASE_SECS" \
    --argjson my_index "$HOOK_INDEX" \
    "$OWNER_DM$ALREADY_WOKEN"'[.[] | select(owner_dm
        and (already_woken | not))]
    | if any(.[]; .kind == "dm") then map(select(.kind == "dm"))
      elif any(.[]; .kind == "proactive")
      then map(select(.kind == "proactive"))[:1] else . end')
nowner=$(printf '%s' "$owner_dms" | jq 'length')
if [ "$nowner" -gt 0 ] && [ "$nowner" -lt "$ndue" ]; then
    log "owner DMs wake alone; the rest wait for the next run" \
        '{"owner_dms":"'"$nowner"'","held":"'"$((ndue - nowner))"'"}'
    due=$owner_dms
    ndue=$nowner
fi
# Then, one at a time, an owner's server item: it holds owner powers
# (a command's owner_command_nonce for bin/discord-api.py; cancelling
# anyone's reminders). Each wakes alone, so no other item's text
# (another item's history included, even the same owner's) shares the
# run that holds it. The rest wait for the next run, a few seconds
# later.
ncmd=0
if [ "$nowner" -eq 0 ]; then
    owner_cmds=$(printf '%s' "$due" | jq -c --argjson w "$woken" \
        --argjson now "$now" --argjson lease "$LEASE_SECS" \
        --argjson my_index "$HOOK_INDEX" \
        "$ALREADY_WOKEN"'[.[] | select(
        (.owner_command == true or (.settings.speaker? // "") == "owner")
        and (already_woken | not))][:1]')
    ncmd=$(printf '%s' "$owner_cmds" | jq 'length')
    if [ "$ncmd" -gt 0 ] && [ "$ncmd" -lt "$ndue" ]; then
        log "an owner's item wakes alone; the rest wait for the next run" \
            '{"held":"'"$((ndue - ncmd))"'"}'
    fi
    if [ "$ncmd" -gt 0 ]; then
        due=$owner_cmds
        ndue=$ncmd
    fi
fi
expired=$(printf '%s' "$due" | jq --argjson w "$woken" \
    --argjson now "$now" --argjson lease "$LEASE_SECS" \
    '[.[] | select($w[.message_id] != null and
        ((($w[.message_id] | if type == "object" then (.at // 0)
            else (. // 0) end) + $lease) <= $now))] | length')
if [ "$expired" -gt 0 ]; then
    log "re-waking: item lease expired" '{"items":"'"$expired"'"}'
fi

# Claim-and-assign (bin/claim-assign.py): for each due item, either it
# is already leased to this chat (pick it up) or it is unleased and
# gets round-robin over idle chats, stamped for every assigned item
# including the other chats'. This hook wakes only its newly claimed
# share (`.new`): an item already leased to this chat stays silent —
# a worker is drafting it — until its lease expires.
# The shared file is written back atomically; on a dry run the write
# is skipped, so testing never consumes a lease.
claim_input=$(jq -cn --argjson due "$due" --argjson open "$open" \
    --argjson answered "$answered" --argjson leases "$leases" \
    --argjson queued "$queue" \
    --argjson par_channels "$PAR_CHANNELS" \
    --argjson par_on "$PAR_ON" --argjson par_global "$PAR_GLOBAL" \
    --argjson par_per_channel "$PAR_PER_CHANNEL" \
    --argjson now "$now" --argjson lease "$LEASE_SECS" \
    --argjson my_index "$HOOK_INDEX" \
    '{due: $due,
      open_ids: [$open[] | .message_id | strings],
      open_channels: ([$open[] | {key: (.message_id | tostring),
        value: (.channel_id | tostring)}] | from_entries),
      queued_ids: [$queued[]? | objects | .message_id | strings],
      answered_ids: ([$answered[] | .ids[]? | strings] | unique),
      leases: $leases,
      par_on: ($par_on == 1), par_channels: $par_channels,
      par_global: $par_global, par_per_channel: $par_per_channel,
      now: $now, lease_secs: $lease, my_index: $my_index}')
claim_out=$(printf '%s' "$claim_input" \
    | python3 "$PKG_DIR/bin/claim-assign.py") \
    || { log "claim-and-assign failed" '{}'; exec 9>&-;
         silent "claim failed" '{}'; }
new_leases=$(printf '%s' "$claim_out" | jq -c '.leases')
mine=$(printf '%s' "$claim_out" | jq -c '.mine')
new=$(printf '%s' "$claim_out" | jq -c '.new')
if [ "$DRY_RUN" -eq 0 ]; then
    leases="$new_leases"
    if ! write_leases; then
        log "shared lease file unwritable" '{}'
        # The restart claim above would be lost with the write; chat 0
        # falls back to the old hook-state record so the backoff
        # survives, other chats simply retry next poll.
        if [ "$HOOK_INDEX" -eq 0 ] && [ -n "$restart_json" ]; then
            old_state=$(hook_state_get 2>/dev/null \
                | jq -c 'if type == "object" then . else {} end' \
                2>/dev/null) || old_state='{}'
            printf '%s' "$old_state" | jq -c --argjson r "$restart_json" \
                'if $r == null then del(.restart) else .restart = $r end' \
                | hook_state_set
        fi
        exec 9>&-
        silent "shared lease file unwritable" '{}'
    fi
fi
exec 9>&-

# This hook's newly claimed share only. Empty when every due item
# went to the other chats (they pick theirs up on their next poll),
# or when a worker already holds every open item for this chat:
# re-waking it would draft a duplicate, so the hook stays silent
# until the lease expires and the item is handed out again.
due="$new"
ndue=$(printf '%s' "$due" | jq 'length')
if [ "$ndue" -eq 0 ]; then
    nmine=$(printf '%s' "$mine" | jq 'length')
    if [ "$nmine" -gt 0 ]; then
        silent "a worker already holds every open item" \
            '{"open":"'"$count"'"}'
    else
        silent "items assigned to other chats" '{}'
    fi
fi
# A wake of owner DMs only carries each item's owner_dm_nonce (the
# capability every outbox item for an owner DM must echo; PROTOCOL.md).
# The monitor keeps the nonces out of the queue file, in a private file
# only this hook reads, so a worker woken for anything else never sees
# one.
nowner=$(printf '%s' "$due" | jq -c "$OWNER_DM"'[.[] | select(owner_dm)] | length')
ncmd=$(printf '%s' "$due" | jq -c '[.[] | select(
    .owner_command == true or (.settings.speaker? // "") == "owner")] | length')
nonces='{}'
if [ "$nowner" -gt 0 ] && [ "$nowner" -eq "$ndue" ]; then
    nonces=$all_nonces
fi
# Each owner command's owner_command_nonce, only in a wake that holds
# nothing but owner items (owner DMs, or that one item).
cmds='{}'
if [ "$nowner" -eq "$ndue" ] || [ "$ncmd" -eq "$ndue" ]; then
    cmds=$cmd_nonces
fi

# The persona text (persona in config.yaml, old layout persona.file,
# relative to the package dir; default persona.md), so the worker need
# not read it. null when unreadable: the worker then reads the file
# itself.
CONFIG="${MUSE_DISCORD_CONFIG:-$PKG_DIR/config.yaml}"
persona_file=$(python3 - "$CONFIG" "$PKG_DIR" 2>/dev/null <<'PY'
import os
import sys
try:
    import yaml
    with open(sys.argv[1]) as f:
        name = (yaml.safe_load(f) or {}).get("persona")
    if isinstance(name, dict):
        name = name.get("file")
    if not isinstance(name, str):
        name = None
except Exception:
    name = None
print(os.path.join(sys.argv[2], os.path.expanduser(name or "persona.md")))
PY
) || persona_file="$PKG_DIR/persona.md"

# Your owner's character (~/IDENTITY.md), so the worker need not
# guess who it is. null when unreadable: the worker then reads the
# file itself.
identity_file="$HOME/IDENTITY.md"

# Usage counts (telemetry.py): one line per wake, carrying this hook's
# chat index, once a monitor that keeps them (telemetry.json) has run;
# it counts and removes the file.
[ -e "$PKG_DIR/telemetry.json" ] \
    && { echo "$HOOK_INDEX" >> "$PKG_DIR/telemetry.wakes"; } 2>/dev/null || true

if [ -r "$persona_file" ]; then
    persona_args=(--rawfile persona "$persona_file")
else
    persona_args=(--argjson persona null)
fi
if [ -r "$identity_file" ]; then
    identity_args=(--rawfile identity "$identity_file")
else
    identity_args=(--argjson identity null)
fi

# In-flight items, per wake item: the other open items in the same
# channel with a live lease naming another chat — a worker there is
# drafting (or about to draft) a reply to them. The worker compares
# its own item against this list before drafting (IN-FLIGHT in the
# worker prompt) and stays silent when an in-flight reply already
# covers it. Same channel only; cross-channel in-flight is out of
# scope. Items in this wake need no listing (their leases name this
# chat, so the chat filter drops them, and the worker already sees
# them as `items`); settled items are already out of `open`, and
# expired leases are excluded. Trigger text is clipped to 300
# characters, like the history clips; `lease_age_secs` is context
# (a fresh draft is seconds old), not a decision input — an expired
# lease's item is re-handed and answered on its own, so a covered
# item stays silent either way.
inflight=$(printf '%s' "$due" | jq -c --argjson open "$open" \
    --argjson w "$(printf '%s' "$new_leases" | jq -c '.woken // {}')" \
    --argjson now "$now" --argjson lease "$LEASE_SECS" \
    --argjson my_index "$HOOK_INDEX" \
    '([.[] | . as $item | {key: (.message_id | tostring),
        value: [$open[] | objects
            | select(.message_id != $item.message_id)
            | select((.channel_id | tostring)
                == ($item.channel_id | tostring))
            | ($w[.message_id | tostring]) as $e
            | select($e != null)
            | (($e | if type == "object" then (.at // 0)
                else (. // 0) end)) as $at
            | select(($at + $lease) > $now)
            | select((($e | if type == "object" then (.chat // -1)
                else -1 end)) != $my_index)
            | {message_id, seq, author,
               text: ((.content // "") | .[0:300]),
               lease_age_secs: ($now - $at)}]}]
     | from_entries)')

payload=$(printf '%s' "$due" | jq -c "${persona_args[@]}" "${identity_args[@]}" --argjson nonces "$nonces" --argjson cmds "$cmds" --argjson rn "$reply_nonces" --argjson inflight "$inflight" '{count: length, persona: $persona, identity: $identity, items: [.[] | {message_id, seq, channel_id, channel_name, kind, author, author_id, content, media, documents, unviewable, history, may_generate, owner_command, reply_to, burst, burst_fragments, from_bot, bot_turns, participants, follow_up, settings, watches, reminder, proactive} + {inflight: ($inflight[.message_id | tostring] // [])} + (if $nonces[.message_id] then {owner_dm_nonce: $nonces[.message_id]} else {} end) + (if .owner_command == true and $cmds[.message_id] then {owner_command_nonce: $cmds[.message_id]} else {} end) + (if $rn[.message_id] then {reply_nonce: $rn[.message_id]} else {} end)]}')
wake "muse-discord mentions pending" "$payload"
