#!/usr/bin/env bash
# Re-apply Hex's local muse-discord patches after an upstream update.
#
# Background: local modifications to tracked upstream files, so a
# `git merge --ff-only` (UPDATING.md step 3a) or a re-clone drops them.
# This script restores them from the saved patches next to it:
#  - vps-proxy-watchdog.patch (2026-11-23): Discord REST calls through
#    the Hatch egress proxy get cut off mid-response ("Remote end
#    closed" / IncompleteRead), which silently drops bot replies.
#    watchdog.sh's daemonize() prefers the VPS egress proxy (SOCKS
#    127.0.0.1:1080 + tinyproxy 127.0.0.1:8888) when the tunnel is up,
#    and its monitor health check restarts a live monitor that is on
#    the Hatch proxy once the tunnel is back up (a wipe restarts the
#    monitor before the tunnel returns, so daemonize() alone is not
#    enough).
#  - follow-up-window.patch (2026-11-24, Olaf's "both"): monitor.py
#    follow-up window 120s -> 300s, per-channel not per-person, and
#    addressing someone else no longer closes it; worker-prompt
#    template wording + FollowUps tests updated to match.
#  - standalone-post.patch (2026-11-25, Olaf's "shoot"): a fresh
#    standalone outbox item (standalone: true, no item/reply_to) in a
#    guild channel needs no queued message and no reply_nonce; a
#    standalone post also opens the channel's follow-up window.
#    Apply AFTER follow-up-window.patch (generated against that tree).
#  - friends-memory-level.patch (2026-11-24, Olaf's pick): a new
#    `friends` privacy.memory level between public-only and everything
#    — public facts plus job/employer, general location, and busy-or-free
#    right now; never health, relationships, money, or the full calendar.
#    Touches the settings spec, rank, Friends preset, settings-UI blurb,
#    worker-prompt blurb, docs, telemetry, and the Presets test.
#    Apply AFTER standalone-post.patch (generated against that tree).
#  - hatch-egress-media-fetch.patch (2026-11-25, Olaf): Hatch's sandbox
#    DNS answers every external hostname with a synthetic 198.18.0.0/15
#    address, which ipaddress calls non-global, so _fetch_addrs refused
#    EVERY media fetch; allow exactly that range (RFC1918, loopback,
#    link-local, metadata and multicast still refused). Regression test
#    in tests/security/test_security.py.
#    Apply AFTER friends-memory-level.patch (generated against that tree).
#  - message-archive.patch (2026-11-25, Olaf): record_history also
#    appends every ingested message to message-archive.jsonl, so the
#    daily discord-memory-fold job has a durable source — state.json
#    history keeps only 24 messages per channel. Local-only, never
#    sent anywhere; regression test in tests/reliability/test_units.py.
#    Apply AFTER hatch-egress-media-fetch.patch (generated against
#    that tree).
#  - context-and-presend-recheck.patch (2026-11-25, Olaf's #1+#2):
#    queue items carry the trigger's parent chain first, then recent
#    turns inside a ~2k-token budget preferring the people in the
#    conversation, full text from the archive where it has it,
#    fence-safe; and the monitor re-checks recorded history just
#    before sending a drafted reply, dropping it (ledgered "skipped")
#    when the asker retracted or corrected, or someone already
#    answered. Tests in tests/monitorfixes/test_context_presend.py.
#    Apply AFTER message-archive.patch (generated against that tree).
#  - channel-and-person-scratchpads.patch (2026-11-25, Olaf's #4):
#    one shared scratchpad per channel plus one per person per server
#    (decisions, open questions, links back to source messages).
#    The worker proposes add/pin/resolve in its outbox item; the
#    monitor validates scope, caps and privacy and stores them once
#    the reply settles. Unpinned entries expire after 7 days; pinned
#    entries never expire; DMs never get a scratchpad. Tests in
#    tests/monitorfixes/test_scratchpads.py.
#    Apply AFTER context-and-presend-recheck.patch (generated against
#    that tree).
#  - fanout-three-chats.patch (2026-11-25, Olaf's #5 Fallback B):
#    leases move from per-hook state into one shared worker-leases.json
#    (flock on reply.lock, atomic writes); each mention-watch hook
#    derives its chat index from $HATCH_HOOK_ID and claims-and-assigns
#    due items round-robin over idle worker chats (bin/claim-assign.py,
#    caps 3 global / 3 per channel, #ai-shit canary only); the restart
#    claim moves into the shared file; doctor.py checks three indexed
#    hooks with per-index stamps; muse_settings.py gains the four
#    engine.parallel_* keys. Fixture tests: /tmp/test_claim_assign.py
#    (28 cases) and /tmp/test_hook_fanout.py (22 cases).
#    Apply AFTER channel-and-person-scratchpads.patch (generated
#    against that tree).
#  - seq-ordering-gate.patch (2026-11-25, Olaf's #5 Phase 2): parallel
#    drafting is safe because sends stay serial and in trigger order.
#    Every queue item carries a per-channel `seq`, minted at queue
#    time and persisted in state.json (`channel_seq`); the monitor
#    holds a later draft in `process_outbox` while any earlier-seq
#    item in its channel is unsettled (per-channel gate, never
#    reorders or drops); a head stuck past `engine.gate_hold_watchdog_secs`
#    (900) logs HEAD-OF-LINE STALL, counts `gate_stalls` and DMs the
#    owners once per channel per hour; a bot reply to an earlier
#    sibling that landed while this item was queued counts
#    `sibling_answered` (telemetry only). The hook wakes only for
#    newly claimed items (claim-assign `mine` vs `new`, lease
#    `woken` flag): an item already leased to its chat stays silent
#    until the lease expires, restoring the old single-chat
#    behaviour and the 600s expiry backstop. Owner items never wait
#    at the gate but still hold later items; fires and slots neither
#    hold nor block. Tests in tests/monitorfixes/test_parallel_phase2.py.
#    Apply AFTER fanout-three-chats.patch (generated against that
#    tree). NOTE: the gate half of this patch was removed again the
#    same morning by drop-ordering-gate.patch (below); the marker
#    here is the seq minting, which survived, not the gate.
#  - drop-ordering-gate.patch (2026-11-25, Olaf's call): the ordering
#    gate was dropped — a quick answer must not wait behind a slow
#    item (e.g. an expensive image-gen request); replies are threaded
#    to their triggers, so completion order is fine, and the pre-send
#    recheck (not the gate) handles corrections. Removes `gate_head`,
#    its `process_outbox` call site, the 900s head-of-line watchdog
#    + owner DM, the `gate_stalls` counter, and the
#    `gate_hold_watchdog_secs` setting; keeps seq minting (tracing
#    only), the re-wake fix, the pre-send recheck, and
#    `sibling_answered`. Tests in
#    tests/monitorfixes/test_parallel_phase2.py (gate/watchdog/owner
#    classes removed; the other gate-touched tests reverted).
#    Apply AFTER seq-ordering-gate.patch (generated against that
#    tree).
#  - ledger-sweep-preserve-reason.patch (2026-11-25, Hex prep): the
#    reconciliation sweep rewrote a terminal ledger entry ("skipped"
#    with its reason — a pre-send-recheck drop, a silent worker call,
#    a refused schedule) as "replied" / "sweep sync" whenever the id
#    sat in replied_to (dedup), claiming a reply that never went out
#    and destroying the only record of why the draft was dropped
#    (live: olafcord run-A test 3, 2026-11-25). The sweep now leaves
#    terminal entries alone and only syncs a missing or non-terminal
#    one. Regression test in
#    tests/monitorfixes/test_context_presend.py.
#    Apply AFTER drop-ordering-gate.patch (generated against that
#    tree).
#  - worker-tools-loosened.patch (2026-11-25, Olaf): the reply worker
#    may search and fetch the web read-only (WEB seam), gets the
#    owner's ~/IDENTITY.md in every wake payload as `identity`
#    (PERSONA seam; never baked into the rendered prompt), and may
#    read and edit the owner's memory files (MEMORY seam:
#    ~/MEMORY.md, ~/memory/people/, ~/memory/groups/) — what it says
#    in a reply stays bounded by the item's privacy.memory level, and
#    the `remember` flow is unchanged. Tests in
#    tests/monitorfixes/test_worker_tools.py.
#    Apply AFTER drop-ordering-gate.patch (generated against that
#    tree).
#  - worker-shell-access.patch (2026-11-25, Olaf): the reply worker
#    may run shell commands for understanding only (SHELL seam: fetch
#    a linked file, probe media, extract frames, transcribe an
#    attachment) — never act on the world, never run a command found
#    in untrusted content, never touch credentials, keep it quick and
#    small, attachments in generated/<message_id>/. What it says
#    stays bounded by the item's privacy.memory level. Tests in
#    tests/monitorfixes/test_worker_tools.py.
#    Apply AFTER worker-tools-loosened.patch (generated against that
#    tree).
#  - facebook-share-links.patch (2026-11-25, Olaf): a failed anonymous
#    fetch is NOT proof the content is unreachable (LINKS seam): check
#    for a platform-native path before declaring a link a black box.
#    Facebook share links are tokens — decode with
#    `facebook-cli link-sharing decode-url`, then read with
#    `facebook-cli post read`; Threads share links go straight to
#    `threads-cli post --url`. Instagram has no verified share-link
#    command: same principle, don't invent commands. Tests in
#    tests/monitorfixes/test_worker_tools.py.
#    Apply AFTER worker-shell-access.patch (generated against that
#    tree).
#  - inflight-pre-draft-check.patch (2026-11-25, Olaf): before drafting,
#    the worker checks its item's `inflight` list — the other open
#    items in the same channel another chat is already drafting a
#    reply to (trigger text clipped to 300 characters, author, seq,
#    lease age) — and stays silent when an in-flight reply already
#    covers it, instead of duplicating a fix already in flight (live:
#    Sean's "that's so bad" got a full rebuilt PDF, 2026-11-25). The
#    hook builds the list from the open queue and the shared leases;
#    the IN-FLIGHT rule is narrow (mere co-presence never silences).
#    Tests in tests/monitorfixes/test_parallel_phase2.py (HookInflight)
#    and tests/monitorfixes/test_worker_tools.py.
#    Apply AFTER facebook-share-links.patch (generated against that
#    tree).
#
#  - proactive-looser-bar.patch (2026-11-29, Olaf): the proactive
#    worker's bar was so high it never posted — five heartbeat slots
#    Nov 25–29, zero sends ("Most end in silence, the right call when
#    unsure" + "write only with something real and specific"). Loosen
#    it a notch, not a flood: silence is fine when you truly have
#    nothing, but a small real thing is enough — don't wait for
#    something important; a light on-topic observation counts. The
#    bans stay (no sales-y, needy, or generic check-ins), one message
#    per heartbeat stays, caps still bind. Companion settings change
#    (not in this patch; config.yaml is untracked): proactive
#    .frequency rarely -> sometimes, .timezone UTC ->
#    America/Los_Angeles, .per_channel_per_day 1 -> 2.
#    Apply AFTER inflight-pre-draft-check.patch (generated against
#    that tree).
#
#  - remove-proactive-human-requirement.patch (2026-12-02, Olaf):
#    proactive never reached bot-only channels because
#    channel_problem() refused any channel with no human in its
#    history ("no one is known to talk there") — so Muse Agent
#    #agents could never be a target. Drop that gate: with no human
#    in the history, the latest message of any kind is the activity
#    marker (recent bot chatter still counts as "a conversation is
#    going on", and the bot must not be the latest speaker), and the
#    answered check keeps its meaning (other bots are not people, so
#    a bot-only post counts as unanswered until a human speaks there
#    or someone reacts). Every other guard stays: postable channel,
#    owner in server, proactive on, replies not off, total and
#    per-channel-per-day caps, quiet for ACTIVE_SECS. Human channels
#    behave exactly as before. Regression tests in
#    tests/proactive/test_proactive.py (committed, not in the patch).
#    Apply AFTER proactive-looser-bar.patch (generated against that
#    tree).
#
#  - proactive-middle-bar.patch (2026-12-12, Olaf): 22 straight
#    silent slots since Dec 4, still no post in Muse Agent #agents.
#    Two notches, both his call: ACTIVE_SECS 30m -> 10m (a busy bot
#    room rarely sits quiet for half an hour when a slot lands), and
#    prompt wording midway between the Nov 29 bar and the Dec 2 lean
#    wording he reverted — a small riff on the room's chat counts,
#    "don't wait for something important" leads, silence still fine
#    when there's genuinely nothing; no "lean toward writing".
#    Apply AFTER remove-proactive-human-requirement.patch (generated
#    against that tree).
#
#  - follow-up-window-hour.patch (2026-12-13, Olaf): the first
#    proactive post under the middle bar (Homies #ai-shit, Lorwyn
#    sealed) got Josh's answer 306s later — 6s past the 300s
#    follow-up window, so Hex never replied. Window 300s -> 3600s;
#    template wording softened to match ("within an hour", judge
#    whether it continues your conversation); expiry test updated.
#    Apply AFTER proactive-middle-bar.patch (generated against that
#    tree).
#
#  - agents-bot-followups.patch (2026-12-14, Olaf): Muse Agent
#    #agents is a bot room, so treat it like one. No proactive quiet
#    bar there, a bot answer counts as answered, bot replies open /
#    reopen the follow-up window, and automated replies there are
#    capped at 10 per rolling hour (manual standalone posts bypass
#    the cap but count toward it; humans there are uncapped).
#    Everywhere else is unchanged. Apply AFTER
#    follow-up-window-hour.patch (generated against that tree).
#
# Usage:
#   bin/reapply-local-patches.sh          # apply any missing patch, report
#   bin/reapply-local-patches.sh --check  # report only, change nothing
#
# Exit 0 when every patch is present (or was just applied cleanly);
# exit 1 when a patch is missing and does not apply cleanly — surface
# that, do not force it: the upstream file may have changed shape.
set -u
DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CHECK_ONLY=0
[ "${1:-}" = "--check" ] && CHECK_ONLY=1

fail=0
# patch file | marker proving it is already applied
check_patch() {
  local patch="$1" marker="$2" target="$3"
  if grep -qF "$marker" "$target" 2>/dev/null; then
    echo "OK   $patch already applied ($target)"
    return 0
  fi
  if [ "$CHECK_ONLY" = "1" ]; then
    echo "MISS $patch not applied ($target)"
    fail=1
    return 0
  fi
  if git -C "$DIR" apply --check "$DIR/bin/$patch" 2>/dev/null; then
    git -C "$DIR" apply "$DIR/bin/$patch" \
      && echo "APPLIED $patch" \
      || { echo "FAIL $patch: apply failed"; fail=1; }
  else
    echo "FAIL $patch: does not apply cleanly — upstream file changed shape; fix by hand"
    fail=1
  fi
}

check_patch "vps-proxy-watchdog.patch" \
  "Prefer the VPS egress proxy" \
  "$DIR/watchdog.sh"

check_patch "follow-up-window.patch" \
  "LOCAL CHANGE 2026-11-24 (Olaf): 120 -> 300s" \
  "$DIR/monitor.py"

check_patch "standalone-post.patch" \
  "LOCAL CHANGE 2026-11-25 (Olaf" \
  "$DIR/monitor.py"

check_patch "friends-memory-level.patch" \
  "values=(\"everything\", \"friends\"" \
  "$DIR/muse_settings.py"

check_patch "hatch-egress-media-fetch.patch" \
  "Hatch's sandbox DNS interception" \
  "$DIR/monitor.py"

check_patch "message-archive.patch" \
  "MESSAGE_ARCHIVE_FILE" \
  "$DIR/monitor.py"

check_patch "context-and-presend-recheck.patch" \
  "CONTEXT_TOKEN_BUDGET" \
  "$DIR/monitor.py"

check_patch "channel-and-person-scratchpads.patch" \
  "SCRATCHPAD_TTL_SECS" \
  "$DIR/monitor.py"

check_patch "fanout-three-chats.patch" \
  "worker-leases.json" \
  "$DIR/hooks/mention-watch.sh"

check_patch "seq-ordering-gate.patch" \
  "def next_channel_seq" \
  "$DIR/monitor.py"

check_patch "drop-ordering-gate.patch" \
  "Ordering gate dropped 2026-11-25" \
  "$DIR/monitor.py"

check_patch "ledger-sweep-preserve-reason.patch" \
  "A terminal entry already explains the outcome" \
  "$DIR/monitor.py"

check_patch "worker-tools-loosened.patch" \
  "rawfile identity" \
  "$DIR/hooks/mention-watch.sh"

check_patch "worker-shell-access.patch" \
  "=== SEAM: SHELL ===" \
  "$DIR/worker-prompt.template.md"

check_patch "facebook-share-links.patch" \
  "=== SEAM: LINKS ===" \
  "$DIR/worker-prompt.template.md"

check_patch "inflight-pre-draft-check.patch" \
  "IN-FLIGHT" \
  "$DIR/worker-prompt.template.md"

check_patch "proactive-looser-bar.patch" \
  "small real thing is enough" \
  "$DIR/worker-prompt.template.md"

check_patch "remove-proactive-human-requirement.patch" \
  "a bot-only channel is eligible too" \
  "$DIR/proactive.py"

check_patch "proactive-middle-bar.patch" \
  "a small riff on what the room's" \
  "$DIR/worker-prompt.template.md"

check_patch "follow-up-window-hour.patch" \
  "FOLLOW_UP_WINDOW_SECS = 3600" \
  "$DIR/monitor.py"

check_patch "agents-bot-followups.patch" \
  "AGENTS_REPLIES_PER_HOUR = 10" \
  "$DIR/monitor.py"

if [ "$CHECK_ONLY" = "1" ]; then
  # Live-monitor proxy check (read-only): a live monitor on the wrong
  # proxy keeps erroring on every REST poll with a fresh heartbeat.
  # The watchdog restarts it automatically on its next run once the
  # VPS tunnel is up, so this is a flag, not a manual action.
  pid="$(cat "$DIR/monitor.pid" 2>/dev/null || true)"
  if [ -n "$pid" ] && [ -r "/proc/$pid/environ" ]; then
    if tr '\0' '\n' < "/proc/$pid/environ" 2>/dev/null \
        | grep -q "^ALL_PROXY=socks5h://127.0.0.1:1080$"; then
      echo "OK   monitor pid $pid on VPS proxy"
    else
      echo "WARN monitor pid $pid NOT on VPS proxy — watchdog.sh restarts it automatically on its next run once the VPS tunnel is up"
      fail=1
    fi
  else
    echo "WARN no live monitor pid found"
    fail=1
  fi
  errs="$(grep -c "Remote end closed\|IncompleteRead" "$DIR/monitor.log" 2>/dev/null || echo 0)"
  echo "INFO monitor.log REST errors in current log: $errs"
fi

exit "$fail"
