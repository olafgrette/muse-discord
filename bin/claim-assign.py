#!/usr/bin/env python3
"""Claim-and-assign for muse-discord's Fallback B fan-out.

Reads one JSON object on stdin and prints one JSON object on stdout:
{"leases": <new worker-leases.json>, "mine": [<queue items assigned
to this hook's chat>]}.

Input:
  due: narrowed due items (full queue objects, queue order)
  open_ids: message_ids of open items
  queued_ids: message_ids of everything in the queue file
  answered_ids: ids with a valid outbox entry (incl. burst fragments)
  open_channels: {message_id: channel_id} for open items
  leases: current worker-leases.json content (normalized)
  par_on: bool, par_channels: [channel ids] ([] = all),
  par_global: int, par_per_channel: int
  my_index: this hook's chat index
  now: epoch seconds, lease_secs: int

Rules (DESIGN-phase2-parallel.md §B.3/§B.4/§B.7):
- An item is already mine when a live lease names my chat. Two
  cases, kept apart by the "woken" flag stamped when this chat
  actually woke it:
  * woken already: a worker is drafting (or died — the lease still
    expires 600s after the wake, then the item is re-claimed).
    Stay silent and do NOT refresh the lease: refreshing on every
    poll would extend it forever and defeat the expiry backstop.
    An entry with no flag is pre-fix: it was woken by the old code,
    which woke for every item in `mine` on every poll.
  * not woken yet: another hook claimed it for this chat and this
    is the first poll since. Wake it now, stamp the flag, and
    refresh "at": the lease covers the draft from the moment the
    worker run was actually launched.
  Output carries both `mine` (every due item assigned to this chat
  this run, woken or not) and `new` (the ones to wake now). The hook
  wakes only for `new`: one wake per newly claimed item, never a
  re-wake for an item already being drafted (the old single-chat
  hook stayed silent with "a worker already holds every open
  item").
- Idle = no live lease on an open item with no outbox entry yet.
- Dead: a chat whose hook has not run in a full lease cycle is dead
  and skipped (a missing last_seen means "never ran", i.e. alive).
  If every chat looks dead, none is (a quiet period ages them all).
  NOTE: this differs from §B.7's literal rule (last_seen updated
  only when an outbox entry appears for a leased item). That rule
  cannot tell an idle chat from a dead one: a chat idle for >600s
  would look dead, never be assigned work, never complete anything,
  and so look dead forever; and after a quiet night every chat would
  look dead at once. Stamping last_seen on every poll run (hook
  liveness) plus on completion avoids both traps. A worker that
  never starts despite its hook running is still bounded by lease
  expiry (600s) plus the §4 watchdog.
- Caps (fan-out only): at most par_per_channel in-flight drafts in
  one channel, par_global overall. Owner items are exempt from the
  caps but still need an idle chat. Items outside parallel_channels
  (the canary list) go to chat 0 only and do not move the pointer.
- When fan-out is off, every due item goes to chat 0 (today's
  batching) and the pointer does not move.
- Leases for items that left the queue are pruned; the chat that
  held one is marked as having completed work (last_seen refresh).
"""
import json
import sys


def live(entry, now, lease_secs):
    return (
        isinstance(entry, dict)
        and isinstance(entry.get("at"), (int, float))
        and (entry["at"] + lease_secs) > now
    )


def chat_of(entry):
    return entry.get("chat", 0) if isinstance(entry, dict) else 0


def is_owner_dm(item):
    kind = item.get("kind")
    settings = item.get("settings") or {}
    if kind == "proactive":
        return True
    if kind == "dm" or (
        kind in ("reminder", "watch-met")
        and (settings.get("where") or "") == "dm"
    ):
        return (settings.get("speaker") or "") == "owner"
    return False


def is_owner_item(item):
    if is_owner_dm(item):
        return True
    settings = item.get("settings") or {}
    return bool(item.get("owner_command")) or (
        settings.get("speaker") or ""
    ) == "owner"


def main():
    d = json.load(sys.stdin)
    due = d.get("due") or []
    open_ids = set(d.get("open_ids") or [])
    queued_ids = set(d.get("queued_ids") or [])
    answered_ids = set(d.get("answered_ids") or [])
    open_ch = d.get("open_channels") or {}
    leases = d.get("leases") or {}
    woken = dict(leases.get("woken") or {})
    chats = leases.get("chats") or [0]
    try:
        chats = [int(c) for c in chats]
    except (TypeError, ValueError):
        chats = [0]
    if not chats:
        chats = [0]
    last_seen = dict(leases.get("last_seen") or {})
    restart = leases.get("restart") or {"next": 0, "fails": 0}
    now = d["now"]
    lease_secs = d["lease_secs"]
    my_index = d["my_index"]
    par_on = bool(d.get("par_on"))
    par_channels = {str(c) for c in (d.get("par_channels") or [])}
    par_global = max(1, int(d.get("par_global") or 3))
    par_per_channel = max(1, int(d.get("par_per_channel") or 3))

    # The pool this run may assign into: the shared chat list, capped
    # by parallel_global; a single chat when fan-out is off.
    pool = chats[:par_global] if par_on else [0]
    if not pool:
        pool = [0]

    # This hook ran now: hook liveness (see the module docstring).
    last_seen[str(my_index)] = now

    # Prune leases for items that left the queue: they settled (sent
    # or dropped), so the chat that held them completed work. Leases
    # for items with an outbox entry also refresh last_seen, but the
    # lease itself is kept while the item is still queued (its outbox
    # entry may be briefly unreadable).
    for mid in list(woken):
        if mid not in queued_ids:
            last_seen[str(chat_of(woken[mid]))] = now
            del woken[mid]
    for mid in answered_ids:
        entry = woken.get(mid)
        if entry is not None:
            last_seen[str(chat_of(entry))] = now

    # Dead chats: hook silent for a full lease cycle. A missing
    # last_seen means the chat never ran (fresh registration): alive.
    # All stale at once (a quiet period) means none is dead.
    stale = {
        c
        for c in pool
        if last_seen.get(str(c)) is not None
        and now - last_seen[str(c)] > lease_secs
    }
    dead = stale if len(stale) < len(pool) else set()

    try:
        pos = pool.index(int(leases.get("pointer") or 0))
    except ValueError:
        pos = 0

    def inflight(channel=None):
        n = 0
        for mid, entry in woken.items():
            if not live(entry, now, lease_secs):
                continue
            if mid not in open_ids or mid in answered_ids:
                continue
            if channel is not None and str(open_ch.get(mid)) != str(channel):
                continue
            n += 1
        return n

    def busy(chat):
        for mid, entry in woken.items():
            if chat_of(entry) != chat or not live(entry, now, lease_secs):
                continue
            if mid in open_ids and mid not in answered_ids:
                return True
        return False

    mine = []  # every due item assigned to this chat this run
    new = []  # the ones to wake now (freshly claimed for this chat)
    for item in due:
        mid = item.get("message_id")
        if not isinstance(mid, str):
            continue
        entry = woken.get(mid)
        if (
            entry is not None
            and live(entry, now, lease_secs)
            and chat_of(entry) == my_index
        ):
            # Already mine. Only wake it when another hook claimed it
            # for me and this is the first poll since; otherwise stay
            # silent and leave the lease alone (see the rules above).
            if entry.get("woken", True):
                mine.append(item)
                continue
            woken[mid] = {"chat": my_index, "at": now, "woken": True}
            mine.append(item)
            new.append(item)
            continue
        if (
            entry is not None
            and live(entry, now, lease_secs)
            and chat_of(entry) != my_index
        ):
            # Leased to another chat: not mine, not due. (The hook's
            # due computation already excludes these; defensive.)
            continue
        channel = item.get("channel_id")
        owner = is_owner_item(item)
        if not par_on:
            target = 0
        elif par_channels and str(channel) not in par_channels and not owner:
            # Outside the canary: chat 0 only, pointer untouched.
            target = 0
        else:
            if not owner:
                if inflight() >= par_global:
                    continue
                if channel is not None and inflight(channel) >= par_per_channel:
                    continue
            target = None
            for k in range(len(pool)):
                cand = pool[(pos + k) % len(pool)]
                if cand in dead or busy(cand):
                    continue
                target = cand
                pos = (pos + k + 1) % len(pool)
                break
            if target is None:
                continue  # all busy/dead: leave unleased, next poll
        woken[mid] = {"chat": target, "at": now,
                      "woken": target == my_index}
        if target == my_index:
            mine.append(item)
            new.append(item)

    out = {
        "leases": {
            "chats": chats,
            "pointer": pool[pos] if pool else 0,
            "woken": {mid: {"chat": ent["chat"], "at": ent["at"],
                            "woken": bool(ent.get("woken", True))}
                      for mid, ent in woken.items()},
            "last_seen": last_seen,
            "restart": restart,
        },
        "mine": mine,
        "new": new,
    }
    print(json.dumps(out, separators=(",", ":")))


if __name__ == "__main__":
    main()
