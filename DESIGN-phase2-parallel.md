# Design: Phase 2 — parallel drafting in one channel (feature #5)

Status: **draft, Nov 24, 2026.** No code. Builds on
`PLAN-parallel-workers.md` (baseline: trigger→sent p50 ~64s, p90
~150s, max 312s; drafting dominates — a typical line is ingest 0.0s,
hold 1.7s, worker 22.7s, send 0.5s). Target case, per Olaf Nov 24
23:26 PT: a burst inside a **single channel** (#ai-shit) draining
strictly queue-based.

Headline: **one wake per item** (fan-out in `hooks/mention-watch.sh`),
**a per-channel sequence number minted at queue time**, and **a
send-side ordering gate in `process_outbox`** that holds a later draft
until every earlier item in its channel has settled. Sends stay serial
and in trigger order; only drafting parallelizes. Owner DMs, owner
commands, fires, and slots keep today's behavior.

## 1. How a channel's items get split across workers

**Decision: one wake per item for guild server items
(`kind: "mention"` / `"follow_up"`).** The hook loops over due items
and calls `wake` once per item (subject to the caps in §10), instead
of today's single `wake` carrying the whole batch.

Reasoning: a worker run is one sequential agent run. The worker
prompt (`worker-prompt.template.md`, step 1) already says "One item
at a time (steps 2 and 3, then the next)" and "Append each outbox
item as soon as it is drafted, before the next" — a run handed three
items drafts them one after another. No prompt change can make one
run draft in parallel with itself. The only way to get parallel
drafting is separate runs, and the only way to get separate runs is
separate wakes. Batching N items into one wake *is* the serial path.

What stays batched / alone (unchanged):
- Owner DMs wake alone, one owner's server item (command) wakes
  alone, heartbeat slots wake alone — all as today
  (`hooks/mention-watch.sh`, PROTOCOL.md "Wakes"). These are
  security boundaries (nonces must never share a context), not
  performance choices.
- Reminder/watch fires in guild channels: one wake per fire (they are
  almost always single items anyway; `watch_tick` groups per person
  and place). No change in behavior, just no batching with mentions.
- A wake still carries the full queue item + `history` + `scratchpad`
  + nonces, exactly as today. The payload shape does not change
  except for the addition in §7.

Cost note: one agent run per item instead of one run per burst. A
3-item burst costs 3 runs instead of 1. That is the whole price of
Phase 2, and why the caps in §10 are not optional.

Fallback if the runtime accepts only one `wake` per hook execution
(see §12): one wake per hook poll (5s apart). Still correct — leases
prevent double-hand — just slower fan-out (up to 5s × N to hand out a
burst, vs ~150s p90 drafting; still a large win).

## 2. Per-channel sequence numbers

**Note (2026-11-25):** seqs are still minted exactly as below, but
the gate that consumed them (§3) was dropped the same morning on
Olaf's call (see §B.8). Seqs are tracing only now; the "sort as
earliest" / "block mentions behind it" / "jump the queue" language
below describes the removed gate, not current behavior.

**Mint site:** `enqueue_message` (`monitor.py:6468`), the single
funnel for mentions, DMs, and sweep recoveries. Mint when the queue
item dict is built, just before `queue.append(item)` (`monitor.py:6678`).

**Storage:** two places.
- On the item: `"seq": <int>`, plus `"channel_id"` (already there).
  The queue file is the durable record; `queue_edit` already applies
  appends under `shared_lock()`, and minting happens in the
  single-threaded main loop, so no new lock is needed.
- Counter in `state.json`: `state["channel_seq"][channel_id]` = last
  assigned seq for that channel. `save_state` persists it (atomic
  rename, as today). Counters are per-channel, start at 1, and never
  reset.

**Also mint for fires and slots:** `watch_enqueue`
(`monitor.py:8128`) and the proactive slot path
(`proactive.py:704`) call `queue_edit(add=[...])` directly, bypassing
`enqueue_message`. Give both the same mint via a small shared helper
(`next_channel_seq(state, channel_id)`) called at item-build time in
all three paths. A fire/slot without a seq would sort as earliest in
its channel (§3) and could block mentions behind it — minting
everywhere avoids that class of bug.

**Legacy items (queued before this ships, no `seq`):** sort as
earliest in their channel — treat missing `seq` as 0. They were
queued before every sequenced item, so that is the truthful order,
and they settle within one draft cycle, so the hold is brief.

**Counter loss (state.json lost or corrupted):** on mint, set the
counter to `max(counter, max seq among currently queued items in
that channel)`. This closes the hole where a reset counter would mint
seq 1 for a brand-new item while an older item with seq 5 is still
open (the new item would then look "earlier" and jump the queue).

**Tie-break:** `(seq, message_id)`. Message ids are unique
snowflakes, so the order key is total even if two items ever share a
seq (counter repair racing a crash). Queue-array position is *not*
used: `queue_edit` drops/keeps items, so array positions shift;
seq is stable across rewrites and visible in logs.

**Why not just use `message_id` order?** Snowflakes are
time-ordered, but queue order is *arrival* order at the monitor,
and the two can differ (a late-arriving older message from a gateway
gap, or a sweep recovery). The gate must order by what users
experienced — arrival — so it needs the minted seq. `message_id` is
only the tie-break.

## 3. The ordering gate in `process_outbox`

**DROPPED 2026-11-25 (Olaf's call — see §B.8):** the gate was built,
deployed 06:48 PT, and removed the same morning. Reason: a quick
answer must not wait behind a slow item (e.g. an expensive image-gen
request); replies are threaded to their triggers in Discord, so
completion order is fine, and the pre-send recheck (not the gate)
handles corrections. The seq minting in §2 stays, for tracing only.
What follows describes the removed mechanism, kept as a record.

**Where:** `process_outbox` (`monitor.py:7364`), in the per-item
loop, after the item has passed `_outbox_problem`,
`bind_started`, `owner_dm_gate`, and `own_channel_problem`, and
**immediately before** the `presend_check` call. Placement matters:
- After binding: a refused/forged item must not block the channel,
  and a held/refused item must not consume a gate slot.
- Before `presend_check`: a held draft must not be rechecked every
  pass for no reason, and — critically — the recheck must run against
  the freshest history at the moment the draft is *about* to send,
  not while it is still waiting behind an earlier reply.

**Exact rule.** For outbox item X answering queue item Qx in channel
C with key Kx = `(seq(Qx), message_id(Qx))`, X is **held** when
either holds:
- (a) some queue item Q in channel C, still open in this pass's
  `queue_index` (computed once per pass, `monitor.py:7364` region,
  already available as `index`), has key K < Kx; or
- (b) some outbox/processing item Y earlier in *this pass's* list,
  same channel, answering a queue item with key K < Kx, has not
  settled yet this pass (it went to `remaining`, or is a settings
  item awaiting retry).

Rule (a) alone covers nearly everything, because the queue is the
record of open items. Rule (b) covers the in-pass window: items
settled this pass have their queue entries removed only *after* the
loop (`done_ids` → `_queue_apply(drop=...)` at the end of
`process_outbox`), so the pass-start index still lists them as open.
Maintain an in-pass `settled_qids` set; a queue item in it counts as
unblocked. Without (b), a later draft would wait one extra pass
(~0.25s — the loop re-runs promptly when the outbox is non-empty via
`outbox_waiting`, `monitor.py:9568`) — harmless, but (b) is cheap and
removes the systematic 1-pass lag.

**What "held" means mechanically:** X goes to `remaining` (the same
list retry-waiting items use), with no ledger entry and no settle —
it is not skipped, refused, or rejected. `remaining` is written back
to `reply_outbox.json` ahead of fresh appends at the end of the pass,
so X is reconsidered on the next pass, in its original relative
position. A held item's `_retry` is untouched (the gate is not a
send failure).

**Interaction with the 90s send-retry window:** none. The gate runs
before any send is attempted, so a held item never starts its
`SEND_RETRY_SECS = 90` clock (`monitor.py:6921`) and never consumes
a retry. Conversely, an earlier item whose send keeps failing is
already bounded: `_retry_later` gives up after 90s and settles it
"skipped" (`send failed: ...`), which unblocks the channel. The
retry window is the existing send deadline for a failing head draft;
the gate does not need a second one for that case.

**Exemptions (do not participate in the gate, send in outbox order
as today):**
- Fires (`kind: "reminder"` / `"watch-met"`, `fire is not None`) and
  heartbeat slots: they answer a reminder/slot, not a channel
  message; their ordering relative to mentions was never specified.
- Standalone posts (`standalone: true`, no `item`/`reply_to`): fresh
  posts, not replies. (Same exemption shape as `presend_check`,
  which already skips fires and standalones.)
- `silent` items: they send nothing. They still *settle* (and so
  unblock later items) via the normal `_settle` path — a silent
  earlier item must not hold the channel. Implementation note: the
  gate check sits after the `silent` branch, so silent items never
  reach it; their settle already removes their queue entry.
- Settings items that return `"retry"` from `nl_outbox_item`: they go
  to `remaining` like a held item, and (by rule (b)) keep blocking
  later items in their channel while they retry. Owner DMs are
  low-volume; acceptable. Flagged as a known edge, not a special
  case.

**What counts as "earlier":** queue order per channel, by `(seq,
message_id)` — §2. Burst fragments share their trigger's seq (one
queue item per burst), so a burst is one unit in the order. Threads
are separate channels (`channel_id` differs); DMs are separate
channels. Cross-channel ordering is unspecified, as today.

## 4. Head-of-line blocking

**DROPPED 2026-11-25 with §3:** the watchdog below was the gate's
alert path; it went out with the gate. Stall A (a failing head
draft) is still bounded by the existing 90 s send-retry window;
stall B no longer exists as a concept — without the gate, a slow
head blocks nothing, so there is nothing to watch. The rest of this
section describes the removed mechanism, kept as a record.

Two distinct stalls, with different bounds:

**Stall A — the head has a draft that cannot send.** Bounded by the
existing `SEND_RETRY_SECS = 90`: after 90s of send errors the head
settles "skipped" and the channel unblocks. No new mechanism. (A
head draft failing with 403 or a secret is settled immediately, not
retried — same unblock.)

**Stall B — the head has no draft yet** (worker still drafting,
worker dead, or wake not yet issued). Bounded by lease expiry +
redraft: lease 600s, then the hook re-hands it, then a fresh worker
drafts (p90 ~150s). Worst case ≈ 600 + 150 + send ≈ 750s+ before
the later draft can go out. That is the honest cost of strict order,
and it is the case the plan's sketch ("skip the head after N
seconds") gets wrong: **skipping a live head — a queue item a worker
is actively drafting, or whose draft is merely slow — would lose a
reply the user asked for, violating invariant 7 (no silent drops).
The gate must not skip the head.** Deliberate deviation from the
plan sketch, for that reason.

**What the deadline is, then:** a watchdog, not a skip.
`GATE_HOLD_WATCHDOG_SECS = 900` (600 lease + 150 p90 redraft +
150 margin), measured from when a later draft first reached the
gate while blocked. Track per-item first-held time in
`state["gate_held"][qid]` (monitor-only state, never on the
worker-writable outbox item). On expiry: log `HEAD-OF-LINE STALL`
with channel + head qid + held qids, bump a telemetry counter, and
DM the owners once per channel per hour. Do **not** reorder, do
**not** drop. Exceeding 900s means something is actually broken
(worker runtime down, hook not running, lease stuck) — alerting
beats silently dropping or reordering. The channel unblocks via the
existing mechanisms (lease expiry → re-hand; 90s retry → settle
skipped).

**Held-draft aging:** a draft held at the gate for a long time is
stale (its `history` was frozen at queue time). It still sends when
unblocked — ordering, not freshness, is the gate's job — and the
`presend_check` immediately before send (§3) is the freshness guard
that runs on the freshest history. See §8 for what the recheck does
and does not cover.

## 5. Lease interplay

- **Multiple live workers per channel are now normal.** Leases live
  in hook state (`.woken`: message_id → epoch), `LEASE_SECS = 600`,
  stamped at wake time. The hook's due rule is unchanged: an item is
  due when open and unleased. The only change is fan-out (§1) and
  the caps (§10).
- **Lease expiry mid-draft:** worker slower than 600s loses its
  lease; the hook re-hands the item to a second worker; two drafts
  may result. The second draft cannot double-send: after the first
  sends, the queue item is removed, and the second outbox entry is
  refused by `own_channel_problem` ("answers an item no longer
  open"); `state["replied_to"]` dedup is the second net; identical
  send nonces are the third (`send_nonce` derives from channel +
  reply_to + parts + index, so a repeat within Discord's few-minute
  nonce window returns the already-created message). Measured worker
  p90 is ~150s and max observed 312s against a 600s lease, so expiry
  mid-draft should be rare; keep 600s. Do not add lease renewal —
  the hook cannot renew (it only stamps at wake), and the window
  between "draft appended" and "sent" is covered by the hook's
  existing rule that items with a valid outbox entry are never
  handed out.
- **Re-hand rules (unchanged, restated for the parallel case):** an
  item is re-handed only when it is open, has no outbox entry
  carrying its `reply_nonce`, and has no live lease. A draft
  appended but held at the gate still counts as an outbox entry, so
  its item is never re-handed while the draft waits — the gate hold
  cannot cause a duplicate draft.
- **Race in hook state:** the hook does read-compute-`hook_state_set`
  with no atomic compare-and-swap. If the runtime ever runs two hook
  executions concurrently, two wakes could lease the same item (see
  §12 — this is part of what the pre-build verification must
  answer). If the runtime serializes hook executions, no change is
  needed.

## 6. Typing, follow-up windows, bot-exchange, rate limits, media

**Typing indicators — no change.** `typing_refresh`
(`monitor.py:4978`) publishes sources per queued item and pending
burst, but the typing thread (`_typing_thread_main`, `monitor.py:5002`)
pings per *channel* (`TYPING_EVERY_SECS = 8`, cap
`TYPING_MAX_SECS = 180` per source). Multiple queued items in one
channel already collapse to one "Hex is typing" — Discord shows one
indicator per bot per channel regardless of how many workers are
drafting. `typing_clear(["item:" + qid])` on send drops only that
item's source; other queued items in the channel keep typing, which
is correct. No code change; verify in the load test (§11) that two
concurrent workers do not produce double pings (they cannot — one
bot, one channel, one ping).

**Follow-up windows — no change.** `state["follow_up"][channel_id]`
is a timestamp set at *send* time (`open_follow_up`, `monitor.py:1802`,
called from `process_outbox` after a successful send, and for
standalone posts). Sends stay serial and in order (§3), so the
window opens exactly as today. `follow_up_open` (`monitor.py:1826`)
is evaluated at classify time, unaffected by drafting parallelism.

**Bot-exchange accounting — one small send-time guard.** The
queue-time gate is unchanged: `enqueue_message` (`monitor.py:6497`)
computes `exchange = own_replies_in_run(chan_hist, msg)` from
recorded history and refuses to queue when `exchange >= limit`
(`who.bot_exchange_limit`, default `none`). The race Phase 2 adds:
two bot items queued before either reply lands both compute
`exchange` from the same history and both pass; today the single
worker run sees both items and its `bot_exchange` card
(`{count, limit}` in the payload) lets it wind down, but parallel
runs each see the same count. Add a send-time guard in
`process_outbox` for `from_bot` items: recompute
`own_replies_in_run` from current history plus bot replies already
sent this pass; if at/over the limit, settle "skipped" with reason
`bot exchange limit reached at send time`. Cheap, deterministic, and
it closes the race instead of relying on each worker's judgment.
(The declined #3 — setting the limit to 2 — is orthogonal; the
default stays `none`.)

**Rate limits — no change.** `rate_block` / `rate_record`
(`monitor.py:1484`) run at queue time only, in the single-threaded
main loop, one charge per burst. Parallel drafting does not touch
queueing, so no race is introduced. Owners are never capped or
counted, as today.

**Media — one send-time recheck.** Generation approval is per item
(`state["gen_approved"][message_id]`, `GENERATED_TTL_SECS = 3600`)
and files live in `generated/<message_id>/`, so parallel workers
never share a directory or an approval (`_reply_attachments`,
`monitor.py:7204`; `_gen_item_id` resolves the trigger through
`reply_aliases`, so a reply under a burst fragment cannot claim
another item's files). The race Phase 2 widens: `may_generate` is
granted at queue time from the `media.per_day` counts at that
moment, and the count itself is incremented at *send* time
(`note_media_sent`, `monitor.py:5278`). Two items queued before
either sends can both be granted against the same remaining budget.
Add a send-time recheck in `process_outbox` before
`_reply_attachments`: if every `media.per_day` counter for the
item's scope is now reached, send text-only and ledger the dropped
generation (`media.per_day reached at send time; text sent`). The
reply itself is never dropped for this — only the attachment.
`fit_for_discord` temp files are per-file; no shared-state change
needed. (Media downloads at queue time — `collect_media` in
`enqueue_message` — are main-loop work and unaffected.)

## 7. Worker prompt / protocol changes

**Payload:** one addition per item — `"seq": <int>` (its
per-channel sequence number). Observability only: the worker never
needs seq to draft, and the monitor derives the gate order from the
queue item, not the outbox item. No other payload change. (The hook
already strips `guild_id`, `timestamp`, `queued_at`, and plugin
fields from queue items for the payload — `seq` is allow-listed in,
same as `history_tokens`.)

**Prompt:** one short addition to `worker-prompt.template.md`
(step 1, and a line in the FRESHNESS seam): the worker is drafting
in parallel with other runs in the same channel; the monitor orders
delivery, so the worker drafts its item completely and does not
hedge, wait, or try to coordinate ("Draft as if yours is the only
reply; the monitor sends replies in trigger order"). No other
prompt change: "One item at a time" stays true (one item per wake),
"Append each outbox item as soon as it is drafted" stays true, and
the outbox item shape is unchanged (`item`, `channel_id`,
`reply_nonce`, `reply_to` = last burst fragment, as today).

**What the worker does NOT get:** no sibling drafts, no sibling
content, no "you are seq 3 of 5". Sibling content is unknowable at
draft time (parallel runs) and would be stale the moment it was
written; giving it would invite the worker to coordinate on
information it cannot trust. Cross-talk is handled by the monitor
(ordering + presend recheck), not by the worker.

**PROTOCOL.md updates:** "Wakes" section — fan-out rule (one wake
per guild server item, caps, canary channel list), `seq` in the
queue-item field table and the payload, the gate rule and its
exemptions, the `state["gate_held"]` watchdog. `worker-prompt.md`
must be re-rendered with `--media images,video` (the standing
rendering) when the template changes, at deploy time, not during
design.

## 8. Pre-send recheck interaction

The existing `presend_check` (`monitor.py:7320`) **covers, unchanged:**
- asker retraction / correction after the trigger (asker's own words
  only, via `is_retraction` / `is_correction`);
- a human answering in-channel (a non-bot message with `reply_to`
  in the trigger's burst ids).
It becomes *more* valuable under parallel drafting, because parallel
drafts supersede each other more often — and it runs at the right
moment, immediately before send, after the gate releases the item
(§3), so it sees the freshest recorded history including any
earlier sibling reply that has landed.

It **does not cover** the sibling-bot-answer case: a later draft
whose premise was answered by an *earlier sibling's reply from the
bot itself*. `presend_check` skips bot messages (`h.get("bot") →
continue`), by design — a bot message is not "someone answering
already" in the sense the check means. And the later worker's
`history` was frozen at queue time, before the sibling reply
existed, so it could not have judged it either. Concretely: Q1 "what
time is the meeting" and Q2 "and where is it", drafted in parallel;
the reply to Q1 may answer Q2, and the reply to Q2 may repeat it or
contradict it.

**Recommendation (default): accept the gap, measure it, do not build
a re-draft path in Phase 2.** Reasons: (a) the gate guarantees Q2's
reply lands *after* Q1's, so the channel reads coherently even when
Q2 is redundant — redundancy after the answer is a minor wart, not
a contradiction the reader can see out of order; (b) a deterministic
fix would need semantic judgment ("did R1 answer Q2?"), which the
monitor cannot do and the worker cannot do without R1 in its
context; (c) a re-draft path (drop Q2's draft, keep its queue item,
re-hand with rebuilt history) needs history rebuilt at re-hand time,
which does not exist today (`build_context` runs only in
`enqueue_message`). Instead: add a telemetry counter for sends
where an earlier sibling in the same channel settled "replied"
after this item was queued — if that fires often in the canary, it
is the evidence for a Phase 2b re-draft. The worker prompt's
FRESHNESS guidance still applies to whatever history the worker
*was* given.

**Nov 25, 2026 — Olaf's proposal (from #ai-shit, msg
1575317747141714011):** the draft worker should check whether a
currently in-flight reply will likely cover what it is about to
answer, for cases with two near-identical asks — check-then-stay-
silent instead of drafting a duplicate. Concrete failure: Sean's
"Hahaha, that's so bad" (laughing at the grey-text PDF, not a new
request) got a second full rebuilt PDF, duplicating the fix already
sent to Josh. Status: recorded, not yet implemented — fold the check
into the fan-out rules (worker prompt / this section) when the
re-draft path is next touched.

Note the same-author case is narrower than it looks: same-author
messages within 5s already fold into one queue item (burst
coalescing, `stage_trigger`, `monitor.py:4644`), so two queue items
from one author in a channel are at least ~5s apart (or different
kinds). The #ai-shit case is mostly distinct messages over minutes,
where the sibling-answer overlap is uncommon.

## 9. Failure modes

- **Worker dies mid-draft.** No outbox entry → lease expires at
  600s → hook re-hands. The queue item stays open, ledger still
  "queued" (non-terminal), so the sweep leaves it alone (it skips
  anything in `q_ids`, `outbox_targets`, or `pending_ids` —
  `sweep_mentions`, `monitor.py:9072`). No new handling.
- **Outbox item stuck in `reply_outbox.processing.json`.** Monitor
  crash mid-send → next pass merges the processing file back into
  the pass (`process_outbox` head). If the send actually landed but
  the monitor died before settling, the retry reuses the same
  `send_nonce` (derived at send time from channel + reply_to +
  parts + index, `send_nonce`, `monitor.py:4884`), and Discord
  returns the already-created message instead of duplicating —
  within its few-minute nonce window, which is why
  `SEND_RETRY_SECS` is 90. Gate holds do not age nonces (nonces are
  computed at send, not at append), so a draft held for minutes
  still gets a fresh nonce at send time. Multi-part sends: each part
  has its own nonce; a retry re-sends parts and landed parts are
  deduped. No change.
- **Duplicate-send risk via nonces (two drafts, one item).**
  Three nets, in order: (1) `own_channel_problem` refuses an outbox
  entry for an item no longer in the queue (first send removes it);
  (2) `state["replied_to"]` dedup in `process_outbox`; (3) identical
  send nonces. Parallel drafting adds a fourth exposure (two live
  drafts for one item after a lease-expiry re-hand) but no new
  failure: net (1) already handles it, and the gate never re-hands
  an item with a live outbox entry.
- **state.json contention under concurrent appends.** Workers never
  write `state.json` (monitor-only; `save_state` is atomic rename).
  Concurrent appends go through `bin/outbox-append.py` under
  `reply.lock` (`flock`, brief read-append-atomic-write). The
  monitor's `shared_lock` gives up after `LOCK_WAIT_SECS = 20` and
  proceeds *without* the lock (with a warning) — a pre-existing
  hazard, not a new one, and lock holds stay short (file ops only,
  never a model turn). The gate adds no lock: it reads the
  pass-start `queue_index` and in-pass sets. The hook reads
  `reply_queue.json` lock-free (atomic renames). Watch for the
  monitor's main-loop tick stretching under many concurrent
  appends; the load test (§11) should assert tick time stays sane.
- **Monitor restart mid-gate.** No gate state is persisted: held
  items live in `reply_outbox.json` (`remaining` written back) or
  the processing file, both re-merged next pass; the gate is
  recomputed from queue + outbox each pass. `state["gate_held"]`
  timestamps may be lost on restart — the watchdog clock simply
  restarts, a benign under-count.
- **Poison items.** `outbox_pass` (`monitor.py:6958`) counts
  per-item-hash failures; after `OUTBOX_POISON_TRIES = 3` the item
  is set aside in `reply_outbox.rejected.json`. A poison head item
  is set aside (not retried forever) — but note its queue item is
  *not* removed by the poison path, so the hook will re-hand it and
  the channel can stall behind a repeatedly-poisoning head. That is
  a pre-existing edge (a worker that always writes a malformed item
  for the same trigger); the gate watchdog (§4) is what surfaces it.
  Do not change poison handling in Phase 2.

## 10. Config

New keys under `engine:` in `config.yaml` (documented in PROTOCOL.md
"Engine settings"; the hook reads them fresh each run via
`python3`+`yaml`, as it already does for the persona file — no
restart needed for hook-side changes; the monitor reads them via
`settings()` per outbox pass, or as module constants with a restart
— implementer to confirm `_SETTINGS.current` refresh covers
`engine.*` before relying on no-restart for the monitor side).

| Key | Default | Why |
| --- | --- | --- |
| `engine.parallel_workers` | `off` | Kill-switch. `off` = today's behavior exactly (batched wakes). `on` = fan-out (the gate was dropped 2026-11-25; replies send in completion order). |
| `engine.parallel_channels` | `[]` (= all channels when `on`) | Canary scoping: list channel ids to fan out. Canary = `["1548413684597006488"]` (#ai-shit, Homies Online). |
| `engine.parallel_per_channel` | `3` | Max live leases/workers in one channel. 3 drains a 3-item burst in ~1 draft time; beyond that, cross-talk dominates and the win flattens. **[Olaf's call]** |
| `engine.parallel_global` | `8` | Max live leases/workers overall. Bounds concurrent agent runs (cost + runtime load) — today is 159 wakes/day, bursts are the problem, not the average. **[Olaf's call]** |
| `engine.gate_hold_watchdog_secs` | `900` | §4: 600 lease + 150 p90 redraft + 150 margin. **Dropped 2026-11-25 (see §B.8); setting removed.** |

**Defaults rationale:** per-channel 3 and global 8 keep the common
bursts (2–3 messages) fully parallel while capping the worst case
(an 8-item pile-on still costs 8 concurrent runs, not unbounded).
Both are Olaf's call — the numbers trade cost (one agent run per
wake) against drain time, and there is no measurement yet for where
the knee is.

**Rollback:** set `engine.parallel_workers: off` (or delete the
keys). The hook resumes batched wakes on its next poll; the gate
stays on as a no-op safety net (under batching, drafts are appended
in queue order, so the gate never holds). No data migration: `seq`
fields on queue items are inert when fan-out is off, and old code
ignores unknown fields. No monitor restart required for rollback
if the monitor reads the flag per pass; if it is a module constant,
rollback is flag-off + one monitor restart (via the watchdog, as
usual). Either way, rollback is a config flip, not a revert.

## 11. Tests and rollout

**Offline suites** — new `tests/monitorfixes/test_parallel_phase2.py`,
in the existing harness style (`tests/_lib/monitor_harness.py`,
`MUT_DIR`, in-process, `test_context_presend.py` as the template):
- seq minted in queue order per channel; independent counters per
  channel; fires/slots minted too; legacy item (no `seq`) sorts
  first; counter repair after state loss (mint = max(counter, max
  open seq)).
- Gate holds a later draft while an earlier queue item is open
  (assert: later item stays in the outbox / `remaining`, nothing
  sent); gate releases when the earlier item sends in the same
  pass; gate releases when the earlier item settles skipped via
  `presend_check`; gate + retry: earlier item failing to send
  retries 90s then settles skipped → later sends.
- Gate watchdog: held past 900s (mocked time) logs the stall + owner
  DM once per channel per hour; no reorder, no drop.
- Exemptions: fire and standalone items send ahead of held mentions.
- Bot-exchange send-time guard: two bot items queued under the
  limit, first sends, second is settled skipped at send time.
- Media send-time recheck: second generation dropped to text-only
  when the cap is reached between queue and send; reply still sent.
- Duplicate outbox entries for one item: first sends, second
  refused (queue-membership check), exactly one message lands.
- Hook fan-out: **no hook test harness exists today** (the hook is
  bash + `jq`, tested by hand/doctor). Add a fixture-driven shell
  test — run `mention-watch.sh` in a scratch package dir with a
  stubbed `wake`/`hook_state_get`/`hook_state_set` and fixture
  queue/outbox/nonce files, assert one `wake` call per due item
  (caps respected, owner DMs still alone). If that harness is too
  costly, cover fan-out by canary observation only and say so —
  do not claim the shell test exists if it was skipped.

**Load test** (new, in-process, using the same harness with the
Discord API stubbed): enqueue N=6 items in one channel; N fake
workers that sleep 20s each, then append their drafts; run
`process_outbox` passes on the monitor's cadence. Assert: drain
time is ~1 draft time, not ~6; sent order is strictly trigger
order; no duplicate sends; tick time stays sane. Repeat with a
stuck head (one worker never appends) to exercise the watchdog
path. This test is the acceptance gate for Phase 2 — it is the only
place the whole mechanism (fan-out + gate + holds) is exercised
together before the canary.

**Rollout:** canary in #ai-shit only
(`parallel_channels: ["1548413684597006488"]`) for several days.
Watch: per-channel trigger→sent p50/p90 (the monitor's latency
log, `telemetry.py` percentiles), gate-hold counts and watchdog
alerts, ledger `skipped` reasons (especially `superseded:*` and the
new send-time guards), duplicate-suppression log lines, and owner
DMs. Success bar (recommended, **Olaf's call**): single-channel
burst p90 trigger→sent under 60s, with zero out-of-order sends and
zero duplicate sends. Then `parallel_channels: []` (all servers).
Rollback is §10 (flag off).

## 12. Pre-build verification: does the hook runtime run overlapping hooks concurrently?

**This is the one thing that must be verified before building, and
the design must not assume it.** Everything above assumes that when
the hook issues several `wake` calls (or several hook executions
fire 5s apart), the resulting worker runs execute concurrently. If
the Hatch hook runtime serializes worker runs, no hook-side or
monitor-side change in this design helps, and Phase 2 as designed
cannot work.

**What to check, in order:**
1. **Read the runtime's own record.** `~/hooks/logs/*.jsonl`
   (PROTOCOL.md notes these record wake payloads, nonces included)
   and whatever the runtime logs per hook execution: start/end
   timestamps and pids. Look for any existing overlap: two worker
   runs whose lifetimes intersect. The lease design (10 min, second
   worker while one is busy) presumes overlap is possible, but that
   is a design presumption, not evidence — find one real overlap or
   treat it as unproven.
2. **The decisive experiment (today's code, no build).** Enqueue
   two items in #ai-shit a few seconds apart. Watch the monitor's
   latency lines (`Latency <qid>: ingest … worker … send …`): the
   `worker` segment runs from queue to outbox pickup. If item 2's
   worker segment starts before item 1's send lands, the runtime
   overlaps worker runs — green light. If item 2's worker starts
   only after item 1 settles, the runtime serializes — red light.
   Also note whether `wake` returns at once (fire-and-forget) or
   blocks until the worker finishes: a blocking `wake` would make
   the 5s hook poll impossible, so a return-within-seconds is
   itself weak evidence of fire-and-forget, not of concurrency.
3. **The multi-wake probe.** In a scratch package dir, run a stub
   hook execution that issues two `wake` calls back-to-back and
   observe whether the runtime accepts both and runs both workers.
   This tests the exact mechanism §1 relies on, rather than the
   5s-apart case.

**Fallbacks, if the runtime serializes:**
- **Fallback A — one wake per poll.** The hook hands out one item
  per 5s poll (leases still prevent double-hand). Works if hook
  *executions* are serialized but worker *runs* overlap (the
  likely shape: hook runs are fast; the serialization that matters
  is of the long-lived worker chats). Fan-out is then 5s/item —
  still a large win over ~150s serial drafting.
- **Fallback B — shard across K worker chats.** If the runtime
  serializes per-chat but allows cross-chat concurrency, register
  the hook on K dedicated worker chats (SETUP.md step 5 registers
  it on one) and round-robin wakes across them. See "Fallback B:
  three dedicated worker chats, round-robin" below for the full
  design (Olaf picked this Nov 24 23:45 PT). Note the §12
  one-liner above is stale in one respect: this is *not*
  "runtime-side setup, not code" — the shared lease file and
  claim-and-assign below are code.
- **Fallback C — stop.** If the runtime serializes all worker runs
  globally, Phase 2 cannot be built on this runtime. The remaining
  option (the monitor spawning its own subprocess workers) is a new
  architecture, out of scope for this design — say so and park it,
  do not build a shadow worker system inside the monitor.

**Also verify while here:** `hook_state_get`/`hook_state_set`
atomicity under concurrent hook executions (see §5). If two hook
runs can interleave read-compute-set, leases need a lock file or an
atomic update, or fan-out must be confined to one hook execution
at a time.

**§12 result (experiment run Nov 24–25, 23:42 PT): RED — worker runs
serialize.** Two user mentions in #ai-shit 11.05s apart (07:42:06 /
07:42:17 UTC), separate wakes 10.0s apart. R1 landed 07:42:27.09
(worker 18.6s); R2 landed 07:42:48.10 (worker 29.0s). R2−R1 = 21.0s;
item 2's 29.0s worker segment decomposes cleanly into an ~8.7s wait
(queued2 → picked1) + a normal ~20.3s draft, matching the 18.1–18.6s
baseline of its siblings. Parallel would predict R2−R1 ≈ 11s and a
~19s segment. One trial, so not proof — but the numbers are a clean
serial signature. Phase 2 as designed cannot work on this runtime;
fallbacks are B (shard across K worker chats, if the runtime allows
cross-chat concurrency) or C (park #5). Side note: the first attempt
used role mentions (`<@&…>`) at 07:41:20/32, which did not wake the
bot; only user mentions trigger it.

## Fallback B: three dedicated worker chats, round-robin

Status: **draft, Nov 24, 2026.** Olaf's decision (Nov 24 23:45 PT):
several dedicated worker chats, maybe only three, round-robin across
them. This section is the delta on top of the main Phase 2 design
above; everything it does not mention stays as designed. No code,
no setup, no restarts — design only.

### B.1. What the runtime actually supports (read, not assumed)

The decisive facts come from the runtime itself, not from the
repo's docs:

- **`wake` cannot address a chat.** `wake()` in
  `~/hooks/runtime/hatch_hook_runtime.sh` only prints
  `HATCH_HOOK_RESULT:{"decision":"wake","reason":...,"payload":...}`
  and exits 0. It takes no destination. The runtime delivers the
  worker run to the chat named by the hook *definition's*
  `delivery` field:
  `~/hooks/definitions/muse-discord-mention-watch.json` carries
  `"delivery": {"surface": "side_chat", "to":
  "7b25ecd2-e4f4-442e-9173-43b12e730aa2"}`. One hook installation
  equals one delivery chat, fixed at registration.
- **Therefore Fallback B needs three hook installations, not one
  hook addressing three chats.** Three definition JSONs, three
  hook ids (keep the existing
  `muse-discord-mention-watch` as chat 0; add
  `muse-discord-mention-watch-1` and `-2`), each with its own
  `delivery.to` side chat, each polling every 5 s. The script is
  the same `hooks/mention-watch.sh` for all three (via the existing
  thin wrappers in `~/hooks/scripts/`, which set
  `MUSE_DISCORD_DIR` and exec the package script). The script
  derives its own index from `$HATCH_HOOK_ID` — the runtime
  already exports it (the runtime's `_hatch_hook_state_path`
  requires it) — suffix `-1`/`-2` means index 1/2, no suffix
  means 0. No new environment variable.
- **Hook state is per hook id.** `_hatch_hook_state_path` is
  `$HATCH_HOOK_STATE_DIR/$HATCH_HOOK_ID.json`; the live state
  file `~/hooks/state/muse-discord-mention-watch.json` holds
  `{"woken": {message_id: epoch}}`. Three installations get three
  state files and three independent `.woken` lease maps. **Leases
  are not shared across installations.** That is the central
  problem of this variant: three hooks polling one queue with
  independent lease state would each see the same item as unleased
  and could all wake workers for it in the same poll window.
- **Registration mechanism is not documented in-repo.** SETUP.md
  step 5 only says "register these four hooks". The definitions
  were created at install (Nov 24 04:29); no CLI or API for
  creating definitions or side chats exists in the repo. How a new
  definition + side chat gets created (presumably the Hatch app's
  hook settings, which returns the chat UUID) must be confirmed
  with whoever did the original install before any setup is
  attempted. Do not invent a registration flow.
  **Resolved Nov 24 23:53 PT (Olaf's correction — he only said
  "set it up by following SETUP.md"; the install was mine): the
  mechanism is the `hooks` tools — `chat.create` for the side
  chat, then `hooks.add` with the script path, prompt, poll
  interval, and `delivery: {surface: "side_chat", to: <chat_id>}`,
  then `hooks.dry_run` and `hooks.enable` (new hooks start
  disabled). Confirmed live: `hooks.list` shows all four
  muse-discord hooks with exactly those fields.**

### B.2. Lease coherence: a shared lease file

**Decision: leases move out of hook state into one shared file in
the package dir, `worker-leases.json`, read and modified under
`flock` on `reply.lock`.** Shape:

```json
{"chats": [0, 1, 2], "pointer": 0,
 "woken": {"<message_id>": {"chat": 0, "at": <epoch>}},
 "last_seen": {"0": <epoch>, "1": <epoch>, "2": <epoch>},
 "restart": {"next": 0, "fails": 0}}
```

- The file is bootstrapped at setup (created with
  `{"chats": [0, 1, 2], "pointer": 0, "woken": {},
  "last_seen": {}, "restart": {"next": 0, "fails": 0}}`). A hook
  that finds it missing or corrupt treats it as empty — the same
  rule `hook_state_get` applies today (corrupt → `{}`) — and a
  missing `chats` key means `[0]`, i.e. today's single-chat
  behavior. All writes are atomic (temp file + rename), exactly
  like every other package file.
- **The `flock` is load-bearing, not advisory.** The three hooks
  poll every 5 s and will routinely run concurrently; the
  claim-and-assign step (§B.3) runs inside the lock, and the lock
  hold is file operations only, never a network call or a model
  turn — the same discipline PROTOCOL.md ("Locking") already
  demands for the queue and outbox. Without it, two hooks could
  read the same unleased item and both claim it.
- **Hook state becomes nearly unused by mention-watch.** Leases
  live in the shared file; the restart claim moves there too
  (§B.7). Preserve the dry-run rule: when
  `HATCH_HOOK_DRY_RUN=1`, skip the shared-file write, exactly as
  `hook_state_set` skips its write today, so testing never
  consumes a lease.
- **Backstop (unchanged):** even if two hooks ever double-hand an
  item, the second worker's outbox entry is refused by
  `own_channel_problem` (the item leaves the queue when the first
  sends), `state["replied_to"]` dedups, and identical send nonces
  are the third net (§9). Double-hand costs a wasted worker run,
  never a double-send. The shared file exists to prevent the
  waste, not to guarantee the send.

**Considered and rejected: hash partition.** Assign each item to
`hash(message_id) mod 3` and let each hook wake only its own
partition — no pointer, no claim step, no shared mutable state
beyond leases. Rejected because a dead chat's partition stalls
forever: the hash never reassigns, so after lease expiry the same
hook re-hands the item to the same dead chat. Claim-and-assign
(§B.3) reassigns on lease expiry, so a dead chat's items drain to
live chats within one lease cycle.

### B.3. Claim-and-assign: how round-robin actually happens

Each hook run, after computing `open` and the owner-alone
selection exactly as today (`hooks/mention-watch.sh`, the `due`
computation and the owner-DM / owner-command alone rules are
unchanged — owner items still wake alone, they are simply
assigned a chat by the same pointer; the security boundary is
"alone in a run", not "in a particular chat"):

1. Take `flock`, re-read the queue, outbox, nonces, and the
   shared lease file.
2. Compute due items: open items with no live lease in the
   *shared* map (same 600 s `LEASE_SECS`), exactly as today.
3. For each due item in queue order, assign the next **idle**
   chat in round-robin order starting from the shared `pointer`,
   then advance the pointer past the assigned chat. Stamp
   `woken[message_id] = {"chat": <assigned>, "at": now}` for
   *every* assigned item — including items assigned to the other
   two chats. That stamp is the claim: it is what stops the other
   hooks from re-claiming the item. This hook only wakes the items
   assigned to *its own* chat; the items assigned to chats 1 and
   2 sit leased-but-unwoken until those hooks' next poll (at most
   ~5 s later — a few seconds of a 600 s lease, not a stall).
4. Write the shared file atomically, release the lock.
5. Build the payload from this hook's own share only and issue
   the single `wake` call, as today. A share can hold more than
   one item when the queue is backed up; those draft sequentially
   inside that chat's worker run, exactly like today's batching —
   the per-chat worker is still one sequential run.

**Why claim for other chats instead of only claiming your own:**
if each hook only claimed its own share, assignment would depend
on which hook happened to poll first, and an item could sit
unclaimed through several polls while hooks argued over whose
turn it is. Claiming everything in one locked step makes the
assignment deterministic and the pointer the single source of
truth for rotation.

### B.4. Distribution rule: round-robin over idle chats

**Decision: round-robin pointer, skipping chats that are busy.
(Olaf's call to confirm — see §B.9.)** A chat is **busy** when the
shared map holds a live (unexpired) lease for that chat on an
item that is still open **and** has no outbox entry. Once the
outbox entry exists, the worker has finished drafting — sending
is the monitor's job — so the chat is free again even though its
lease has not expired. The busy window is therefore ~draft time
(18–70 s observed), not 600 s.

- If the pointer's chat is busy, advance to the next idle chat;
  the pointer still advances past the skipped chat, so rotation
  fairness is preserved.
- If **all three** chats are busy, stamp no lease: the item waits
  unleased in the queue for the next poll. That is the correct
  backpressure — it is what happens today when a worker is busy —
  and it is what makes the chat count a real cap rather than a
  queue.
- **Why not strict round-robin** (assign to the pointer's chat
  even when busy)? Strict RR queues work behind a slow draft for
  no benefit: a 70 s media draft in chat A would still receive
  every third new item, each waiting out A's run before starting.
  Idle-skip routes around a slow chat at zero cost, and is still
  "round-robin" in the sense Olaf picked — the order is
  rotational, only the skip rule is load-aware. Under even load
  (the common burst case) idle-skip and strict RR assign
  identically. If Olaf prefers strict, the change is one line —
  delete the skip — but the recommendation is idle-skip.

### B.5. Concurrency math and caps

Three chats × one run each = **max three concurrent workers,
a hard structural cap**. The §10 caps collapse onto it:

- `engine.parallel_global`: 8 → **3**. The chat count *is* the
  global cap; the config value becomes redundant. Recommend
  setting it to 3 and documenting that the chats are the binding
  constraint (do not delete the key — the hook reads it for the
  all-busy backpressure path, and a future fourth chat only needs
  a registration + a config bump).
- `engine.parallel_per_channel`: **3, unchanged**. A 3-item
  single-channel burst can occupy all three chats — that is the
  target case from §12: #ai-shit drains in ~1 draft time. A
  6-item burst in one channel drains in ~2 draft times (3 now, 3
  as chats free).
- **The three chats are a global pool**, shared across all
  Discord servers and channels. A burst in #ai-shit can occupy
  all three chats and starve a simultaneous burst in another
  channel — the same contention the global cap exists to bound,
  just smaller. There is no per-channel reservation; do not add
  one in v1.
- Cost is unchanged from the main design: one agent run per wake.
  Three chats do not add runs, they only let three run at once.

### B.6. What changes vs the main Phase 2 design

| Area | Stays as designed | Changes under Fallback B |
| --- | --- | --- |
| §1 fan-out | One wake per item | The distributor is three hook installations + claim-and-assign (§B.3), not one hook |
| §2 per-channel `seq` | Unchanged | — |
| §3 ordering gate | Unchanged | — |
| §4 watchdog (900 s) | Unchanged | — |
| §5 leases | Lease semantics (600 s, re-hand rules) | Lease *storage* moves from hook state to `worker-leases.json` (§B.2) |
| §6 send-time guards | Unchanged | — |
| §7 worker prompt | Unchanged (one `seq` field, one prompt line) | — |
| §8 pre-send recheck | Unchanged (sibling-bot-answer gap accepted, telemetry counter) | — |
| §9 failure modes | All apply | Plus §B.7 |
| §10 config | Same keys | `parallel_global` 8 → 3 |
| §11 tests / rollout | Same suites + canary in #ai-shit | Hook tests now cover three installations; canary also verifies all three chats wake (see §B.8) |
| §12 verification | The experiment shape | Becomes the cross-chat experiment (§B.8) |

### B.7. Failure modes new to this variant

- **A worker chat goes away / its hook is disabled.** Its share
  stalls, but bounded: its leases expire after 600 s and the
  items are re-claimed by a live hook, whose pointer has advanced
  past the dead chat. The pointer is dumb, though — it will keep
  *assigning* every third new item to the dead chat. The
  idle-skip rule (§B.4) covers most of this: a dead chat holds
  live leases on items it never completes, so it reads as busy
  and is skipped while those leases live. After they expire, the
  next claim round may assign it fresh items again. To close
  that: track `last_seen` per chat in the shared file, updated
  whenever an outbox entry appears for an item leased to that
  chat (the hook already reads the outbox each poll, so this is
  one more field, not a new read). A chat with no completion in
  > 600 s — one full lease cycle — is treated as dead and skipped
  by the pointer until it completes something again. `doctor.py`
  is the alerting path: it already flags a hook whose stamp is
  stale (§B.8), and a human then repairs or removes the
  registration. Do not auto-delete a registration.
- **Hook-state divergence.** Impossible by construction for
  leases: there is one lease record, the shared file. The only
  remaining per-hook state is the restart claim, which also
  moves into the shared file (below), so there is nothing left
  to diverge.
- **Monitor restarts must not run in triplicate.** The restart
  logic (`.restart` backoff, `watchdog.sh --from-hook`) currently
  lives in `mention-watch.sh` and reads hook state. Under
  Fallback B the restart claim goes in the shared file:
  whichever hook first sees a dead monitor and finds no recent
  restart claim starts `watchdog.sh` and stamps the claim; the
  other two see it and skip. Backoff timings unchanged. If the
  shared file is unreadable, fall back to index-0-only restarts.
- **A wake addressed to a dead chat.** The runtime accepts the
  wake (it returns in ~0.3 s, as measured in §12) and the worker
  run never starts — or starts and fails immediately; either way
  no outbox entry appears. The lease holds the item 600 s, then
  re-claim. Observable in the hook logs: a wake entry in that
  hook's log file with no subsequent outbox append or latency
  line for the item. The §4 watchdog (900 s) surfaces it as a
  head-of-line stall. No per-chat health probe in v1.
- **One chat slower than the others.** A slow draft occupies 1/3
  of global capacity for up to its lease; other channels route
  around it via idle-skip, and in-channel order is still
  enforced by the gate (§3) — later drafts wait for the slow
  head, exactly as in the main design. The cost is bounded by
  the watchdog; the benefit vs single-chat is that a slow
  #ai-shit draft no longer stalls other channels' items.
- **Shared lease file loss or corruption.** Treat as empty (same
  rule as `hook_state_get`). Consequence: in-flight items may be
  re-handed, producing duplicate drafts; the §B.2 backstop
  (queue-membership refusal, `replied_to` dedup, identical send
  nonces) prevents double-sends. Recovery is automatic on the
  next poll. The file must be written atomically and under
  `flock` — a half-written lease file is the one failure this
  design must never produce.
- **Clock skew.** None: all three hooks run on the same Hatch
  host, so lease timestamps share a clock.
- **A hook that crashes between claiming and waking.** Leases
  are stamped for items it never woke (its own share or another
  chat's). Those items wait out the 600 s lease, then are
  re-claimed — the same bound as today's single-hook crash
  behavior. The crash window is one poll (the claim and the wake
  are seconds apart inside one hook run), so this is rare and
  bounded.

### B.8. Verification experiment: prove cross-chat concurrency first

**Build order: hook-side fan-out first, monitor-side gate second.**
The experiment validates the runtime assumption before the seq +
gate work is built. It needs the three chats, the three
definitions, and the hook change (shared leases,
claim-and-assign, per-chat stamps) — and nothing else: no
monitor changes, no prompt re-render, no `seq` or gate.

**Procedure** (same shape as the §12 experiment, which came back
RED): two user mentions in #ai-shit ~10 s apart, e.g.
`<@Hex> what is 2+2?` then `<@Hex> what is 3+3?`. For a stronger
3-way proof, add a third ~10 s later (`what is 4+4?`).
Spacing rules from §12 still apply: > 5 s apart (else burst
coalescing folds them into one queue item) and in different hook
polls (else one wake carries both).

**Measurements:**
1. The wake entries appear in *different* hook log files —
   `~/hooks/logs/muse-discord-mention-watch*.jsonl`, one per hook
   id — with `started_at_ms` ~10 s apart. If both wakes land in
   the same log file, routing is broken and the test is invalid,
   not the runtime.
2. Reply times from `message-archive.jsonl` (trigger `ts` and bot
   reply `ts`).
3. Worker segments from the monitor's latency lines
   (`Latency <qid>: … worker …`).

**Pass bar (2-item):** R2−R1 < 15 s (the §12 RED result was
21.0 s), both worker segments in the normal 18–26 s range, and
item 2's segment must *not* decompose into wait + draft. The
mirror image of the RED numbers is the pass: R2−R1 ≈ 11 s (the
trigger gap) with a ~19 s segment. **Pass bar (3-item,
stronger):** all three replies land within ~1 draft time of each
other (R3−R1 < ~30 s) with all three worker segments normal.

**Fail bar:** R2−R1 ≥ ~20 s with item 2's segment decomposing
into an ~8–9 s wait + a normal draft — the same signature as the
§12 RED result. That means the runtime serializes across chats
too → Fallback C (park #5). A single trial is suggestive, not
proof; if the result is borderline (15–20 s), re-run once before
calling it.

**Out-of-order caveat:** without the gate (not yet built), parallel
drafts can send out of order. For two trivial math questions in a
test, that is acceptable — and out-of-order landing is itself
evidence of concurrency. The gate must exist before any real
canary rollout.

**Result (run Nov 25 00:22 PT, three mentions — PASS on the
concurrency question, borderline on the numbers):** test 1
08:21:45.343, test 2 08:21:54.632 (+9.29 s), test 3 08:22:08.434
(+13.80 s). Wakes in three different hook logs — chat 0 at
08:21:50.315 (test 1), chat 1 at 08:22:03.518 (test 2), chat 2 at
08:22:13.502 (test 3) — and the leases file confirms test 2 →
chat 1, test 3 → chat 2. Replies: R1 08:22:10.533, R3
08:22:32.132, R2 08:22:34.549. Latency lines: test 1 worker
21.3 s / total 24.8 s; test 3 worker 20.5 s / total 23.8 s; test
2 worker 32.7 s / total 39.3 s (hold 5.5 s vs 2.7/2.1 s).
R2−R1 = 24.0 s (2-item bar < 15 s missed), R3−R1 = 21.6 s
(3-item bar < ~30 s met). The fail bar's second half — item 2's
segment decomposing into wait + draft — is NOT established, and
the ordering refutes serialization: chat 2's 20.5 s draft
finished BEFORE chat 1's, which is impossible if the runtime
serialized across chats. Chat 1's 32.7 s reads as a slow draft
(model variance), not a wait: a wait would have to be a wait for
chat 0, and chat 2, which started later, waited for nothing. (A
global cap of 2 concurrent runs is also consistent with the data
and would not change the build decision.) Verdict: the three
chats run concurrently; proceed to §2/§3 (seq + gate). **Side
finding — re-wake waste:** each hook re-woke every 5 s for its
own leased item until it settled (14 wakes for 3 items);
duplicate worker runs drafted and wrote outbox entries the
monitor refused ("not an open queue item (answered already)"),
so no duplicate sends, but ~11 wasted drafts. The old
single-chat hook stayed silent when a worker held an item; the
new claim-assign returns "already mine" items every poll. Fix:
only wake for newly claimed items, stay silent for leased ones
— fold into the seq+gate build.

**Re-run (Nov 25 00:27 PT, same setup — clean PASS, confirms run
1):** test 1 08:26:50.077, test 2 ~08:26:59 (+~9 s), test 3
08:27:08.527 (+~9.5 s). Wakes again in three different hook logs
(chat 0 08:27:00.315, chat 1 08:27:03.518, chat 2 08:27:13.502).
Replies in order: R1 08:27:25.767, R2 08:27:28.289, R3
08:27:36.754. R2−R1 = 2.5 s (bar < 15 s met with room),
R3−R1 = 11.0 s (bar < ~30 s met). Latency lines: worker 28.2 /
25.2 / 25.1 s, totals 35.7 / 29.0 / 28.0 s. Two trials agree:
the three chats run concurrently, segments normal, no
duplicates. Proceed to §2/§3 + the re-wake fix.

**Canary run 3 — olafcord #general (Nov 25 06:55 PT, seq + gate
deployed 06:48 PT, #general added to `parallel_channels` 06:53 PT;
3/3 replies, fan-out + re-wake fix confirmed, gate did NOT order
owner items):** test 1 14:54:16.268, test 2 14:54:26.179 (+9.9 s),
test 3 14:54:38.448 (+12.3 s). Wakes in three different hook logs —
chat 1 at 14:54:18.160 (test 1), chat 2 at 14:54:28.161 (test 2),
chat 0 at 14:54:43.161 (test 3) — exactly one wake per item, then
silence ("a worker already holds every open item"): the re-wake fix
works, zero repeat wakes vs 14 in run 1. Latency lines: test 1
worker 48.0 s / total 50.3 s; test 2 worker 30.5 s / total 33.0 s;
test 3 worker 34.3 s / total 36.7 s — all pure draft, no wait
component. Replies: R2 14:54:59.460, R1 14:55:06.452, R3
14:55:14.980 — OUT OF ORDER, R2−R1 = −7.0 s. Cause, verified in
code: `gate_head` (`monitor.py:7493`) returns None immediately for
owner items (`index["owner"]`, built at :3293 from owner DMs and
`owner_command`), and all three mentions carry
`owner_command: true` (seqs 4/5/6 minted correctly). The gate never
engaged. The docstring claims owner items' queue entries "still
block later items (rule (a))" — true only for later NON-owner
items, since the owner check returns before rule (a). So as built,
the gate orders everyone except the owner, and owner bursts are
unordered — the exact case this test ran. Correction to an earlier
claim: the canary list does not gate owner items either
(`claim-assign.py`: `par_channels and channel not in par_channels
and not owner` → chat 0 only) — Olaf's mentions fan out in every
channel, canary or not; the list only gates other people's
messages. (His pre-edit burst in #general fanned out for the same
reason.) Open decision: narrow the owner exemption so owner items
still wait behind earlier owner items in the same channel, or
accept unordered owner bursts. **Side finding — one dropped reply
in the pre-edit burst (run A, 14:50:51–14:51:41):** test 1 and test 2
answered (totals 27.1 s / 37.2 s), test 3 (1575161964219469977)
queued, woke chat 0 once at 14:51:23, never sent, no "Sent reply"
or latency line, no late re-wake after lease expiry; it sits in
`state["replied_to"]` and the ledger as "replied / sweep sync", so
the monitor settled it as if answered and will never retry it. The
settle reason was overwritten by the sweep sync, so the surviving
records do not say which skip path dropped it. Open, not solved.
**Follow-up (prep, Nov 25 10:13 PT — not yet deployed):** the
overwrite mechanism itself is fixed in
`bin/ledger-sweep-preserve-reason.patch` — the sweep now leaves a
terminal ledger entry (e.g. a pre-send-recheck "skipped") alone and
only writes "sweep sync" for a missing or non-terminal entry, so a
deliberate skip can no longer be rewritten as a reply that never
went out; regression test
`PresendRecheck.test_sweep_keeps_the_skip_reason_of_a_dropped_draft`
fails on the old code, passes on the new. That stops future drops
from losing their reason; it does not explain what dropped run-A
test 3 in the first place — that part is still open.

**Aftermath — gate dropped Nov 25 07:09 PT on Olaf's call:** asked
why ordering is needed at all, and on the answer (strictly, it
isn't — replies thread to their triggers, workers draft standalone,
the recheck handles corrections) said "Let's drop the gate yeah.
Doesn't make sense for example 2 or 3 quick answers to be stuck
behind like an expensive image gen request". Removed the same
morning as `bin/drop-ordering-gate.patch`: `gate_head`, the call
site in `process_outbox`, the 900 s head-of-line watchdog + owner
DM, the `gate_stalls` counter, and the `gate_hold_watchdog_secs`
setting; kept seq minting (tracing only), the re-wake fix, the
pre-send recheck, and `sibling_answered`. Replies now land in
completion order. The dropped run-A test 3 is still open (above);
the gate never caused it, and the drop doesn't fix it.

**Doctor and telemetry for the test:** `doctor.py` must check
three stamps, not one — each hook touches its own
`.seen-mention-watch-<index>` (today's single
`.seen-mention-watch` cannot distinguish them), and the HOOKS
table in `bin/doctor.py` gains two rows (same 5 s poll, 60 s
stale bar). `telemetry.wakes` lines gain the chat index (the
runtime's per-hook log files already distinguish by hook id).

### B.9. Rollback

Set `engine.parallel_workers: off` and set the shared file's
`chats` list to `[0]`. Do **not** revert the hook script as the
first step: the remaining hook keeps reading the shared file, so
in-flight leases stay honored and no re-hand storm follows. The
two extra definitions can then be disabled (`"enabled": false`)
or deleted at leisure; with `chats: [0]` they receive nothing
anyway. If the hook script itself is reverted to the original,
in-flight shared-file leases become invisible and items are
re-handed immediately — duplicate drafts only (the §B.2
backstop prevents double-send), bounded and self-healing, but
messier than the config flip. The monitor-side gate stays on as
a no-op safety net (same as §10). No data migration; `seq`
fields are inert with fan-out off.

### B.10. Setup checklist (not performed — for the setup turn)

1. **Olaf / whoever owns hook registration:** confirm how a hook
   definition + side chat gets created (not documented in-repo —
   §B.1). Then create two more dedicated worker side chats.
2. **Agent:** write `muse-discord-mention-watch-1.json` and
   `-2.json` under `~/hooks/definitions/` (same script, prompt,
   5 s poll, 600 s timeout; `delivery.to` = the new chat UUIDs),
   plus wrapper scripts in `~/hooks/scripts/` if the existing
   pattern requires one file per installation.
3. **Agent:** implement the hook change (shared lease file,
   claim-and-assign, per-chat stamps, restart claim in the shared
   file, `telemetry.wakes` index) and the `doctor.py` HOOKS
   update. Bootstrap `worker-leases.json` with
   `{"chats": [0, 1, 2], "pointer": 0, "woken": {},
   "last_seen": {}, "restart": {"next": 0, "fails": 0}}`.
4. **Agent:** set `engine.parallel_workers: on`,
   `engine.parallel_channels: ["1548413684597006488"]` (canary),
   `engine.parallel_global: 3`, `engine.parallel_per_channel: 3`.
5. Run the §B.8 experiment. Only on a pass, build §2/§3 (seq +
   gate) and proceed to the §11 canary.

### B.11. Open calls for Olaf

1. **Idle-skip vs strict round-robin?** Recommended: idle-skip
   (§B.4) — rotational order, skip a busy chat. Strict RR is a
   one-line change if preferred.
2. **How are hook definitions + side chats created?** **Resolved
   Nov 24 23:53 PT:** the `hooks` tools (`chat.create` for the
   side chat, `hooks.add` with script/prompt/poll/delivery,
   `hooks.dry_run`, `hooks.enable`) — the same mechanism as the
   Nov 23 install.
3. **Success target** stays the §11 recommendation (single-channel
   burst p90 trigger→sent under 60 s, zero out-of-order sends,
   zero duplicate sends) unless changed.
4. **If §B.8 comes back red** (runtime serializes across chats
   too), #5 is parked (Fallback C) — no further mechanism is
   proposed in this design.

## Out of scope (explicitly not in Phase 2)

- Parallel *sends* to Discord (rate limits + ordering).
- Parallel workers on the *same* item.
- Raising the 30s monitor poll rate or the 5s hook poll rate.
- History rebuild at re-hand time (needed for a future re-draft
  path; see §8).
- Changing `LEASE_SECS` (600s), `SEND_RETRY_SECS` (90s),
  `FOLLOW_UP_WINDOW_SECS` (300s), or `TYPING_MAX_SECS` (180s).
- The `bot_exchange_limit` value itself (declined #3; default
  stays `none`) — only the send-time guard in §6.
- Owner-DM / owner-command wake-alone rules (security boundaries).

## Open calls for Olaf

1. **Max concurrent workers: per-channel 3, global 8?** (defaults
   above; cost is one agent run per wake). A number, or "unbounded
   and see"?
2. **Strict in-channel order, or best-effort?** This design assumes
   **strict** (the gate + §4 watchdog). Best-effort would drop the
   gate and accept occasional out-of-order replies in a busy
   channel — simpler, but it abandons invariant 1.
3. **Success target?** Recommended: single-channel burst p90
   trigger→sent under 60s, zero out-of-order sends, zero duplicate
   sends. Or just "noticeably faster in bursts"?
4. **Owner DMs stay wake-alone?** Assumed yes (§1).
5. **If §12 comes back red** (runtime serializes worker runs), is
   monitor-side fan-out / multiple worker chats (Fallbacks A/B)
   acceptable, or does #5 stop there?
