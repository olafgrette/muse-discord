"""Phase 2 parallel workers: per-channel sequence numbers (#2, kept
for tracing only — the send-side ordering gate was dropped
2026-11-25 on Olaf's call, so replies send in completion order),
the sibling-bot-answer telemetry counter (#8), and the re-wake fix
(claim-assign `mine`/`new` + the hook's wake-only-for-new rule), and
the pre-draft in-flight check (each wake item carries `inflight`:
same-channel open items another chat is already drafting a reply
to, so the worker stays silent instead of duplicating a fix
already in flight).

Monitor tests run in-process (monitor_harness); claim-assign and hook
tests run the real scripts against fixtures. MUT_DIR = the package
tree under test (default: this checkout)."""
import contextlib
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(
    os.path.abspath(__file__))), "_lib"))
from common import signed  # noqa: E402
import monitor_harness as H  # noqa: E402
from monitor_harness import BOT, OWNER, G1, MUT_DIR, msg, chan  # noqa: E402

BASE = 100000000000000000
CHAN = str(BASE + 50000)
CHAN2 = str(BASE + 51000)
DMCHAN = str(BASE + 52000)


def ledger(mod):
    return mod._ledger_load()["entries"]


def new_state(mod):
    st = mod.load_state()
    st["guild_joined"] = {G1: 0}
    return st


def _isolate_outbox(mod):
    for attr, fn in [("OUTBOX_PROCESSING_FILE", "reply_outbox.processing.json"),
                     ("OUTBOX_REJECTED_FILE", "reply_outbox.rejected.json"),
                     ("LOCK_FILE", "reply.lock")]:
        setattr(mod, attr, os.path.join(mod.TMP, fn))


def mkmsg(cid, author_id, content, n, reply_to=None, ref_msg=None,
          bot=False, mention=False):
    m = {"id": str(BASE + n), "channel_id": cid,
         "author": {"id": author_id, "username": f"user{author_id}",
                    "bot": bot},
         "content": content,
         "mentions": [{"id": BOT}] if mention else [],
         "timestamp": "2026-10-17T00:00:00+00:00", "type": 0,
         "guild_id": G1}
    if reply_to is not None:
        m["message_reference"] = {"message_id": str(BASE + reply_to)}
    if ref_msg is not None:
        m["referenced_message"] = ref_msg
    return m


def queue_trigger(mod, st, trigger, **kw):
    """Enqueue one message directly; returns the queue item. The item
    also goes into the queue file, as the monitor does when it enqueues
    (the seq minting reads the file, not the in-memory list)."""
    q = []
    assert mod.enqueue_message(trigger, "Srv #general", st, q, **kw), \
        "enqueue failed"
    assert len(q) == 1
    mod.queue_edit(add=q)
    return q[0]


def draft_many(mod, st, items, owner_dm_nonce=None):
    """Write the outbox file with one signed draft per (qitem, text);
    the queue items go into the queue file first."""
    _isolate_outbox(mod)
    for qitem, _text in items:
        mod.queue_edit(add=[qitem])
        mod.CHANNELS[qitem["channel_id"]] = {"name": "general",
                                             "guild_id": G1}
    drafts = []
    for qitem, text in items:
        d = signed(mod, st, {
            "item": qitem["message_id"], "channel_id": qitem["channel_id"],
            "reply_to": qitem["message_id"], "text": text,
            "author": qitem["author"], "author_id": qitem["author_id"],
            "channel_name": "general"})
        if owner_dm_nonce:
            d["owner_dm_nonce"] = owner_dm_nonce
        drafts.append(d)
    with open(mod.OUTBOX_FILE, "w") as f:
        json.dump(drafts, f)


def draft_for(mod, st, qitem, text, **kw):
    draft_many(mod, st, [(qitem, text)], **kw)


def run_outbox(mod, st):
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        mod.process_outbox(st)
    return out.getvalue()


def sent_texts(mod):
    return [d for p, d in mod.api.posts if p.endswith("/messages")]


def outbox_items(mod):
    try:
        with open(mod.OUTBOX_FILE) as f:
            return json.load(f)
    except (OSError, ValueError):
        return []


def queued_ids(mod):
    return [q["message_id"] for q in mod.load_queue()]


class SeqMinting(unittest.TestCase):
    def test_seq_monotonic_per_channel(self):
        mod = H.load_monitor()
        st = new_state(mod)
        # Different authors: same-author messages 10ms apart would
        # coalesce into one burst item.
        a = queue_trigger(mod, st, mkmsg(CHAN, "U1", "@Hex one?", 10,
                                         mention=True))
        b = queue_trigger(mod, st, mkmsg(CHAN, "U2", "@Hex two?", 11,
                                         mention=True))
        c = queue_trigger(mod, st, mkmsg(CHAN, "U3", "@Hex three?", 12,
                                         mention=True))
        d = queue_trigger(mod, st, mkmsg(CHAN2, "U1", "@Hex other?", 13,
                                         mention=True))
        self.assertEqual((a["seq"], b["seq"], c["seq"]), (1, 2, 3))
        self.assertEqual(d["seq"], 1, "each channel has its own counter")

    def test_seq_survives_restart(self):
        mod = H.load_monitor()
        st = new_state(mod)
        a = queue_trigger(mod, st, mkmsg(CHAN, "U1", "@Hex one?", 10,
                                         mention=True))
        self.assertEqual(a["seq"], 1)
        mod.queue_edit(add=[a])
        mod.save_state(st)
        st2 = mod.load_state()
        st2["guild_joined"] = {G1: 0}
        b = queue_trigger(mod, st2, mkmsg(CHAN, "U2", "@Hex two?", 11,
                                          mention=True))
        self.assertEqual(b["seq"], 2,
                         "the counter lives in state.json, not memory")

    def test_seq_repairs_a_lost_counter_from_open_items(self):
        mod = H.load_monitor()
        st = new_state(mod)
        a = queue_trigger(mod, st, mkmsg(CHAN, "U1", "@Hex one?", 10,
                                         mention=True))
        b = queue_trigger(mod, st, mkmsg(CHAN, "U2", "@Hex two?", 11,
                                         mention=True))
        mod.queue_edit(add=[a, b])
        del st["channel_seq"]  # the counter is lost; the queue is not
        c = queue_trigger(mod, st, mkmsg(CHAN, "U3", "@Hex three?", 12,
                                         mention=True))
        self.assertEqual(c["seq"], 3,
                         "a reset counter must never mint below an open "
                         "item's seq, or the counter would go backwards")


class SiblingAnswered(unittest.TestCase):
    def _two(self):
        mod = H.load_monitor()
        st = new_state(mod)
        a = queue_trigger(mod, st, mkmsg(CHAN, "U1", "@Hex one?", 10,
                                         mention=True))
        b = queue_trigger(mod, st, mkmsg(CHAN, "U2", "@Hex two?", 11,
                                         mention=True))
        return mod, st, a, b

    def test_sibling_answer_counted(self):
        mod, st, a, b = self._two()
        # The bot already answered A after B was queued (queued_at is
        # wall-clock; the fixture pins B's queue time just after A).
        st["queued_at"][b["message_id"]] = \
            mod._snowflake_ts(a["message_id"]) or 0
        # The bot reply needs a later millisecond than A's (BASE+n
        # ids share one: the low 22 bits are the sequence, not time).
        bot_reply = mkmsg(CHAN, BOT, "the red one", (1 << 22) + 12,
                          reply_to=10, ref_msg=a, bot=True)
        mod.record_history(st, CHAN, [bot_reply])
        # A settles first in this pass, so B's draft sends in the same
        # pass (in-pass settle unblocks it) and the counter is read.
        draft_many(mod, st, [(a, "one"), (b, "two")])
        before = mod.TM._today().get("sibling_answered", 0)
        run_outbox(mod, st)
        self.assertEqual([d.get("content") for d in sent_texts(mod)],
                         ["one", "two"],
                         "counted, not acted on: it still sends")
        self.assertEqual(mod.TM._today().get("sibling_answered", 0),
                         before + 1)

    def test_no_sibling_answer_no_count(self):
        mod, st, a, b = self._two()
        draft_many(mod, st, [(a, "one"), (b, "two")])
        before = mod.TM._today().get("sibling_answered", 0)
        run_outbox(mod, st)
        self.assertEqual([d.get("content") for d in sent_texts(mod)],
                         ["one", "two"])
        self.assertEqual(mod.TM._today().get("sibling_answered", 0), before)


# -- re-wake fix: claim-assign fixtures ------------------------------------

CLAIM_ASSIGN = os.path.join(MUT_DIR, "bin", "claim-assign.py")


def claim_run(payload):
    p = subprocess.run(
        [sys.executable, CLAIM_ASSIGN],
        input=json.dumps(payload).encode(), capture_output=True)
    assert p.returncode == 0, f"exit {p.returncode}: {p.stderr.decode()}"
    return json.loads(p.stdout.decode())


def claim_base(**over):
    d = {
        "due": [], "open_ids": [], "queued_ids": [], "answered_ids": [],
        "open_channels": {},
        "leases": {"chats": [0, 1, 2], "pointer": 0, "woken": {},
                   "last_seen": {}, "restart": {"next": 0, "fails": 0}},
        "par_on": True, "par_channels": [], "par_global": 3,
        "par_per_channel": 3, "my_index": 0, "now": 1000000,
        "lease_secs": 600,
    }
    d.update(over)
    return d


def claim_item(mid, channel="111"):
    return {"message_id": mid, "channel_id": channel, "kind": "mention"}


class ClaimAssignRewake(unittest.TestCase):
    def test_leased_item_does_not_rewake(self):
        # m1 was woken by this chat (live lease, woken flag): the next
        # poll must not wake it again, and must not refresh its lease
        # (the 600s expiry is the backstop for a dead worker).
        leases = claim_base()["leases"]
        leases["woken"] = {"m1": {"chat": 0, "at": 999900, "woken": True}}
        out = claim_run(claim_base(
            due=[claim_item("m1")], open_ids=["m1"], queued_ids=["m1"],
            open_channels={"m1": "111"}, leases=leases))
        self.assertEqual([i["message_id"] for i in out["mine"]], ["m1"])
        self.assertEqual(out["new"], [])
        self.assertEqual(out["leases"]["woken"]["m1"]["at"], 999900,
                         "no refresh: the lease still expires 600s "
                         "after the wake")

    def test_new_item_wakes(self):
        out = claim_run(claim_base(
            due=[claim_item("m1")], open_ids=["m1"], queued_ids=["m1"],
            open_channels={"m1": "111"}))
        self.assertEqual([i["message_id"] for i in out["new"]], ["m1"])
        self.assertTrue(out["leases"]["woken"]["m1"]["woken"])

    def test_expired_lease_becomes_claimable_again(self):
        leases = claim_base()["leases"]
        leases["woken"] = {"m1": {"chat": 0, "at": 999300, "woken": True}}
        out = claim_run(claim_base(
            due=[claim_item("m1")], open_ids=["m1"], queued_ids=["m1"],
            open_channels={"m1": "111"}, leases=leases, now=1000000))
        self.assertEqual([i["message_id"] for i in out["new"]], ["m1"])
        self.assertEqual(out["leases"]["woken"]["m1"]["at"], 1000000)

    def test_item_claimed_for_me_by_another_hook_wakes_once(self):
        # Another hook's round assigned m1 to chat 0 but did not wake
        # it (woken false): this hook's first poll wakes it and stamps
        # the flag; the next poll stays silent.
        leases = claim_base()["leases"]
        leases["woken"] = {"m1": {"chat": 0, "at": 999950, "woken": False}}
        payload = claim_base(
            due=[claim_item("m1")], open_ids=["m1"], queued_ids=["m1"],
            open_channels={"m1": "111"}, leases=leases)
        out = claim_run(payload)
        self.assertEqual([i["message_id"] for i in out["new"]], ["m1"])
        self.assertTrue(out["leases"]["woken"]["m1"]["woken"])
        self.assertEqual(out["leases"]["woken"]["m1"]["at"], 1000000)
        out2 = claim_run(claim_base(
            due=[claim_item("m1")], open_ids=["m1"], queued_ids=["m1"],
            open_channels={"m1": "111"}, leases=out["leases"]))
        self.assertEqual(out2["new"], [])

    def test_pre_fix_entry_without_flag_counts_as_woken(self):
        # Entries stamped by the old code carry no flag; they were
        # already woken, so a deploy must not re-wake them.
        leases = claim_base()["leases"]
        leases["woken"] = {"m1": {"chat": 0, "at": 999900}}
        out = claim_run(claim_base(
            due=[claim_item("m1")], open_ids=["m1"], queued_ids=["m1"],
            open_channels={"m1": "111"}, leases=leases))
        self.assertEqual(out["new"], [])
        self.assertTrue(out["leases"]["woken"]["m1"]["woken"])


# -- hook fixtures (stub runtime, scratch package dir) --------------
# Shared by HookRewake and HookInflight: both run the real hook
# against fixtures.

HOOK = os.path.join(MUT_DIR, "hooks", "mention-watch.sh")

HOOK_STUB = """#!/usr/bin/env bash
# Minimal stub of $HATCH_HOOK_RUNTIME for fixture tests.
hook_state_get() {
    local p="$HATCH_HOOK_STATE_DIR/$HATCH_HOOK_ID.json"
    if [[ -f "$p" ]]; then jq -ce 'select(type == "object")' <"$p" 2>/dev/null || printf '{}'; else printf '{}'; fi
}
hook_state_set() {
    if [[ "${HATCH_HOOK_DRY_RUN-0}" == "1" ]]; then return 0; fi
    printf '%s\\n' "$1" > "$HATCH_HOOK_STATE_DIR/$HATCH_HOOK_ID.json"
}
log() { printf 'LOG %s %s\\n' "$1" "$2" >&2; }
silent() { printf 'SILENT %s %s\\n' "$1" "$2" > "$CAPTURE/outcome"; exit 0; }
wake() { printf '%s' "$2" > "$CAPTURE/wake.json"; printf 'WAKE %s\\n' "$1" > "$CAPTURE/outcome"; exit 0; }
"""


def hook_now():
    return int(time.time())


def hook_item(mid, channel="1548413684597006488", kind="mention", **kw):
    d = {
        "message_id": mid, "channel_id": channel,
        "channel_name": "ai-shit", "kind": kind, "author": "olafgrette",
        "author_id": "1272616058678808617",
        "content": f"<@1574639216627818566> test {mid}", "history": [],
        "queued_at": hook_now() - 3600,
        "settings": {"speaker": "public", "where": "server"},
    }
    d.update(kw)
    return d


def hook_leases3():
    return {"chats": [0, 1, 2], "pointer": 0, "woken": {},
            "last_seen": {}, "restart": {"next": 0, "fails": 0}}


def hook_engine_on():
    return {"parallel_workers": "on", "parallel_channels": [],
            "parallel_global": 3, "parallel_per_channel": 3}


class HookFixture(unittest.TestCase):
    def setUp(self):
        self.scratch = tempfile.mkdtemp(prefix="hook-rewake-")
        os.makedirs(f"{self.scratch}/bin")
        os.makedirs(f"{self.scratch}/state")
        os.makedirs(f"{self.scratch}/capture")
        os.symlink(f"{MUT_DIR}/bin/claim-assign.py",
                   f"{self.scratch}/bin/claim-assign.py")
        venv = f"{MUT_DIR}/.venv"
        if os.path.exists(venv):
            os.symlink(venv, f"{self.scratch}/.venv")
        with open(f"{self.scratch}/stub-runtime.sh", "w") as f:
            f.write(HOOK_STUB)
        with open(f"{self.scratch}/persona.md", "w") as f:
            f.write("Test persona.\n")
        with open(f"{self.scratch}/telemetry.json", "w") as f:
            f.write("{}")

    def tearDown(self):
        shutil.rmtree(self.scratch, ignore_errors=True)

    def setup(self, engine=None, leases=None, queue=(), outbox=(),
              nonces=None, dm_nonces=None, cmd_nonces=None):
        cfg = {"owners": ["1272616058678808617"], "persona": "persona.md"}
        if engine is not None:
            cfg["engine"] = engine
        with open(f"{self.scratch}/config.yaml", "w") as f:
            json.dump(cfg, f)
        with open(f"{self.scratch}/reply_queue.json", "w") as f:
            json.dump(list(queue), f)
        with open(f"{self.scratch}/reply_outbox.json", "w") as f:
            json.dump(list(outbox), f)
        with open(f"{self.scratch}/item_nonces.json", "w") as f:
            json.dump(nonces or {}, f)
        if dm_nonces is not None:
            with open(f"{self.scratch}/owner_dm_nonces.json", "w") as f:
                json.dump(dm_nonces, f)
        if cmd_nonces is not None:
            with open(f"{self.scratch}/owner_items.json", "w") as f:
                json.dump(cmd_nonces, f)
        if leases is not None:
            with open(f"{self.scratch}/worker-leases.json", "w") as f:
                json.dump(leases, f)

    def run_hook(self, hook_id="muse-discord-mention-watch"):
        env = dict(os.environ)
        env.update({
            "MUSE_DISCORD_DIR": self.scratch,
            "HATCH_HOOK_RUNTIME": f"{self.scratch}/stub-runtime.sh",
            "HATCH_HOOK_ID": hook_id,
            "HATCH_HOOK_STATE_DIR": f"{self.scratch}/state",
            "HATCH_HOOK_DRY_RUN": "0",
            "CAPTURE": f"{self.scratch}/capture",
        })
        p = subprocess.run(["bash", HOOK], env=env, capture_output=True,
                           timeout=60)
        outcome = ""
        op = f"{self.scratch}/capture/outcome"
        if os.path.exists(op):
            outcome = open(op).read().strip()
        wake = None
        wp = f"{self.scratch}/capture/wake.json"
        if os.path.exists(wp):
            wake = json.load(open(wp))
        leases = None
        lp = f"{self.scratch}/worker-leases.json"
        if os.path.exists(lp):
            leases = json.load(open(lp))
        return {"rc": p.returncode, "outcome": outcome, "wake": wake,
                "leases": leases, "stderr": p.stderr.decode()[-500:]}


class HookRewake(HookFixture):
    """Re-wake fix: a leased item is never re-woken on the next poll."""

    def test_leased_item_does_not_rewake_on_next_poll(self):
        m1 = hook_item("m1")
        leases = hook_leases3()
        leases["woken"] = {"m1": {"chat": 0, "at": hook_now(),
                                  "woken": True}}
        self.setup(engine=hook_engine_on(), leases=leases, queue=[m1],
                   nonces={"m1": "nonce-1"})
        r = self.run_hook()
        self.assertTrue(r["outcome"].startswith("SILENT"),
                        r["outcome"] + r["stderr"])
        self.assertIn("a worker already holds every open item",
                      r["outcome"])
        self.assertIsNone(r["wake"])
        self.assertEqual(r["leases"]["woken"]["m1"]["at"],
                         leases["woken"]["m1"]["at"],
                         "the lease is not refreshed on a silent poll")

    def test_new_item_wakes(self):
        m1 = hook_item("m1")
        self.setup(engine=hook_engine_on(), leases=hook_leases3(),
                   queue=[m1], nonces={"m1": "nonce-1"})
        r = self.run_hook()
        self.assertTrue(r["outcome"].startswith("WAKE"),
                        r["outcome"] + r["stderr"])
        self.assertEqual([i["message_id"] for i in r["wake"]["items"]],
                         ["m1"])
        self.assertTrue(r["leases"]["woken"]["m1"]["woken"])
        self.assertEqual(r["wake"]["items"][0].get("seq"), None,
                         "a fixture item without seq passes through as null")

    def test_expired_lease_becomes_claimable_again(self):
        m1 = hook_item("m1")
        leases = hook_leases3()
        leases["woken"] = {"m1": {"chat": 0, "at": hook_now() - 601,
                                  "woken": True}}
        self.setup(engine=hook_engine_on(), leases=leases, queue=[m1],
                   nonces={"m1": "nonce-1"})
        r = self.run_hook()
        self.assertTrue(r["outcome"].startswith("WAKE"),
                        r["outcome"] + r["stderr"])
        self.assertEqual([i["message_id"] for i in r["wake"]["items"]],
                         ["m1"])
        self.assertIn("re-waking: item lease expired", r["stderr"])

    def test_owner_dm_mid_draft_does_not_hold_a_new_mention(self):
        # dm1 is mid-draft (live lease, woken) when a mention arrives.
        # The old alone filter would hold the mention for the DM's
        # whole draft; now it is claimed at once (by the next idle
        # chat) and woken there.
        dm = hook_item("dm1", channel="999", kind="dm",
                       settings={"speaker": "owner", "where": "dm"})
        m9 = hook_item("m9")
        leases = hook_leases3()
        leases["woken"] = {"dm1": {"chat": 0, "at": hook_now(),
                                   "woken": True}}
        self.setup(engine=hook_engine_on(), leases=leases,
                   queue=[dm, m9], nonces={"m9": "nonce-9"},
                   dm_nonces={"dm1": "dm-nonce-1"})
        r = self.run_hook()
        self.assertEqual(r["leases"]["woken"]["m9"]["chat"], 1,
                         "the mention is claimed at once, not held "
                         "behind the DM's draft")
        r1 = self.run_hook("muse-discord-mention-watch-1")
        self.assertTrue(r1["outcome"].startswith("WAKE"),
                        r1["outcome"] + r1["stderr"])
        self.assertEqual([i["message_id"] for i in r1["wake"]["items"]],
                         ["m9"])


class HookInflight(HookFixture):
    """Pre-draft in-flight check: each wake item carries `inflight` —
    the other open items in the same channel another chat is already
    drafting a reply to — so the worker can stay silent instead of
    duplicating a fix already in flight (the Sean incident:
    a reaction to a fix in flight got a full rebuilt PDF)."""

    def test_inflight_lists_same_channel_items(self):
        # m1 is mid-draft in chat 1 (live lease) when m2 arrives in
        # the same channel: chat 0's wake for m2 carries m1's trigger
        # (clipped), author, seq and lease age.
        m1 = hook_item("m1", channel=CHAN, author="sean",
                       content="x" * 400, seq=4)
        m2 = hook_item("m2", channel=CHAN)
        leases = hook_leases3()
        leases["woken"] = {"m1": {"chat": 1, "at": hook_now() - 30,
                                  "woken": True}}
        self.setup(engine=hook_engine_on(), leases=leases,
                   queue=[m1, m2], nonces={"m1": "nonce-1",
                                          "m2": "nonce-2"})
        r = self.run_hook()
        self.assertTrue(r["outcome"].startswith("WAKE"),
                        r["outcome"] + r["stderr"])
        self.assertEqual([i["message_id"] for i in r["wake"]["items"]],
                         ["m2"])
        got = r["wake"]["items"][0]["inflight"]
        self.assertEqual(len(got), 1)
        self.assertEqual(got[0]["message_id"], "m1")
        self.assertEqual(got[0]["seq"], 4)
        self.assertEqual(got[0]["author"], "sean")
        self.assertEqual(got[0]["text"], "x" * 300,
                         "trigger text is clipped to 300 characters")
        self.assertTrue(20 <= got[0]["lease_age_secs"] <= 300, got[0])

    def test_inflight_excludes_other_channels(self):
        m1 = hook_item("m1", channel=CHAN)
        m2 = hook_item("m2", channel=CHAN2)
        leases = hook_leases3()
        leases["woken"] = {"m1": {"chat": 1, "at": hook_now(),
                                  "woken": True}}
        self.setup(engine=hook_engine_on(), leases=leases,
                   queue=[m1, m2], nonces={"m1": "nonce-1",
                                          "m2": "nonce-2"})
        r = self.run_hook()
        self.assertTrue(r["outcome"].startswith("WAKE"),
                        r["outcome"] + r["stderr"])
        self.assertEqual([i["message_id"] for i in r["wake"]["items"]],
                         ["m2"])
        self.assertEqual(r["wake"]["items"][0]["inflight"], [])

    def test_inflight_excludes_settled_items(self):
        # m1 has a live lease to chat 1 but was already answered (a
        # valid outbox entry): it left `open`, so it is not
        # in-flight for m2.
        m1 = hook_item("m1", channel=CHAN)
        m2 = hook_item("m2", channel=CHAN)
        leases = hook_leases3()
        leases["woken"] = {"m1": {"chat": 1, "at": hook_now(),
                                  "woken": True}}
        outbox = [{"item": "m1", "reply_to": "m1",
                   "reply_nonce": "nonce-1"}]
        self.setup(engine=hook_engine_on(), leases=leases,
                   queue=[m1, m2], outbox=outbox,
                   nonces={"m1": "nonce-1", "m2": "nonce-2"})
        r = self.run_hook()
        self.assertTrue(r["outcome"].startswith("WAKE"),
                        r["outcome"] + r["stderr"])
        self.assertEqual([i["message_id"] for i in r["wake"]["items"]],
                         ["m2"])
        self.assertEqual(r["wake"]["items"][0]["inflight"], [])

    def test_inflight_excludes_expired_leases(self):
        # a2/a3 are mid-draft in chats 1/2; m4's lease expired (its
        # worker died, it waits to be re-handed); m5 is an owner's
        # item, so it wakes alone and is claimed despite the channel
        # already having in-flight work. Only the live leases count.
        a2 = hook_item("a2", channel=CHAN)
        a3 = hook_item("a3", channel=CHAN)
        m4 = hook_item("m4", channel=CHAN)
        m5 = hook_item("m5", channel=CHAN, owner_command=True)
        leases = hook_leases3()
        leases["woken"] = {
            "a2": {"chat": 1, "at": hook_now() - 30, "woken": True},
            "a3": {"chat": 2, "at": hook_now() - 30, "woken": True},
            "m4": {"chat": 1, "at": hook_now() - 601, "woken": True}}
        self.setup(engine=hook_engine_on(), leases=leases,
                   queue=[a2, a3, m4, m5],
                   nonces={"a2": "n-a2", "a3": "n-a3", "m4": "n-m4",
                           "m5": "n-m5"},
                   cmd_nonces={"m5": "cmd-nonce-5"})
        r = self.run_hook()
        self.assertTrue(r["outcome"].startswith("WAKE"),
                        r["outcome"] + r["stderr"])
        self.assertEqual([i["message_id"] for i in r["wake"]["items"]],
                         ["m5"])
        got = r["wake"]["items"][0]["inflight"]
        self.assertEqual({g["message_id"] for g in got}, {"a2", "a3"},
                         "live leases count; the expired one does not")

    def test_same_wake_siblings_are_not_inflight(self):
        # Fan-out off: both items land in one wake for chat 0. Each
        # already sees the other as an `item`, so neither lists it
        # as in-flight.
        m1 = hook_item("m1", channel=CHAN)
        m2 = hook_item("m2", channel=CHAN)
        self.setup(engine=None, leases=hook_leases3(),
                   queue=[m1, m2], nonces={"m1": "nonce-1",
                                          "m2": "nonce-2"})
        r = self.run_hook()
        self.assertTrue(r["outcome"].startswith("WAKE"),
                        r["outcome"] + r["stderr"])
        self.assertEqual([i["message_id"] for i in r["wake"]["items"]],
                         ["m1", "m2"])
        for item in r["wake"]["items"]:
            self.assertEqual(item["inflight"], [],
                             "a sibling in the same wake is not "
                             "in-flight for its neighbour")


if __name__ == "__main__":
    unittest.main()
