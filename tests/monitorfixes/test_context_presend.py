"""Context (#1) and pre-send recheck (#2), in-process.

#1: a queue item carries its trigger's parent chain first, then recent
turns inside a ~2k-token budget, preferring the people in this
conversation, with full (fence-safe) text from the archive where it
has it. #2: just before a drafted reply goes out, the monitor
re-reads the channel's recorded history since the trigger: the asker
retracting or correcting, or someone answering already, drops the
draft; unrelated chatter never delays the send. MUT_DIR = the package
tree under test (default: this checkout)."""
import contextlib
import io
import json
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(
    os.path.abspath(__file__))), "_lib"))
from common import signed  # noqa: E402
import monitor_harness as H  # noqa: E402
from monitor_harness import BOT, OWNER, G1, MUT_DIR, msg, chan  # noqa: E402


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


def restore_reply_context(mod):
    """The harness stubs get_reply_context to None; put the real one
    back (it reads the embedded referenced_message, no API fetch)."""
    src = open(os.path.join(MUT_DIR, "monitor.py"),
               encoding="utf-8").read()
    start = src.index("\ndef get_reply_context(msg):")
    end = src.index("\ndef ", start + 1)
    exec(compile(src[start + 1:end], "get_reply_context", "exec"),
         mod.__dict__)


BASE = 100000000000000000
CHAN = str(BASE + 50000)
THREAD = str(BASE + 51000)


def mkmsg(cid, author_id, content, n, reply_to=None, ref_msg=None,
          bot=False, mention=False, mid=None):
    m = {"id": mid if mid is not None else str(BASE + n),
         "channel_id": cid,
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
    """Enqueue one message directly; returns the queue item."""
    q = []
    assert mod.enqueue_message(trigger, "Srv #general", st, q, **kw), \
        "enqueue failed"
    assert len(q) == 1
    return q[0]


def draft_for(mod, st, qitem, text):
    """A signed outbox item answering qitem, as the worker writes it.
    The queue item goes into the queue file first: process_outbox
    refuses answers to items that are not open there."""
    _isolate_outbox(mod)
    mod.queue_edit(add=[qitem])
    mod.CHANNELS[qitem["channel_id"]] = {"name": "general",
                                         "guild_id": G1}
    with open(mod.OUTBOX_FILE, "w") as f:
        json.dump([signed(mod, st, {
            "item": qitem["message_id"], "channel_id": qitem["channel_id"],
            "reply_to": qitem["message_id"], "text": text,
            "author": qitem["author"], "author_id": qitem["author_id"],
            "channel_name": "general"})], f)


def sent_texts(mod):
    return [d for p, d in mod.api.posts if p.endswith("/messages")]


class FenceSafeText(unittest.TestCase):
    def test_fits_unchanged(self):
        mod = H.load_monitor()
        self.assertEqual(mod.fence_safe_text("short", 100), "short")

    def test_cut_outside_block_lands_on_newline(self):
        mod = H.load_monitor()
        text = "line one\nline two\nline three\nline four\n"
        got = mod.fence_safe_text(text, 20)
        self.assertTrue(got.endswith("two"))
        self.assertNotIn("three", got)

    def test_cut_inside_block_backs_up_before_the_fence(self):
        mod = H.load_monitor()
        code = "x = 1\n" * 40
        text = "here is the setup\n```python\n" + code + "```\n"
        got = mod.fence_safe_text(text, 60)
        self.assertEqual(got, "here is the setup")
        self.assertNotIn("```", got)

    def test_message_that_is_all_block_is_dropped(self):
        mod = H.load_monitor()
        text = "```python\n" + "x = 1\n" * 40 + "```\n"
        self.assertIsNone(mod.fence_safe_text(text, 60))

    def test_unclosed_fence_of_the_author_is_kept_whole(self):
        mod = H.load_monitor()
        text = "look:\n```\ncode here\n"
        self.assertEqual(mod.fence_safe_text(text, 1000), text)


class ParentChain(unittest.TestCase):
    def test_parent_and_grandparent_first_in_order(self):
        mod = H.load_monitor()
        st = new_state(mod)
        setup = mkmsg(CHAN, "U1", "should I take the red bike or the blue?", 1)
        parent = mkmsg(CHAN, "U2", "blue has better brakes", 2,
                       reply_to=1, ref_msg=setup)
        trigger = mkmsg(CHAN, "U1", "@Hex what about the brakes then?", 3,
                        reply_to=2, ref_msg=parent, mention=True)
        for m in (setup, parent, trigger):
            mod.record_history(st, CHAN, [m])
        restore_reply_context(mod)
        item = queue_trigger(mod, st, trigger)
        hist = item["history"]
        self.assertEqual([h["id"] for h in hist[:2]],
                         [setup["id"], parent["id"]])
        self.assertTrue(all(h.get("parent") for h in hist[:2]))
        self.assertNotIn(trigger["id"], [h["id"] for h in hist])

    def test_chain_stops_when_parent_not_in_stored_history(self):
        mod = H.load_monitor()
        st = new_state(mod)
        # The parent is known only from the embedded reply, not from
        # the 24-message window: the chain is just that one parent.
        parent = mkmsg(CHAN, "U2", "blue has better brakes", 2)
        trigger = mkmsg(CHAN, "U1", "@Hex what about the brakes then?", 3,
                        reply_to=2, ref_msg=parent, mention=True)
        mod.record_history(st, CHAN, [trigger])
        restore_reply_context(mod)
        item = queue_trigger(mod, st, trigger)
        self.assertEqual([h["id"] for h in item["history"]],
                         [parent["id"]])
        self.assertTrue(item["history"][0].get("parent"))

    def test_thread_history_stays_in_its_thread(self):
        mod = H.load_monitor()
        st = new_state(mod)
        general = mkmsg(CHAN, "U1", "general chatter", 1)
        thread = mkmsg(THREAD, "U2", "thread-only setup", 2)
        trigger = mkmsg(THREAD, "U1", "@Hex what did we decide here?", 3,
                        mention=True)
        mod.record_history(st, CHAN, [general])
        mod.record_history(st, THREAD, [thread, trigger])
        item = queue_trigger(mod, st, trigger)
        self.assertEqual([h["id"] for h in item["history"]],
                         [thread["id"]])


class ContextBudget(unittest.TestCase):
    def test_fill_stays_inside_budget_and_prefers_participants(self):
        mod = H.load_monitor()
        st = new_state(mod)
        # The asker writes long setup; two bystanders riff even longer.
        msgs = []
        for i in range(6):
            msgs.append(mkmsg(CHAN, "U1", "setup point %d " % i + "x" * 400,
                              10 + i))
        for i in range(6):
            msgs.append(mkmsg(CHAN, "U2", "riff %d " % i + "y" * 400,
                              20 + i))
        trigger = mkmsg(CHAN, "U1", "@Hex sum it up?", 30, mention=True)
        for m in msgs + [trigger]:
            mod.record_history(st, CHAN, [m])
        item = queue_trigger(mod, st, trigger)
        self.assertLessEqual(item["history_tokens"], 2000)
        got = [h["id"] for h in item["history"]]
        self.assertTrue(all(i in got for i in [m["id"] for m in msgs[:6]]),
                        "the asker's setup survives; the riff is cut")
        self.assertEqual(got, sorted(got, key=int), "oldest first")

    def test_archive_hydrates_full_text(self):
        mod = H.load_monitor()
        st = new_state(mod)
        long_code = "here is the plan\n```python\n" + "x = 1\n" * 60 \
            + "```\nand the question is at the end"
        setup = mkmsg(CHAN, "U1", long_code, 1)
        trigger = mkmsg(CHAN, "U1", "@Hex does that plan work?", 2,
                        mention=True)
        mod.record_history(st, CHAN, [setup, trigger])
        # Stored history clips at 300 chars; the archive kept it all.
        stored = st["history"][CHAN][0]
        self.assertEqual(len(stored["text"]), 300)
        item = queue_trigger(mod, st, trigger)
        got = [h for h in item["history"] if h["id"] == setup["id"]][0]
        self.assertIn("and the question is at the end", got["text"])
        self.assertEqual(got["text"].count("```"), 2,
                         "the code block survives whole")


class PresendRecheck(unittest.TestCase):
    def _setup(self, trigger_text="@Hex which one, red or blue?"):
        mod = H.load_monitor()
        st = new_state(mod)
        trigger = mkmsg(CHAN, "U1", trigger_text, 10, mention=True)
        mod.record_history(st, CHAN, [trigger])
        item = queue_trigger(mod, st, trigger)
        return mod, st, trigger, item

    def _send(self, mod, st, item, text="Get the red one."):
        draft_for(mod, st, item, text)
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            mod.process_outbox(st)
        return out.getvalue()

    def test_drop_on_retraction(self):
        mod, st, trigger, item = self._setup()
        nvm = mkmsg(CHAN, "U1", "nvm, forget it", 11)
        mod.record_history(st, CHAN, [nvm])
        self._send(mod, st, item)
        self.assertEqual(sent_texts(mod), [])
        self.assertEqual(ledger(mod)[trigger["id"]]["status"], "skipped")
        self.assertIn("retracted",
                      ledger(mod)[trigger["id"]]["reason"])

    def test_drop_on_premise_correction(self):
        mod, st, trigger, item = self._setup()
        corr = mkmsg(CHAN, "U1", "wait, I meant the other one", 11)
        mod.record_history(st, CHAN, [corr])
        self._send(mod, st, item)
        self.assertEqual(sent_texts(mod), [])
        self.assertEqual(ledger(mod)[trigger["id"]]["status"], "skipped")
        self.assertIn("corrected",
                      ledger(mod)[trigger["id"]]["reason"])

    def test_drop_when_someone_answers_already(self):
        mod, st, trigger, item = self._setup()
        ans = mkmsg(CHAN, "U2", "the blue one, its brakes are better", 11,
                    reply_to=10, ref_msg=trigger)
        mod.record_history(st, CHAN, [ans])
        self._send(mod, st, item)
        self.assertEqual(sent_texts(mod), [])
        self.assertEqual(ledger(mod)[trigger["id"]]["status"], "skipped")
        self.assertIn("already answered",
                      ledger(mod)[trigger["id"]]["reason"])

    def test_unrelated_chatter_does_not_delay(self):
        mod, st, trigger, item = self._setup()
        for i, text in enumerate(["lol", "what's for lunch?",
                                  "did anyone see the game?"]):
            mod.record_history(
                st, CHAN, [mkmsg(CHAN, "U2", text, 11 + i)])
        self._send(mod, st, item)
        self.assertEqual(len(sent_texts(mod)), 1)
        self.assertEqual(ledger(mod)[trigger["id"]]["status"], "replied")

    def test_bystander_nvm_is_not_a_retraction(self):
        mod, st, trigger, item = self._setup()
        mod.record_history(st, CHAN, [mkmsg(CHAN, "U2", "nvm", 11)])
        self._send(mod, st, item)
        self.assertEqual(len(sent_texts(mod)), 1)

    def test_correction_inside_the_burst_is_not_superseding(self):
        mod = H.load_monitor()
        st = new_state(mod)
        trigger = mkmsg(CHAN, "U1", "@Hex red or blue?", 10, mention=True)
        frag = mkmsg(CHAN, "U1", "wait, I meant the other one", 11)
        mod.record_history(st, CHAN, [trigger, frag])
        q = []
        self.assertTrue(mod.enqueue_message(
            trigger, "Srv #general", st, q, fragments=[frag]))
        self._send(mod, st, q[0])
        self.assertEqual(len(sent_texts(mod)), 1,
                         "the correction rode in the burst itself")

    def test_dropped_draft_is_not_resurrected_by_the_sweep(self):
        mod, st, trigger, item = self._setup()
        mod.record_history(st, CHAN, [mkmsg(CHAN, "U1", "nvm", 11)])
        self._send(mod, st, item)
        mod.api.msgs[CHAN] = [trigger]
        mod.CHANNELS = {CHAN: chan()}
        q = []
        mod.sweep_mentions(st, q, mod.CHANNELS)
        self.assertEqual(q, [])

    def test_sweep_keeps_the_skip_reason_of_a_dropped_draft(self):
        # A draft the pre-send recheck drops is ledgered "skipped" with
        # its reason, and its id lands in replied_to (dedup: don't
        # re-wake). The reconciliation sweep must not rewrite that
        # record as "replied" / "sweep sync" — no reply went out, and
        # the overwrite destroys the only record of why it was dropped
        # (live: olafcord run-A test 3, 2026-11-25). The trigger needs
        # a recent snowflake: the sweep only looks at messages inside
        # its grace..max-age window (the fixed BASE+n ids are 2015-era
        # and the sweep skips them unseen).
        mod = H.load_monitor()
        st = new_state(mod)
        trigger = mkmsg(CHAN, "U1", "@Hex which one, red or blue?", 10,
                        mention=True, mid=H.sf(600))
        mod.record_history(st, CHAN, [trigger])
        item = queue_trigger(mod, st, trigger)
        mod.record_history(st, CHAN, [mkmsg(CHAN, "U1", "nvm", 11,
                                            mid=H.sf(590))])
        self._send(mod, st, item)
        self.assertEqual(sent_texts(mod), [])
        self.assertEqual(ledger(mod)[trigger["id"]]["status"], "skipped")
        self.assertIn("retracted",
                      ledger(mod)[trigger["id"]]["reason"])
        self.assertIn(trigger["id"], st["replied_to"])
        mod.api.msgs[CHAN] = [trigger]
        mod.CHANNELS = {CHAN: chan()}
        q = []
        mod.sweep_mentions(st, q, mod.CHANNELS)
        self.assertEqual(q, [])
        ent = ledger(mod)[trigger["id"]]
        self.assertEqual(ent["status"], "skipped",
                         "sweep rewrote a deliberate skip as replied")
        self.assertIn("retracted", ent["reason"])


class CorrectedQuestionAnsweredOnce(unittest.TestCase):
    """Dot's acceptance test, offline: a long setup, a few
    interjections, then "wait, I meant the other one". The stale draft
    must never go out, and the corrected question must reach the
    worker exactly once, with the setup still attached."""

    def test_corrected_question_answered_once(self):
        mod = H.load_monitor()
        st = new_state(mod)
        setup = [
            mkmsg(CHAN, "U1", "I'm choosing between the red bike and "
                  "the blue bike", 1),
            mkmsg(CHAN, "U1", "red is $500 cheaper and lighter", 2),
            mkmsg(CHAN, "U1", "blue has much better brakes", 3),
            mkmsg(CHAN, "U1", "I ride mostly in the rain, so brakes "
                  "matter more than weight", 4),
        ]
        interjections = [
            mkmsg(CHAN, "U2", "red looks cooler though", 5),
            mkmsg(CHAN, "U3", "blue brakes are worth every cent", 6),
        ]
        trigger = mkmsg(CHAN, "U1",
                        "@Hex which should I get, red or blue?", 7,
                        mention=True)
        for m in setup + interjections + [trigger]:
            mod.record_history(st, CHAN, [m])
        item = queue_trigger(mod, st, trigger)
        # The stale draft answers the uncorrected question.
        draft_for(mod, st, item, "Get the red one — it's cheaper.")
        corr = mkmsg(CHAN, "U1", "wait, I meant the other one", 8)
        mod.record_history(st, CHAN, [corr])
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            mod.process_outbox(st)
        self.assertEqual(sent_texts(mod), [],
                         "the stale answer never goes out")
        self.assertEqual(ledger(mod)[trigger["id"]]["status"], "skipped")
        # The correction itself is queued once, with the setup attached
        # so the worker can answer the corrected question (the blue one).
        q = []
        self.assertTrue(mod.enqueue_message(
            corr, "Srv #general", st, q))
        self.assertEqual(len(q), 1)
        got = [h["id"] for h in q[0]["history"]]
        for m in setup + [trigger]:
            self.assertIn(m["id"], got,
                          "the setup and the original question survive")
        self.assertLessEqual(q[0]["history_tokens"], 2000)


if __name__ == "__main__":
    unittest.main()
