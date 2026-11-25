"""Channel + person scratchpads (#4), in-process.

A channel's shared notes and one scratchpad per person per server:
decisions, open questions, links back to the source messages. The
worker proposes changes in its outbox item ("scratchpad": add / pin /
resolve); the monitor validates scope, caps and privacy, and stores
them once the reply settles. Unpinned entries expire after 7 days;
pinned ones do not. DMs never get a scratchpad and DM content never
reaches one. MUT_DIR = the package tree under test (default: this
checkout)."""
import contextlib
import io
import json
import os
import sys
import time
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(
    os.path.abspath(__file__))), "_lib"))
from common import signed  # noqa: E402
import monitor_harness as H  # noqa: E402
from monitor_harness import BOT, OWNER, G1, MUT_DIR, msg, chan  # noqa: E402


def ledger(mod):
    return mod._ledger_load()["entries"]


def load_with_memory(level):
    """A monitor whose resolved privacy.memory is `level` everywhere.
    The harness config is old-layout (no privacy.memory key: it always
    resolves to the public-only default), so the level is patched onto
    the settings object's resolve. Each test loads a fresh module, so
    the patch is isolated."""
    mod = H.load_monitor()
    settings_obj = mod.settings()
    orig_resolve = settings_obj.resolve

    def resolve(scope, _orig=orig_resolve, _level=level):
        out = dict(_orig(scope))
        out["privacy.memory"] = _level
        return out

    settings_obj.resolve = resolve
    return mod


def new_state(mod):
    st = mod.load_state()
    st["guild_joined"] = {G1: 0, "G2": 0}
    return st


def _isolate_outbox(mod):
    for attr, fn in [("OUTBOX_PROCESSING_FILE", "reply_outbox.processing.json"),
                     ("OUTBOX_REJECTED_FILE", "reply_outbox.rejected.json"),
                     ("LOCK_FILE", "reply.lock")]:
        setattr(mod, attr, os.path.join(mod.TMP, fn))


BASE = 100000000000000000
CHAN = str(BASE + 50000)
CHAN2 = str(BASE + 51000)
CHAN_G2 = str(BASE + 52000)
G2 = "G2"


def mkmsg(cid, author_id, content, n, reply_to=None, ref_msg=None,
          bot=False, mention=False, guild_id=G1):
    m = {"id": str(BASE + n), "channel_id": cid,
         "author": {"id": author_id, "username": f"user{author_id}",
                    "bot": bot},
         "content": content,
         "mentions": [{"id": BOT}] if mention else [],
         "timestamp": "2026-10-17T00:00:00+00:00", "type": 0,
         "guild_id": guild_id}
    if reply_to is not None:
        m["message_reference"] = {"message_id": str(BASE + reply_to)}
    if ref_msg is not None:
        m["referenced_message"] = ref_msg
    return m


def setup_channel(mod, cid, gid=G1):
    mod.CHANNELS[cid] = {"name": "general", "guild_id": gid,
                         "guild_name": "Srv"}


def queue_trigger(mod, st, trigger, **kw):
    """Enqueue one message directly; returns the queue item."""
    kw.setdefault("guild_id", G1)
    q = []
    assert mod.enqueue_message(trigger, "Srv #general", st, q, **kw), \
        "enqueue failed"
    assert len(q) == 1
    return q[0]


def draft_for(mod, st, qitem, text, scratchpad=None):
    """A signed outbox item answering qitem, as the worker writes it.
    The queue item goes into the queue file first: process_outbox
    refuses answers to items that are not open there."""
    _isolate_outbox(mod)
    mod.queue_edit(add=[qitem])
    mod.CHANNELS[qitem["channel_id"]] = {
        "name": "general",
        "guild_id": qitem.get("guild_id") or G1}
    body = {
        "item": qitem["message_id"], "channel_id": qitem["channel_id"],
        "reply_to": qitem["message_id"], "text": text,
        "author": qitem["author"], "author_id": qitem["author_id"],
        "channel_name": "general"}
    if scratchpad is not None:
        body["scratchpad"] = scratchpad
    with open(mod.OUTBOX_FILE, "w") as f:
        json.dump([signed(mod, st, body)], f)


def send(mod, st, item, text="Got it."):
    draft_for(mod, st, item, text)
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        mod.process_outbox(st)
    return out.getvalue()


def send_with(mod, st, item, text, scratchpad):
    draft_for(mod, st, item, text, scratchpad=scratchpad)
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        mod.process_outbox(st)
    return out.getvalue()


def sent_texts(mod):
    return [d for p, d in mod.api.posts if p.endswith("/messages")]


def channel_entries(mod, st, cid=CHAN):
    return ((st.get("scratchpads") or {}).get("channels") or {}).get(
        cid, {}).get("entries", [])


def person_entries(mod, st, gid=G1, pid="U2"):
    return ((st.get("scratchpads") or {}).get("people") or {}).get(
        f"{gid}:{pid}", {}).get("entries", [])


def write_channel_decision(mod, st, setup_id, text=None):
    """Drive one full write through the outbox: a decision entry about
    a setup message, stored once the reply goes out. Returns the
    stored entry."""
    trigger = mkmsg(CHAN, "U1", "@Hex noted, thanks", 90, mention=True)
    mod.record_history(st, CHAN, [trigger])
    item = queue_trigger(mod, st, trigger)
    send_with(mod, st, item, "Noted.",
              {"add": [{"scope": "channel",
                        "text": text or "decided: the blue bike",
                        "kind": "decision", "sources": [setup_id]}]})
    assert len(sent_texts(mod)) == 1, "the reply goes out"
    entries = channel_entries(mod, st)
    assert len(entries) == 1, "the entry is stored"
    return entries[0]


class ChannelContinuity(unittest.TestCase):
    def test_entry_written_today_is_attached_tomorrow(self):
        mod = H.load_monitor()
        st = new_state(mod)
        setup_channel(mod, CHAN)
        setup = mkmsg(CHAN, "U1", "we need to pick a bike", 1)
        trigger = mkmsg(CHAN, "U1", "@Hex which bike, red or blue?", 2,
                        mention=True)
        mod.record_history(st, CHAN, [setup, trigger])
        item = queue_trigger(mod, st, trigger)
        self.assertEqual(item["scratchpad"],
                         {"channel": [], "people": []})
        send_with(mod, st, item, "Get the blue one.",
                  {"add": [{"scope": "channel",
                            "text": "decided: the blue bike",
                            "kind": "decision",
                            "sources": [setup["id"]]}]})
        self.assertEqual(len(sent_texts(mod)), 1)
        # Tomorrow: a new question in the same channel carries it.
        trigger2 = mkmsg(CHAN, "U1",
                         "@Hex remind me what we decided?", 3,
                         mention=True)
        mod.record_history(st, CHAN, [trigger2])
        item2 = queue_trigger(mod, st, trigger2)
        self.assertEqual(len(item2["scratchpad"]["channel"]), 1)
        got = item2["scratchpad"]["channel"][0]
        self.assertEqual(got["text"], "decided: the blue bike")
        self.assertEqual(got["kind"], "decision")
        self.assertEqual(got["sources"], [setup["id"]])
        self.assertFalse(got["pinned"])

    def test_entry_not_attached_in_another_channel(self):
        mod = H.load_monitor()
        st = new_state(mod)
        setup_channel(mod, CHAN)
        setup_channel(mod, CHAN2)
        setup = mkmsg(CHAN, "U1", "we need to pick a bike", 1)
        mod.record_history(st, CHAN, [setup])
        write_channel_decision(mod, st, setup["id"])
        other = mkmsg(CHAN2, "U1", "@Hex what were we talking about?",
                      4, mention=True)
        mod.record_history(st, CHAN2, [other])
        item = queue_trigger(mod, st, other)
        self.assertEqual(item["scratchpad"],
                         {"channel": [], "people": []})

    def test_fresh_entry_expires_in_seven_days(self):
        mod = H.load_monitor()
        st = new_state(mod)
        setup_channel(mod, CHAN)
        setup = mkmsg(CHAN, "U1", "we need to pick a bike", 1)
        mod.record_history(st, CHAN, [setup])
        entry = write_channel_decision(mod, st, setup["id"])
        self.assertAlmostEqual(entry["expires"] - entry["created"],
                               7 * 24 * 3600, delta=5)


class PersonContinuity(unittest.TestCase):
    def _setup(self, memory="everything"):
        mod = load_with_memory(memory)
        st = new_state(mod)
        setup_channel(mod, CHAN)
        return mod, st

    def _write_person_entry(self, mod, st, text="U2 prefers the blue bike",
                            kind="note", person="U2"):
        said = mkmsg(CHAN, person, "I prefer the blue bike", 1)
        trigger = mkmsg(CHAN, "U1", "@Hex what does U2 think?", 2,
                        mention=True)
        mod.record_history(st, CHAN, [said, trigger])
        item = queue_trigger(mod, st, trigger)
        send_with(mod, st, item, "They like blue.",
                  {"add": [{"scope": "person", "person_id": person,
                            "text": text, "kind": kind,
                            "sources": [said["id"]]}]})
        assert len(sent_texts(mod)) == 1, "the reply goes out"
        return person_entries(mod, st, pid=person)

    def test_person_entry_surfaces_where_they_participate(self):
        mod, st = self._setup()
        entries = self._write_person_entry(mod, st)
        self.assertEqual(len(entries), 1)
        # Another question in the same channel, U2 still in the
        # conversation: the note is attached.
        trigger2 = mkmsg(CHAN, "U1", "@Hex what should we get U2?", 3,
                         mention=True)
        mod.record_history(st, CHAN, [trigger2])
        item2 = queue_trigger(mod, st, trigger2)
        people = item2["scratchpad"]["people"]
        self.assertEqual(len(people), 1)
        self.assertEqual(people[0]["person_id"], "U2")
        self.assertEqual(people[0]["entries"][0]["text"],
                         "U2 prefers the blue bike")

    def test_person_entry_absent_where_they_do_not_participate(self):
        mod, st = self._setup()
        self._write_person_entry(mod, st)
        # A different channel where U2 never spoke: no person entries.
        setup_channel(mod, CHAN2)
        other = mkmsg(CHAN2, "U3", "@Hex what is the plan?", 4,
                      mention=True)
        mod.record_history(st, CHAN2, [other])
        item = queue_trigger(mod, st, other)
        self.assertEqual(item["scratchpad"]["people"], [])

    def test_person_entry_from_another_persons_words(self):
        mod, st = self._setup()
        # U2 is in the conversation (they spoke); U1 states something
        # about U2; the entry is about U2.
        u2said = mkmsg(CHAN, "U2", "I can bring dessert", 1)
        said = mkmsg(CHAN, "U1", "U2 will bring the cake", 2)
        trigger = mkmsg(CHAN, "U1", "@Hex who brings the cake?", 3,
                        mention=True)
        mod.record_history(st, CHAN, [u2said, said, trigger])
        item = queue_trigger(mod, st, trigger)
        send_with(mod, st, item, "U2 does.",
                  {"add": [{"scope": "person", "person_id": "U2",
                            "text": "U2 brings the cake",
                            "kind": "decision", "sources": [said["id"]]}]})
        self.assertEqual(len(person_entries(mod, st)), 1)
        # U2's own pad holds it, authored by U1.
        self.assertEqual(person_entries(mod, st)[0]["author"], "userU1")

    def test_cross_guild_isolation(self):
        mod, st = self._setup()
        self._write_person_entry(mod, st)
        # Same person, same channel shape, another server: nothing.
        setup_channel(mod, CHAN_G2, gid=G2)
        other = mkmsg(CHAN_G2, "U2", "@Hex what is the plan here?", 4,
                      mention=True, guild_id=G2)
        mod.record_history(st, CHAN_G2, [other])
        item = queue_trigger(mod, st, other, guild_id=G2)
        self.assertEqual(item["scratchpad"]["people"], [])
        self.assertEqual(item["scratchpad"]["channel"], [])

    def test_dropped_draft_stores_nothing(self):
        mod = H.load_monitor()
        st = new_state(mod)
        setup_channel(mod, CHAN)
        setup = mkmsg(CHAN, "U1", "we need to pick a bike", 1)
        trigger = mkmsg(CHAN, "U1", "@Hex red or blue?", 2, mention=True)
        mod.record_history(st, CHAN, [setup, trigger])
        item = queue_trigger(mod, st, trigger)
        draft_for(mod, st, item, "Get the red one.",
                  scratchpad={"add": [{"scope": "channel",
                                       "text": "decided: red bike",
                                       "kind": "decision",
                                       "sources": [setup["id"]]}]})
        # The asker retracts while the draft is in flight.
        mod.record_history(st, CHAN, [mkmsg(CHAN, "U1", "nvm", 3)])
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            mod.process_outbox(st)
        self.assertEqual(sent_texts(mod), [])
        self.assertEqual(channel_entries(mod, st), [],
                         "a dropped draft stores nothing")


class ExpiryAndPinning(unittest.TestCase):
    def test_unpinned_entry_expires_and_is_pruned(self):
        mod = H.load_monitor()
        st = new_state(mod)
        setup_channel(mod, CHAN)
        setup = mkmsg(CHAN, "U1", "we need to pick a bike", 1)
        mod.record_history(st, CHAN, [setup])
        entry = write_channel_decision(mod, st, setup["id"])
        entry["expires"] = time.time() - 1
        trigger = mkmsg(CHAN, "U1", "@Hex what did we decide?", 3,
                        mention=True)
        mod.record_history(st, CHAN, [trigger])
        item = queue_trigger(mod, st, trigger)
        self.assertEqual(item["scratchpad"]["channel"], [],
                         "an expired entry never surfaces")
        mod.prune_scratchpads(st)
        self.assertEqual(channel_entries(mod, st), [])

    def test_pinned_entry_survives_expiry(self):
        mod = H.load_monitor()
        st = new_state(mod)
        setup_channel(mod, CHAN)
        setup = mkmsg(CHAN, "U1", "we need to pick a bike", 1)
        mod.record_history(st, CHAN, [setup])
        entry = write_channel_decision(mod, st, setup["id"])
        trigger = mkmsg(CHAN, "U1", "@Hex pin that decision", 3,
                        mention=True)
        mod.record_history(st, CHAN, [trigger])
        item = queue_trigger(mod, st, trigger)
        send_with(mod, st, item, "Pinned.",
                  {"pin": [{"scope": "channel", "id": entry["id"]}]})
        self.assertEqual(len(sent_texts(mod)), 2,
                         "the first reply and the pin reply")
        stored = channel_entries(mod, st)[0]
        self.assertTrue(stored["pinned"])
        self.assertIsNone(stored["expires"])
        # Age it a month: still attached.
        stored["created"] = time.time() - 30 * 24 * 3600
        trigger2 = mkmsg(CHAN, "U1", "@Hex what did we decide?", 4,
                         mention=True)
        mod.record_history(st, CHAN, [trigger2])
        item2 = queue_trigger(mod, st, trigger2)
        self.assertEqual(len(item2["scratchpad"]["channel"]), 1)

    def test_resolve_removes_an_open_question(self):
        mod = H.load_monitor()
        st = new_state(mod)
        setup_channel(mod, CHAN)
        setup = mkmsg(CHAN, "U1", "should we get the blue bike?", 1)
        trigger = mkmsg(CHAN, "U1", "@Hex what do you think?", 2,
                        mention=True)
        mod.record_history(st, CHAN, [setup, trigger])
        item = queue_trigger(mod, st, trigger)
        send_with(mod, st, item, "Blue, better brakes.",
                  {"add": [{"scope": "channel",
                            "text": "open: blue bike or red bike?",
                            "kind": "open-question",
                            "sources": [setup["id"]]}]})
        self.assertEqual(len(channel_entries(mod, st)), 1)
        qid = channel_entries(mod, st)[0]["id"]
        trigger2 = mkmsg(CHAN, "U1", "@Hex we got the blue one", 3,
                         mention=True)
        mod.record_history(st, CHAN, [trigger2])
        item2 = queue_trigger(mod, st, trigger2)
        send_with(mod, st, item2, "Nice.",
                  {"resolve": [{"scope": "channel", "id": qid}]})
        self.assertEqual(channel_entries(mod, st), [])

    def test_resolve_refuses_a_decision(self):
        mod = H.load_monitor()
        st = new_state(mod)
        setup_channel(mod, CHAN)
        setup = mkmsg(CHAN, "U1", "we need to pick a bike", 1)
        mod.record_history(st, CHAN, [setup])
        entry = write_channel_decision(mod, st, setup["id"])
        trigger = mkmsg(CHAN, "U1", "@Hex ok", 3, mention=True)
        mod.record_history(st, CHAN, [trigger])
        item = queue_trigger(mod, st, trigger)
        send_with(mod, st, item, "Ok.",
                  {"resolve": [{"scope": "channel",
                                "id": entry["id"]}]})
        self.assertEqual(len(sent_texts(mod)), 2,
                         "the first reply and the resolve reply")
        self.assertEqual(len(channel_entries(mod, st)), 1,
                         "a decision is not resolved away")
        self.assertTrue(any("only an open question" in r["reason"]
                            for r in st.get("scratchpad_refusals", [])))


class DMIsolation(unittest.TestCase):
    def test_dm_item_carries_no_scratchpad(self):
        mod = H.load_monitor()
        st = new_state(mod)
        dm = mkmsg("DM1", "U1", "@Hex what did we decide?", 1,
                   mention=True)
        q = []
        self.assertTrue(mod.enqueue_message(dm, "DM", st, q, dm=True))
        self.assertEqual(q[0]["scratchpad"], {"channel": [], "people": []})

    def test_dm_write_is_refused(self):
        mod = H.load_monitor()
        st = new_state(mod)
        dm = mkmsg("DM1", "U1", "@Hex remember this", 1, mention=True)
        q = []
        self.assertTrue(mod.enqueue_message(dm, "DM", st, q, dm=True))
        mod.queue_edit(add=q)
        item = {"channel_id": "DM1", "kind": "dm",
                "scratchpad": {"add": [{"scope": "channel",
                                        "text": "decided: something",
                                        "kind": "decision",
                                        "sources": [dm["id"]]}]}}
        ops, refusals = mod.scratchpad_check(
            st, item, dm["id"], mod.queue_index(st))
        self.assertEqual(ops, [])
        self.assertTrue(any("DM" in r for r in refusals))
        self.assertEqual(st.get("scratchpads"), {"channels": {},
                                                 "people": {}})

    def test_dm_source_id_is_refused(self):
        mod = H.load_monitor()
        st = new_state(mod)
        setup_channel(mod, CHAN)
        setup = mkmsg(CHAN, "U1", "we need to pick a bike", 1)
        trigger = mkmsg(CHAN, "U1", "@Hex which bike?", 2, mention=True)
        mod.record_history(st, CHAN, [setup, trigger])
        item = queue_trigger(mod, st, trigger)
        # A message id from nowhere (a DM, another server, made up):
        # not in this channel's history or archive.
        send_with(mod, st, item, "Blue.",
                  {"add": [{"scope": "channel",
                            "text": "decided: the blue bike",
                            "kind": "decision",
                            "sources": [str(BASE + 999)]}]})
        self.assertEqual(len(sent_texts(mod)), 1, "the reply goes out")
        self.assertEqual(channel_entries(mod, st), [],
                         "nothing is stored from an unknown source")
        self.assertTrue(any("not a message in this channel" in r["reason"]
                            for r in st.get("scratchpad_refusals", [])))


class RefusedWrites(unittest.TestCase):
    def test_cross_channel_write_is_refused_but_reply_goes_out(self):
        mod = H.load_monitor()
        st = new_state(mod)
        setup_channel(mod, CHAN)
        setup_channel(mod, CHAN2)
        setup = mkmsg(CHAN, "U1", "we need to pick a bike", 1)
        trigger = mkmsg(CHAN, "U1", "@Hex which bike?", 2, mention=True)
        mod.record_history(st, CHAN, [setup, trigger])
        item = queue_trigger(mod, st, trigger)
        send_with(mod, st, item, "Blue.",
                  {"add": [{"scope": "channel", "channel_id": CHAN2,
                            "text": "decided: the blue bike",
                            "kind": "decision",
                            "sources": [setup["id"]]}]})
        self.assertEqual(len(sent_texts(mod)), 1)
        self.assertEqual(channel_entries(mod, st, CHAN2), [])
        self.assertEqual(channel_entries(mod, st, CHAN), [])
        self.assertTrue(any("another channel" in r["reason"]
                            for r in st.get("scratchpad_refusals", [])))

    def test_secret_entry_is_refused(self):
        mod = H.load_monitor()
        st = new_state(mod)
        setup_channel(mod, CHAN)
        setup = mkmsg(CHAN, "U1", "we need to pick a bike", 1)
        trigger = mkmsg(CHAN, "U1", "@Hex which bike?", 2, mention=True)
        mod.record_history(st, CHAN, [setup, trigger])
        item = queue_trigger(mod, st, trigger)
        fake_token = ("MTIzNDU2Nzg5MDEyMzQ1Njc4.Gabcde."
                      "abcdefghijklmnopqrstuvwxyz123456")
        send_with(mod, st, item, "Blue.",
                  {"add": [{"scope": "channel",
                            "text": "the token is " + fake_token,
                            "kind": "note", "sources": [setup["id"]]}]})
        self.assertEqual(len(sent_texts(mod)), 1)
        self.assertEqual(channel_entries(mod, st), [])
        self.assertTrue(any("secret" in r["reason"]
                            for r in st.get("scratchpad_refusals", [])))

    def test_duplicate_add_is_refused(self):
        mod = H.load_monitor()
        st = new_state(mod)
        setup_channel(mod, CHAN)
        setup = mkmsg(CHAN, "U1", "we need to pick a bike", 1)
        mod.record_history(st, CHAN, [setup])
        write_channel_decision(mod, st, setup["id"])
        trigger = mkmsg(CHAN, "U1", "@Hex same again", 3, mention=True)
        mod.record_history(st, CHAN, [trigger])
        item = queue_trigger(mod, st, trigger)
        send_with(mod, st, item, "Already noted.",
                  {"add": [{"scope": "channel",
                            "text": "decided: the blue bike",
                            "kind": "decision",
                            "sources": [setup["id"]]}]})
        self.assertEqual(len(channel_entries(mod, st)), 1)
        self.assertTrue(any("duplicate" in r["reason"]
                            for r in st.get("scratchpad_refusals", [])))

    def test_person_entry_for_a_non_participant_is_refused(self):
        mod = load_with_memory("everything")
        st = new_state(mod)
        setup_channel(mod, CHAN)
        setup = mkmsg(CHAN, "U1", "we need to pick a bike", 1)
        trigger = mkmsg(CHAN, "U1", "@Hex which bike?", 2, mention=True)
        mod.record_history(st, CHAN, [setup, trigger])
        item = queue_trigger(mod, st, trigger)
        send_with(mod, st, item, "Blue.",
                  {"add": [{"scope": "person", "person_id": "U9",
                            "text": "U9 likes blue",
                            "kind": "note", "sources": [setup["id"]]}]})
        self.assertEqual(len(sent_texts(mod)), 1)
        self.assertEqual(person_entries(mod, st, pid="U9"), [])
        self.assertTrue(any("not in this conversation" in r["reason"]
                            for r in st.get("scratchpad_refusals", [])))


class PrivacyGating(unittest.TestCase):
    def _read(self, mod, st, level, participants=("U2",)):
        return mod.scratchpad_for_conversation(
            st, CHAN, G1, False, list(participants), level)

    def test_friends_level_withholds_sensitive_person_entries(self):
        mod = load_with_memory("everything")
        st = new_state(mod)
        setup_channel(mod, CHAN)
        said = mkmsg(CHAN, "U2", "I started therapy", 1)
        trigger = mkmsg(CHAN, "U1", "@Hex noted", 2, mention=True)
        mod.record_history(st, CHAN, [said, trigger])
        item = queue_trigger(mod, st, trigger)
        send_with(mod, st, item, "Noted.",
                  {"add": [
                      {"scope": "person", "person_id": "U2",
                       "text": "U2 started therapy for anxiety",
                       "kind": "note", "sources": [said["id"]]},
                      {"scope": "person", "person_id": "U2",
                       "text": "U2 prefers the blue bike",
                       "kind": "note", "sources": [said["id"]]},
                      {"scope": "person", "person_id": "U2",
                       "text": "U2's salary is $120k a year",
                       "kind": "note", "sources": [said["id"]]},
                      {"scope": "person", "person_id": "U2",
                       "text": "U2 has a dentist appointment Tuesday",
                       "kind": "note", "sources": [said["id"]]},
                  ]})
        self.assertEqual(len(person_entries(mod, st)), 4,
                         "storage does not filter by level")
        got = self._read(mod, st, "friends")
        kept = [e["text"] for p in got["people"] for e in p["entries"]]
        self.assertEqual(kept, ["U2 prefers the blue bike"])
        got = self._read(mod, st, "everything")
        self.assertEqual(len([e for p in got["people"]
                              for e in p["entries"]]), 4)
        got = self._read(mod, st, "public-only")
        kept = [e["text"] for p in got["people"] for e in p["entries"]]
        self.assertEqual(kept, ["U2 prefers the blue bike"])

    def test_nothing_level_hides_person_entries_not_channel(self):
        mod = load_with_memory("nothing")
        st = new_state(mod)
        setup_channel(mod, CHAN)
        setup = mkmsg(CHAN, "U1", "we need to pick a bike", 1)
        said = mkmsg(CHAN, "U2", "I prefer the blue bike", 5)
        trigger = mkmsg(CHAN, "U1", "@Hex noted", 2, mention=True)
        mod.record_history(st, CHAN, [setup, said, trigger])
        item = queue_trigger(mod, st, trigger)
        send_with(mod, st, item, "Noted.",
                  {"add": [
                      {"scope": "channel",
                       "text": "decided: the blue bike",
                       "kind": "decision", "sources": [setup["id"]]},
                      {"scope": "person", "person_id": "U2",
                       "text": "U2 prefers the blue bike",
                       "kind": "note", "sources": [said["id"]]},
                  ]})
        self.assertEqual(len(person_entries(mod, st)), 1,
                         "stored, just not surfaced under nothing")
        trigger2 = mkmsg(CHAN, "U1", "@Hex what do we know?", 3,
                         mention=True)
        mod.record_history(st, CHAN, [trigger2])
        item2 = queue_trigger(mod, st, trigger2)
        self.assertEqual(len(item2["scratchpad"]["channel"]), 1,
                         "the channel's own notes still surface")
        self.assertEqual(item2["scratchpad"]["people"], [])


class CapsAndPruning(unittest.TestCase):
    def _fill_pad(self, st, n=20):
        now = time.time()
        entries = [{"id": f"e{i:02d}", "text": f"note {i}",
                    "kind": "note", "sources": [str(BASE + 1)],
                    "author": "userU1", "author_id": "U1",
                    "created": now - (n - i), "expires": now + 100000,
                    "pinned": False} for i in range(n)]
        st.setdefault("scratchpads", {"channels": {}, "people": {}})
        st["scratchpads"]["channels"][CHAN] = {
            "entries": entries, "touched": now}

    def test_pad_cap_evicts_oldest_unpinned(self):
        mod = H.load_monitor()
        st = new_state(mod)
        setup_channel(mod, CHAN)
        setup = mkmsg(CHAN, "U1", "we need to pick a bike", 1)
        mod.record_history(st, CHAN, [setup])
        self._fill_pad(st)
        trigger = mkmsg(CHAN, "U1", "@Hex one more note", 2,
                        mention=True)
        mod.record_history(st, CHAN, [trigger])
        item = queue_trigger(mod, st, trigger)
        send_with(mod, st, item, "Noted.",
                  {"add": [{"scope": "channel",
                            "text": "note 20", "kind": "note",
                            "sources": [setup["id"]]}]})
        entries = channel_entries(mod, st)
        self.assertEqual(len(entries), 20)
        self.assertEqual(entries[0]["text"], "note 1",
                         "the oldest unpinned goes first")
        self.assertEqual(entries[-1]["text"], "note 20")

    def test_per_item_op_cap(self):
        mod = H.load_monitor()
        st = new_state(mod)
        setup_channel(mod, CHAN)
        setup = mkmsg(CHAN, "U1", "we need to pick a bike", 1)
        trigger = mkmsg(CHAN, "U1", "@Hex note all of this", 2,
                        mention=True)
        mod.record_history(st, CHAN, [setup, trigger])
        item = queue_trigger(mod, st, trigger)
        send_with(mod, st, item, "Noted.",
                  {"add": [{"scope": "channel", "text": f"note {i}",
                            "kind": "note", "sources": [setup["id"]]}
                           for i in range(6)]})
        self.assertEqual(len(channel_entries(mod, st)), 5)
        self.assertTrue(any("too many add ops" in r["reason"]
                            for r in st.get("scratchpad_refusals", [])))

    def test_attach_caps(self):
        mod = H.load_monitor()
        st = new_state(mod)
        setup_channel(mod, CHAN)
        setup = mkmsg(CHAN, "U1", "we need to pick a bike", 1)
        mod.record_history(st, CHAN, [setup])
        self._fill_pad(st)
        trigger = mkmsg(CHAN, "U1", "@Hex what do we know?", 2,
                        mention=True)
        mod.record_history(st, CHAN, [trigger])
        item = queue_trigger(mod, st, trigger)
        self.assertEqual(len(item["scratchpad"]["channel"]), 10,
                         "at most 10 channel entries per run")


class SweepNeverResurrects(unittest.TestCase):
    def test_expired_entry_is_not_resurrected_by_the_sweep(self):
        mod = H.load_monitor()
        st = new_state(mod)
        setup_channel(mod, CHAN)
        setup = mkmsg(CHAN, "U1", "we need to pick a bike", 1)
        mod.record_history(st, CHAN, [setup])
        entry = write_channel_decision(mod, st, setup["id"])
        entry["expires"] = time.time() - 1
        # A fresh mention (600s old: past the 240s grace, inside the
        # 6h sweep window) that the sweep finds unanswered.
        trigger = H.msg(CHAN, "U1", "@Hex what did we decide?",
                        mention=True)
        mod.api.msgs[CHAN] = [trigger]
        mod.CHANNELS = {CHAN: chan()}
        q = []
        mod.sweep_mentions(st, q, mod.CHANNELS)
        # The sweep requeues the lost mention — and the requeued item
        # carries no scratchpad: the expired entry stays dead.
        self.assertEqual(len(q), 1)
        self.assertEqual(q[0]["scratchpad"], {"channel": [], "people": []})


if __name__ == "__main__":
    unittest.main()
