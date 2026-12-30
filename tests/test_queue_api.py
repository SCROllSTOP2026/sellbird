"""Queue API: another system hands Sellbird finished, approved emails."""

import os
import tempfile
from datetime import UTC, datetime, timedelta

import pytest
import pytest_asyncio
from fastapi.testclient import TestClient

from sellbird import queue_api
from sellbird.integrations.mail_provider import InboundMessage
from sellbird.state import StateManager
from tests.test_outbox_native import FakeProvider, make_sender

TOKEN = "t" * 40


@pytest_asyncio.fixture
async def state():
    with tempfile.TemporaryDirectory() as tmpdir:
        sm = StateManager(os.path.join(tmpdir, "test.db"))
        await sm.init_db()
        yield sm


def _past(minutes=5):
    return (datetime.now(UTC) - timedelta(minutes=minutes)).isoformat()


async def _queue(state, ref="lead_1", step=1, to="pat@example.com", **kw):
    return await queue_api.queue_email(
        state, ref=ref, to=to, subject="A question", body="Plain text body.",
        step=step, send_after=kw.pop("send_after", _past()), **kw)


@pytest.mark.asyncio
async def test_queue_is_approved_verified_and_idempotent(state):
    first = await _queue(state)
    again = await _queue(state)
    assert first["duplicate"] is False
    assert again == {"id": first["id"], "duplicate": True}
    items = await state.get_outbox(status="approved")
    assert [i["id"] for i in items] == [first["id"]]
    assert items[0]["kind"] == "sequence"
    prospect = await state.get_prospect(items[0]["prospect_id"])
    assert prospect.email_status == "verified"


@pytest.mark.asyncio
async def test_a_ref_cannot_switch_recipient(state):
    await _queue(state)
    with pytest.raises(queue_api.QueueRefused):
        await _queue(state, to="other@example.com", step=2)


@pytest.mark.asyncio
@pytest.mark.parametrize("bad", [
    {"to": "not-an-address"},
    {"step": 0},
    {"send_after": "tomorrow"},
    {"ref": "has space"},
    {"mailbox": "unknown@example.net"},
])
async def test_bad_requests_are_refused(state, bad):
    with pytest.raises(queue_api.QueueRefused):
        await _queue(state, **bad)


@pytest.mark.asyncio
async def test_cancel_stops_everything_queued_for_the_ref(state):
    await _queue(state, step=1)
    await _queue(state, step=2)
    assert await queue_api.cancel_ref(state, "lead_1") == 2
    assert await state.get_outbox(status="approved") == []
    assert await queue_api.cancel_ref(state, "never_seen") == 0


@pytest.mark.asyncio
async def test_queued_email_goes_out_through_the_normal_sender(state):
    await _queue(state)
    provider = FakeProvider()
    sender = make_sender(state, provider, require_approval=True)
    await sender.run()
    assert [s["to"] for s in provider.sent] == ["pat@example.com"]


@pytest.mark.asyncio
async def test_a_reply_cancels_queued_follow_ups_and_is_stored_once(state):
    await _queue(state, step=1, send_after=(datetime.now(UTC) + timedelta(days=1)).isoformat())
    reply = InboundMessage(provider_id="r1", from_email="Pat@Example.com", subject="Re: A question",
                           body="Not for us, thanks.", thread_ref="t1")
    assert await queue_api.store_inbound(state, "box@example.net", [reply, reply]) == 1
    assert await queue_api.store_inbound(state, "box@example.net", [reply]) == 0
    assert await state.get_outbox(status="approved") == []
    page = await queue_api.inbound_since(state, 0)
    assert [i["provider_id"] for i in page["items"]] == ["r1"]
    assert (await queue_api.inbound_since(state, page["cursor"]))["items"] == []


@pytest.mark.asyncio
async def test_api_needs_the_token(state):
    app = queue_api.build_app(state, TOKEN)
    client = TestClient(app)
    assert client.get("/health").status_code == 200
    assert client.get("/v1/replies").status_code == 401
    assert client.get("/v1/replies", headers={"Authorization": "Bearer wrong"}).status_code == 401
    ok = client.get("/v1/replies", headers={"Authorization": f"Bearer {TOKEN}"})
    assert ok.status_code == 200 and ok.json() == {"items": [], "cursor": 0}


@pytest.mark.asyncio
async def test_api_queue_and_cancel(state):
    client = TestClient(queue_api.build_app(state, TOKEN))
    auth = {"Authorization": f"Bearer {TOKEN}"}
    body = {"ref": "lead_9", "to": "sam@example.com", "subject": "Hi", "body": "Text.",
            "step": 1, "send_after": _past()}
    created = client.post("/v1/queue", json=body, headers=auth)
    assert created.status_code == 200 and created.json()["duplicate"] is False
    bad = client.post("/v1/queue", json={**body, "to": "nope"}, headers=auth)
    assert bad.status_code == 422
    assert client.post("/v1/cancel", json={"ref": "lead_9"}, headers=auth).json() == {"cancelled": 1}


def test_a_short_token_refuses_to_start():
    with pytest.raises(RuntimeError):
        queue_api.build_app(None, "short")


@pytest.mark.asyncio
async def test_main_inbox_address_queues_without_a_mailbox_row(state):
    result = await _queue(state, ref="lead_main", mailbox="Sender@Example.com",
                          main_mailbox="sender@example.com")
    assert result["duplicate"] is False


@pytest.mark.asyncio
async def test_unknown_mailbox_is_still_refused(state):
    with pytest.raises(queue_api.QueueRefused):
        await _queue(state, ref="lead_other", mailbox="other@example.com",
                     main_mailbox="sender@example.com")


def test_log_lines_never_carry_addresses():
    import logging
    record = logging.LogRecord("sellbird.sender", logging.INFO, __file__, 1,
                               "Sender: sent step %s to %s via gmail.", (1, "pat@example.com"), None)
    assert queue_api.RedactAddresses().filter(record) is True
    assert record.getMessage() == "Sender: sent step 1 to <address> via gmail."


def _soon(minutes=30):
    return (datetime.now(UTC) + timedelta(minutes=minutes)).isoformat()


@pytest.mark.asyncio
async def test_status_reports_what_became_of_an_email(state):
    assert (await queue_api.email_status(state, "lead_1", 1))["status"] == "unknown"
    await _queue(state)
    assert (await queue_api.email_status(state, "lead_1", 1))["status"] == "queued"
    await make_sender(state, FakeProvider(), require_approval=True).run()
    after = await queue_api.email_status(state, "lead_1", 1)
    assert after["status"] == "sent" and after["thread_ref"] == "t1"
    assert datetime.fromisoformat(after["sent_at"]).tzinfo is not None
    assert "example.com" not in str(after)


@pytest.mark.asyncio
async def test_a_recalled_email_can_be_queued_again_but_a_cancelled_one_cannot(state):
    first = await _queue(state)
    assert (await queue_api.recall_email(state, "lead_1", 1))["status"] == "returned"
    provider = FakeProvider()
    await make_sender(state, provider, require_approval=True).run()
    assert provider.sent == []
    assert await _queue(state) == {"id": first["id"], "duplicate": False}
    await queue_api.cancel_ref(state, "lead_1")
    assert (await queue_api.email_status(state, "lead_1", 1))["status"] == "cancelled"
    assert (await _queue(state))["duplicate"] is True
    await make_sender(state, provider, require_approval=True).run()
    assert provider.sent == []


@pytest.mark.asyncio
async def test_a_sent_email_cannot_be_recalled(state):
    await _queue(state)
    await make_sender(state, FakeProvider(), require_approval=True).run()
    assert (await queue_api.recall_email(state, "lead_1", 1))["status"] == "sent"
    assert (await _queue(state))["duplicate"] is True


@pytest.mark.asyncio
async def test_an_expired_email_is_returned_not_sent(state):
    await _queue(state, ref="late", to="late@example.com", expires_at=_past(1))
    await _queue(state, ref="fine", to="fine@example.com", expires_at=_soon())
    assert await queue_api.expire_due(state) == 1
    provider = FakeProvider()
    await make_sender(state, provider, require_approval=True).run()
    assert [s["to"] for s in provider.sent] == ["fine@example.com"]
    assert (await queue_api.email_status(state, "late", 1))["status"] == "returned"
    # Queued again without an expiry, the old one no longer counts.
    assert (await _queue(state, ref="late", to="late@example.com"))["duplicate"] is False
    assert await queue_api.expire_due(state) == 0


@pytest.mark.asyncio
async def test_hold_stops_sending_and_lifts_only_itself(state):
    from sellbird.agents.sender import KILL_SWITCH_KEY
    await _queue(state)
    provider = FakeProvider()
    assert await queue_api.set_hold(state, True) is True
    await make_sender(state, provider, require_approval=True).run()
    assert provider.sent == []
    assert await queue_api.set_hold(state, False) is False
    await state.set_setting(KILL_SWITCH_KEY, "bounce rate too high")
    assert await queue_api.set_hold(state, True) is True
    assert await queue_api.set_hold(state, False) is True
    assert await state.get_setting(KILL_SWITCH_KEY) == "bounce rate too high"


@pytest.mark.asyncio
async def test_a_hold_mid_cycle_stops_the_rest(state):
    for i in range(3):
        await _queue(state, ref=f"lead_{i}", to=f"pat{i}@co{i}.example.com")

    class HoldsAfterOne(FakeProvider):
        async def send_email(self, *a, **kw):
            result = await super().send_email(*a, **kw)
            await queue_api.set_hold(state, True)
            return result

    provider = HoldsAfterOne()
    await make_sender(state, provider, require_approval=True).run()
    assert len(provider.sent) == 1


@pytest.mark.asyncio
async def test_status_recall_and_hold_over_http(state):
    client = TestClient(queue_api.build_app(state, TOKEN))
    head = {"Authorization": f"Bearer {TOKEN}"}
    await _queue(state)
    emails = {"emails": [{"ref": "lead_1", "step": 1}, {"ref": "lead_2", "step": 1}]}
    assert client.post("/v1/status", json=emails).status_code == 401
    got = client.post("/v1/status", json=emails, headers=head).json()["emails"]
    assert [e["status"] for e in got] == ["queued", "unknown"]
    got = client.post("/v1/recall", json=emails, headers=head).json()["emails"]
    assert [e["status"] for e in got] == ["returned", "unknown"]
    assert client.post("/v1/hold", json={"held": True}, headers=head).json() == {"held": True}


# ── Answers a person wrote (/v1/reply) ──

class HtmlProvider(FakeProvider):
    carries_html = True

    async def send_email(self, to_email, subject, body, thread_ref="", in_reply_to="",
                         html="", from_name=""):
        result = await super().send_email(to_email, subject, body, thread_ref, in_reply_to)
        self.sent[-1].update(html=html, from_name=from_name)
        return result


BOX = "box@example.net"


async def _inbound(state, provider_id="r1", **kw):
    message = InboundMessage(**{
        "provider_id": provider_id, "from_email": "Pat@Example.com", "subject": "Re: A question",
        "body": "Tell me more.", "message_id": f"<{provider_id}@example.com>",
        "thread_ref": "t1", **kw})
    await queue_api.store_inbound(state, BOX, [message])


async def _answer(state, id="a1", **kw):
    return await queue_api.queue_reply(state, **{
        "id": id, "mailbox": BOX, "provider_id": "r1", "to": "pat@example.com",
        "body": "Congratulations! Tuesday at 2pm \u2013 does that work?", "main_mailbox": BOX, **kw})


def _sender(state, provider):
    sender = make_sender(state, provider, require_approval=True)
    sender.presentation = lambda item: queue_api.reply_presentation(state, item)
    return sender


@pytest.mark.asyncio
async def test_an_answer_goes_out_in_the_same_thread_with_its_html(state):
    await _inbound(state)
    first = await _answer(state, html="<p>Hello</p>", from_name="Sam Example")
    assert await _answer(state) == {"id": first["id"], "duplicate": True}
    provider = HtmlProvider()
    await _sender(state, provider).run()
    [sent] = provider.sent
    assert (sent["to"], sent["subject"]) == ("pat@example.com", "Re: A question")
    assert (sent["thread_ref"], sent["in_reply_to"]) == ("t1", "<r1@example.com>")
    assert (sent["html"], sent["from_name"]) == ("<p>Hello</p>", "Sam Example")
    # As typed: no cold-email footer, and the writing rules for models don't hold it.
    assert sent["body"] == "Congratulations! Tuesday at 2pm \u2013 does that work?"
    status = await queue_api.reply_status(state, "a1")
    assert status["status"] == "sent" and status["wrote_again"] is False


@pytest.mark.asyncio
async def test_a_queued_email_goes_out_under_the_name_given(state):
    await _queue(state, from_name="Sam\r\nExample")
    await _queue(state, ref="lead_2", to="lee@example.com")
    provider = HtmlProvider()
    await _sender(state, provider).run()
    # Without one, the inbox's own name is used. Cold email never gets html.
    assert sorted((s["to"], s["from_name"], s["html"]) for s in provider.sent) == [
        ("lee@example.com", "", ""), ("pat@example.com", "Sam Example", "")]


@pytest.mark.asyncio
async def test_a_queued_email_under_a_name_still_goes_from_other_inboxes(state):
    await _queue(state, from_name="Sam Example")
    provider = FakeProvider()
    await _sender(state, provider).run()
    assert [s["to"] for s in provider.sent] == ["pat@example.com"]


@pytest.mark.asyncio
async def test_an_inbox_without_html_sends_the_plain_text(state):
    await _inbound(state)
    await _answer(state, html="<p>Hello</p>")
    provider = FakeProvider()
    await _sender(state, provider).run()
    assert len(provider.sent) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("bad", [
    {"to": "someone.else@example.com"},
    {"provider_id": "never-seen"},
    {"mailbox": "other@example.net"},
    {"body": " "},
    {"html": "x" * (queue_api.MAX_HTML + 1)},
])
async def test_an_answer_only_goes_to_whoever_wrote(state, bad):
    await _inbound(state)
    with pytest.raises(queue_api.QueueRefused):
        await _answer(state, **bad)
    assert await state.get_outbox(status="approved") == []


@pytest.mark.asyncio
async def test_a_bounce_cannot_be_answered(state):
    await _inbound(state, is_bounce=True)
    with pytest.raises(queue_api.QueueRefused):
        await _answer(state)


@pytest.mark.asyncio
async def test_a_newer_email_from_them_stops_the_answer(state):
    await _inbound(state)
    await _answer(state)
    await _inbound(state, "r2", body="Please stop emailing me.")
    provider = HtmlProvider()
    await _sender(state, provider).run()
    assert provider.sent == []
    status = await queue_api.reply_status(state, "a1")
    assert status["status"] == "cancelled" and status["wrote_again"] is True
    with pytest.raises(queue_api.WroteAgain):
        await _answer(state, id="a2")


@pytest.mark.asyncio
async def test_hold_suppression_expiry_and_cancel_stop_an_answer(state):
    provider = HtmlProvider()
    await _inbound(state)
    await _answer(state)
    await queue_api.set_hold(state, True)
    await _sender(state, provider).run()
    assert (await queue_api.reply_status(state, "a1"))["status"] == "queued"
    await queue_api.set_hold(state, False)
    assert (await queue_api.cancel_reply(state, "a1"))["status"] == "cancelled"

    await _answer(state, id="a2", expires_at=_past())
    await queue_api.expire_due(state)
    assert (await queue_api.reply_status(state, "a2"))["status"] == "returned"

    await _answer(state, id="a3")
    await state.add_suppression("address", "pat@example.com", "opted_out")
    await _sender(state, provider).run()
    assert (await queue_api.reply_status(state, "a3"))["status"] == "cancelled"
    assert provider.sent == []


@pytest.mark.asyncio
async def test_cancelling_a_lead_takes_back_its_answer(state):
    await _queue(state, ref="lead_1")
    await _inbound(state)
    await _answer(state)
    assert await queue_api.cancel_ref(state, "lead_1") == 1
    assert (await queue_api.reply_status(state, "a1"))["status"] == "cancelled"


@pytest.mark.asyncio
async def test_answers_over_http(state):
    client = TestClient(queue_api.build_app(state, TOKEN))
    auth = {"Authorization": f"Bearer {TOKEN}"}
    await _inbound(state)
    body = {"id": "a1", "mailbox": BOX, "provider_id": "r1", "to": "pat@example.com", "body": "Hi."}
    assert client.post("/v1/reply", json=body).status_code == 401
    # Not a connected inbox: the main one is only known with an engine.
    assert client.post("/v1/reply", json=body, headers=auth).status_code == 422
    await _answer(state)
    got = client.post("/v1/reply/status", json={"ids": ["a1", "zz"]}, headers=auth).json()["replies"]
    assert [(r["id"], r["status"]) for r in got] == [("a1", "queued"), ("zz", "unknown")]
    assert client.post("/v1/reply/cancel", json={"id": "a1"}, headers=auth).json()["status"] == "cancelled"


# ── Which inbox and thread a follow-up uses ──

@pytest_asyncio.fixture
async def two_inboxes(state, monkeypatch):
    """Two connected inboxes beside the main one, and the engine's sender."""
    from sellbird import mailboxes
    from tests.test_mailboxes import Box, add_inbox, sender_for

    class ThreadBox(Box):
        async def send_email(self, to_email, subject, body, thread_ref="", in_reply_to="", **_):
            result = await super().send_email(to_email, subject, body, thread_ref, in_reply_to)
            self.sent[-1]["thread_ref"] = thread_ref
            return result

    main = ThreadBox("main@example.com")
    made = {main.address: main}
    monkeypatch.setattr(mailboxes, "build_provider", lambda row, **_: made.setdefault(
        row["address"], ThreadBox(row["address"])))
    store = mailboxes.MailboxStore(db_path=state.db_path)
    for address in ("one@example.net", "two@example.org"):
        await add_inbox(store, address)
        made[address] = ThreadBox(address)
    sender = sender_for(state, main)
    sender.threading = lambda item: queue_api.follow_up_thread(state, item)
    return made, sender


async def _sent_days_ago(state, item_id, days=4):
    when = (datetime.now(UTC) - timedelta(days=days)).replace(tzinfo=None).isoformat()
    await state.update_outbox_item(item_id, sent_at=when, send_at=when)


@pytest.mark.asyncio
@pytest.mark.parametrize("second,box,threaded", [
    ({"mailbox": "one@example.net"}, "one@example.net", True),
    ({}, "one@example.net", True),
    ({"mailbox": "two@example.org"}, "two@example.org", False),
    ({"mailbox": "main@example.com", "main_mailbox": "main@example.com"},
     "main@example.com", False),
])
async def test_a_follow_up_threads_only_in_the_inbox_that_sent_the_last(
        state, two_inboxes, second, box, threaded):
    made, sender = two_inboxes
    first = await _queue(state, mailbox="one@example.net")
    await sender.run()
    [opener] = made["one@example.net"].sent
    assert not opener["thread_ref"] and not opener["in_reply_to"]
    await _sent_days_ago(state, first["id"])
    await _queue(state, step=2, **second)
    await sender.run()
    sent = made[box].sent[-1]
    assert sum(len(b.sent) for b in made.values()) == 2
    row = (await queue_api.email_status(state, "lead_1", 1))
    if threaded:
        assert sent["thread_ref"] == row["thread_ref"] != ""
        assert sent["in_reply_to"] == row["message_id"] != ""
    else:
        assert not sent["thread_ref"] and not sent["in_reply_to"]


@pytest.mark.asyncio
async def test_a_queued_email_waits_for_its_inbox_and_never_moves(state, two_inboxes):
    made, sender = two_inboxes
    await _queue(state, mailbox="one@example.net")
    made["one@example.net"].configured = False
    await sender.run()
    assert all(b.sent == [] for b in made.values())
    assert (await queue_api.email_status(state, "lead_1", 1))["status"] == "queued"
    made["one@example.net"].configured = True
    await sender.run()
    assert len(made["one@example.net"].sent) == 1
