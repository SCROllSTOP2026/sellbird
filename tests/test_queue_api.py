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
