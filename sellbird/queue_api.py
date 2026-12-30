"""Queue API: let another system hand Sellbird finished, approved emails.

Some teams write and approve their cold email elsewhere and want Sellbird
only for what it does best: sending from their own inboxes with pacing,
send windows, caps, the pre-send gate, threading, and reading what comes
back. This module is that path. It is off unless you run it:

    SELLBIRD_QUEUE_API_TOKEN=<32+ random characters> python -m sellbird.queue_api

It serves these calls, each needing ``Authorization: Bearer <token>``:

    POST /v1/queue     one email for one recipient (one step of a sequence)
    POST /v1/cancel    cancel everything still queued for a caller ref, for good
    POST /v1/status    what became of each email: queued, sent (when, thread), failed
    POST /v1/recall    take back emails that haven't left; they may be queued again
    POST /v1/hold      stop all sending at once, or lift that stop
    POST /v1/reply     answer one inbound email, in its thread, from its inbox
    POST /v1/reply/status  what became of each answer
    POST /v1/reply/cancel  take back one answer that hasn't left, for good
    GET  /v1/replies   inbound mail read since a cursor
    GET  /v1/mailboxes each inbox: address, today's sends, cap, pause, warm-up start
    POST /v1/mailboxes/connect-link  a single-use hosted Gmail sign-in link
    POST /v1/mailboxes/consent-links  one Google consent link per named mailbox

and runs a loop that reads every inbox, then sends what's due through the
normal Sender. Nothing here writes or classifies email, and nothing calls a
model: the caller owns copy, approval and reply handling. Every email it
queues is approved by the caller, so it goes out on the normal checks
(suppression, stop-on-reply, the gate, windows, caps) without waiting in
the Outbox.

An email may carry ``expires_at``. One that hasn't left by then is taken back
instead of sent, so a caller that stops running never leaves email behind
that goes out late. A recalled or expired email can be queued again; a
cancelled one can't.

Each email carries the caller's own reference (``ref``), one per recipient.
Steps for the same ref chain as one sequence: a follow-up waits for the
step before it and leaves in the same thread, from the same inbox unless it
names another. One queued on another inbox starts a new thread there, since
nobody can reply into a conversation another mailbox had. An email never
moves to an inbox its caller didn't choose: it waits for the one it is on.

A reply from someone with queued email cancels it at once (stop-on-reply),
before the caller has even read the reply.

``/v1/reply`` is for an answer a person wrote. It can only go to whoever sent
the inbound email it names, so it can't be used to write to anyone new. It may
carry its own ``html`` (a designed signature, say) and ``from_name``. It isn't
cold email: no footer is added and no cold cap or send window applies. The
hold, the never-email list and stop-on-reply all do: if they write again
before it leaves, it is cancelled, so the caller reads that first.

Listen address: ``SELLBIRD_QUEUE_API_HOST`` (default ``::``, all
interfaces, for a private network) and ``PORT`` (default 8080). Never put
this on a public address: the token is the only lock.

Hosted Gmail sign-in (``sellbird.hosted_signin``) starts beside it on
``SELLBIRD_SIGNIN_PORT`` (default 8081, on ``SELLBIRD_SIGNIN_HOST``,
default 0.0.0.0) when GMAIL_CLIENT_ID,
GMAIL_CLIENT_SECRET, SELLBIRD_SIGNIN_URL and SELLBIRD_SIGNIN_ADDRESS are all
set. Only that port belongs on a public address.
"""

from __future__ import annotations

import asyncio
import hmac
import logging
import os
import re
from dataclasses import asdict, dataclass
from datetime import UTC, datetime

import aiosqlite
from pydantic import BaseModel, Field

from sellbird.gate import MANUAL_KIND, pre_send_check
from sellbird.mailboxes import QUEUE_API_CAMPAIGN
from sellbird.models.prospect import Prospect
from sellbird.state import StateManager

logger = logging.getLogger("sellbird.queue_api")

TOKEN_ENV = "SELLBIRD_QUEUE_API_TOKEN"
MIN_TOKEN_LENGTH = 32
REF_KEY = "queue_api_ref:"
CAMPAIGN_PREFIX = QUEUE_API_CAMPAIGN
SOURCE = "queue_api"
CANCEL_REASON = "cancelled by the queue API caller"
REPLY_STOP_REASON = "stop_on_reply"
RECALL_REASON = "recalled by the queue API caller"
EXPIRED_REASON = "expired before it was sent"
# Not sent and not refused: the caller may queue the same step again.
REQUEUEABLE = (RECALL_REASON, EXPIRED_REASON)
HOLD_REASON = "held by the queue API caller"
MAX_SUBJECT = 200
MAX_BODY = 20_000
MAX_HTML = 100_000
REPLY_PREFIX = "queue_api_reply:"

INBOUND_TABLE = """
CREATE TABLE IF NOT EXISTS queue_api_inbound (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    provider_id TEXT NOT NULL,
    mailbox TEXT NOT NULL DEFAULT '',
    from_email TEXT NOT NULL DEFAULT '',
    subject TEXT NOT NULL DEFAULT '',
    body TEXT NOT NULL DEFAULT '',
    message_id TEXT NOT NULL DEFAULT '',
    in_reply_to TEXT NOT NULL DEFAULT '',
    thread_ref TEXT NOT NULL DEFAULT '',
    received TEXT NOT NULL DEFAULT '',
    is_bounce INTEGER NOT NULL DEFAULT 0,
    read_at TEXT NOT NULL,
    UNIQUE (mailbox, provider_id)
)
"""

EXPIRY_TABLE = """
CREATE TABLE IF NOT EXISTS queue_api_expiry (
    item_id TEXT PRIMARY KEY,
    expires_at TEXT NOT NULL
)
"""


NAME_TABLE = """
CREATE TABLE IF NOT EXISTS queue_api_from_name (
    item_id TEXT PRIMARY KEY,
    from_name TEXT NOT NULL
)
"""


REPLY_TABLE = """
CREATE TABLE IF NOT EXISTS queue_api_reply (
    id TEXT PRIMARY KEY,
    html TEXT NOT NULL DEFAULT '',
    from_name TEXT NOT NULL DEFAULT ''
)
"""


class QueueRefused(ValueError):
    """The request can't be queued. The message is safe to return."""


class WroteAgain(QueueRefused):
    """There is a newer email from them, which should be read first."""


def _utcnow() -> datetime:
    return datetime.now(UTC).replace(tzinfo=None)


def _clean_ref(ref: str) -> str:
    ref = (ref or "").strip()
    if not ref or len(ref) > 120 or any(c.isspace() for c in ref):
        raise QueueRefused("ref must be 1 to 120 characters with no spaces")
    return ref


def _send_at(value: str, name: str = "send_after") -> str:
    """ISO time, stored as naive UTC like the rest of the outbox."""
    try:
        when = datetime.fromisoformat(value)
    except (AttributeError, ValueError):
        raise QueueRefused(f"{name} must be an ISO 8601 time") from None
    if when.tzinfo is not None:
        when = when.astimezone(UTC).replace(tzinfo=None)
    return when.isoformat()


async def prospect_for_ref(state: StateManager, ref: str) -> str:
    return await state.get_setting(REF_KEY + _clean_ref(ref))


async def queue_email(
    state: StateManager,
    *,
    ref: str,
    to: str,
    subject: str,
    body: str,
    step: int,
    send_after: str,
    mailbox: str = "",
    first_name: str = "",
    last_name: str = "",
    company: str = "",
    expires_at: str = "",
    from_name: str = "",
    main_mailbox: str = "",
) -> dict:
    """Queue one approved email. Returns {"id", "duplicate"}.

    ``from_name`` is who it is shown as coming from (Gmail inboxes); left out,
    it is the inbox's own name.

    The recipient must already be checked by the caller: the address is
    stored as verified. A second call for the same ref and step returns the
    first one's id and queues nothing, unless that one was recalled or
    expired unsent: then it is queued afresh with what is given now.
    """
    ref = _clean_ref(ref)
    to = (to or "").strip().lower()
    if "@" not in to or len(to) > 254:
        raise QueueRefused("to must be an email address")
    if not (subject or "").strip() or len(subject) > MAX_SUBJECT:
        raise QueueRefused(f"subject must be 1 to {MAX_SUBJECT} characters")
    if not (body or "").strip() or len(body) > MAX_BODY:
        raise QueueRefused(f"body must be 1 to {MAX_BODY} characters")
    if not isinstance(step, int) or step < 1 or step > 20:
        raise QueueRefused("step must be a whole number from 1 to 20")
    send_at = _send_at(send_after)
    expires = _send_at(expires_at, "expires_at") if expires_at else ""
    from_name = " ".join((from_name or "").split())
    if len(from_name) > 100:
        raise QueueRefused("from_name must be at most 100 characters")

    prospect_id = await state.get_setting(REF_KEY + ref)
    if prospect_id:
        existing = await state.get_prospect(prospect_id)
        if existing is None or existing.email != to:
            raise QueueRefused("this ref already belongs to another recipient")
    else:
        found = await state.get_prospect_by_email(to)
        if found is not None:
            prospect_id = found.id
        else:
            prospect_id = await state.add_prospect(
                Prospect(email=to, email_status="verified", email_verified=True,
                         first_name=first_name, last_name=last_name, company=company,
                         source=SOURCE),
                lead_source="import",
            )
        await state.set_setting(REF_KEY + ref, prospect_id)

    mailbox_id = ""
    mailbox = (mailbox or "").strip().lower()
    named = bool(mailbox)
    if mailbox and mailbox == (main_mailbox or "").strip().lower():
        mailbox = ""  # the main inbox has no row in the mailbox store
    if mailbox:
        from sellbird.mailboxes import MailboxStore
        row = await MailboxStore(db_path=state.db_path).get_mailbox_by_address(mailbox)
        if row is None:
            raise QueueRefused("mailbox is not a connected inbox")
        mailbox_id = row["id"]

    campaign_id = CAMPAIGN_PREFIX + ref
    if step > 1 and not named:
        from sellbird.mailboxes import MailboxStore
        mailbox_id = await MailboxStore(db_path=state.db_path).thread_mailbox(
            campaign_id, prospect_id)
    item_id = await state.add_outbox_item(
        prospect_id=prospect_id, to_email=to, subject=subject.strip(), body=body.strip(),
        send_at=send_at, status="approved", campaign_id=campaign_id, step=step,
        kind="sequence", approved_by=SOURCE, mailbox_id=mailbox_id,
    )
    duplicate = item_id is None
    async with aiosqlite.connect(state.db_path) as db:
        await db.execute(EXPIRY_TABLE)
        await db.execute(NAME_TABLE)
        if duplicate:
            async with db.execute(
                "SELECT id FROM outbox WHERE campaign_id = ? AND prospect_id = ? AND step = ?",
                (campaign_id, prospect_id, step),
            ) as cursor:
                row = await cursor.fetchone()
            item_id = row[0] if row else ""
            again = await db.execute(
                "UPDATE outbox SET status = 'approved', error = '', subject = ?, body = ?,"
                " send_at = ?, mailbox_id = ?, updated_at = ?"
                " WHERE id = ? AND status = 'cancelled' AND error IN (?, ?)",
                (subject.strip(), body.strip(), send_at, mailbox_id, _utcnow().isoformat(),
                 item_id, *REQUEUEABLE),
            )
            duplicate = again.rowcount == 0
        if not duplicate:
            await db.execute("DELETE FROM queue_api_expiry WHERE item_id = ?", (item_id,))
            if expires:
                await db.execute(
                    "INSERT INTO queue_api_expiry (item_id, expires_at) VALUES (?, ?)",
                    (item_id, expires))
            await db.execute("DELETE FROM queue_api_from_name WHERE item_id = ?", (item_id,))
            if from_name:
                await db.execute(
                    "INSERT INTO queue_api_from_name (item_id, from_name) VALUES (?, ?)",
                    (item_id, from_name))
        await db.commit()
    return {"id": item_id, "duplicate": duplicate}


async def _prospect_for(state: StateManager, email: str) -> str:
    found = await state.get_prospect_by_email(email)
    if found is not None:
        return found.id
    return await state.add_prospect(
        Prospect(email=email, email_status="verified", email_verified=True, source=SOURCE),
        lead_source="import",
    )


# One answer at a time, so the same id sent twice at once queues one email.
_reply_lock = asyncio.Lock()


async def queue_reply(
    state: StateManager,
    *,
    id: str,
    mailbox: str,
    provider_id: str,
    to: str,
    body: str,
    html: str = "",
    from_name: str = "",
    expires_at: str = "",
    main_mailbox: str = "",
) -> dict:
    """Queue one answer to an inbound email. Returns {"id", "duplicate"}.

    The recipient, subject and thread come from the inbound email itself;
    ``to`` must match its sender. A second call for the same id queues nothing.
    """
    ref = _clean_ref(id)
    to = (to or "").strip().lower()
    mailbox = (mailbox or "").strip().lower()
    if not (body or "").strip() or len(body) > MAX_BODY:
        raise QueueRefused(f"body must be 1 to {MAX_BODY} characters")
    if len(html or "") > MAX_HTML:
        raise QueueRefused(f"html must be at most {MAX_HTML} characters")
    from_name = " ".join((from_name or "").split())
    if len(from_name) > 100:
        raise QueueRefused("from_name must be at most 100 characters")
    expires = _send_at(expires_at, "expires_at") if expires_at else ""

    await ensure_inbound_table(state)
    async with aiosqlite.connect(state.db_path) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute(
            "SELECT * FROM queue_api_inbound WHERE lower(mailbox) = ? AND provider_id = ?",
            (mailbox, provider_id),
        ) as cursor:
            inbound = await cursor.fetchone()
    if inbound is None:
        raise QueueRefused("the email being answered isn't here")
    if inbound["is_bounce"] or inbound["from_email"] != to:
        raise QueueRefused("an answer can only go to whoever sent the email")
    async with aiosqlite.connect(state.db_path) as db, db.execute(
        "SELECT 1 FROM queue_api_inbound WHERE lower(mailbox) = ? AND from_email = ?"
        " AND is_bounce = 0 AND seq > ? LIMIT 1", (mailbox, to, inbound["seq"]),
    ) as cursor:
        if await cursor.fetchone():
            raise WroteAgain("they have written again since")

    mailbox_id = ""
    if mailbox != (main_mailbox or "").strip().lower():
        from sellbird.mailboxes import MailboxStore
        row = await MailboxStore(db_path=state.db_path).get_mailbox_by_address(mailbox)
        if row is None or row["state"] == "retired":
            raise QueueRefused("mailbox is not a connected inbox")
        mailbox_id = row["id"]

    # One line, and no "Re: Re:": Gmail keeps the thread only for the same subject.
    subject = " ".join((inbound["subject"] or "").split())
    if not re.match(r"re\s*:", subject, re.IGNORECASE):
        subject = f"Re: {subject}".strip()
    gate = pre_send_check(to, subject, body, kind=MANUAL_KIND)
    if not gate:
        # Never the reasons themselves: one could quote the address.
        raise QueueRefused("the answer didn't pass the pre-send checks")

    async with _reply_lock:
        existing = await _reply_item(state, ref)
        if existing:
            return {"id": existing["id"], "duplicate": True}
        prospect_id = await _prospect_for(state, to)
        async with aiosqlite.connect(state.db_path) as db:
            await db.execute(REPLY_TABLE)
            await db.execute(
                "INSERT OR REPLACE INTO queue_api_reply (id, html, from_name) VALUES (?, ?, ?)",
                (ref, html or "", from_name))
            await db.commit()
        item_id = await state.add_outbox_item(
            prospect_id=prospect_id, to_email=to, subject=subject, body=body.strip(),
            send_at=_utcnow().isoformat(), status="approved", campaign_id=REPLY_PREFIX + ref,
            kind=MANUAL_KIND, approved_by="you", mailbox_id=mailbox_id,
            thread_ref=inbound["thread_ref"], in_reply_to=inbound["message_id"],
        )
        if expires:
            async with aiosqlite.connect(state.db_path) as db:
                await db.execute(EXPIRY_TABLE)
                await db.execute(
                    "INSERT OR REPLACE INTO queue_api_expiry (item_id, expires_at) VALUES (?, ?)",
                    (item_id, expires))
                await db.commit()
    return {"id": item_id, "duplicate": False}


async def reply_presentation(state: StateManager, item: dict) -> dict:
    """The html and sender name an email goes out with; {} when it has neither."""
    campaign = item.get("campaign_id") or ""
    if item.get("kind") == "sequence" and campaign.startswith(CAMPAIGN_PREFIX):
        async with aiosqlite.connect(state.db_path) as db:
            await db.execute(NAME_TABLE)
            async with db.execute("SELECT from_name FROM queue_api_from_name WHERE item_id = ?",
                                  (item["id"],)) as cursor:
                row = await cursor.fetchone()
        return {"from_name": row[0]} if row else {}
    if item.get("kind") != MANUAL_KIND or not campaign.startswith(REPLY_PREFIX):
        return {}
    async with aiosqlite.connect(state.db_path) as db:
        await db.execute(REPLY_TABLE)
        async with db.execute("SELECT html, from_name FROM queue_api_reply WHERE id = ?",
                              (campaign[len(REPLY_PREFIX):],)) as cursor:
            row = await cursor.fetchone()
    return {"html": row[0], "from_name": row[1]} if row else {}


async def follow_up_thread(state: StateManager, item: dict) -> dict:
    """The thread a follow-up belongs in: that of the last email this inbox
    sent them in the sequence. {} for a first email, or one from a new inbox."""
    campaign = item.get("campaign_id") or ""
    if item.get("kind") != "sequence" or not campaign.startswith(CAMPAIGN_PREFIX):
        return {}
    async with aiosqlite.connect(state.db_path) as db, db.execute(
        "SELECT thread_ref, message_id FROM outbox WHERE campaign_id = ? AND prospect_id = ?"
        " AND kind = 'sequence' AND status = 'sent' AND step < ?"
        " AND COALESCE(mailbox_id, '') = ? ORDER BY step DESC LIMIT 1",
        (campaign, item["prospect_id"], int(item.get("step") or 1),
         item.get("mailbox_id") or ""),
    ) as cursor:
        row = await cursor.fetchone()
    if not row:
        return {}
    # A provider that couldn't read the Message-ID back stores its own id.
    message_id = row[1] or ""
    return {"thread_ref": row[0] or "", "in_reply_to": message_id if "@" in message_id else ""}


async def _reply_item(state: StateManager, ref: str) -> dict | None:
    return await _outbox_row(state, REPLY_PREFIX + _clean_ref(ref), 1, MANUAL_KIND)


async def reply_status(state: StateManager, ref: str) -> dict:
    """What became of one answer: the same words as ``email_status``, plus
    ``wrote_again`` when a newer email from them stopped it."""
    row = await _reply_item(state, ref)
    out = {**_describe(row), "id": ref}  # the caller's id, not the outbox row's
    out["wrote_again"] = bool(row) and row["status"] == "cancelled" and row["error"] == REPLY_STOP_REASON
    return out


async def cancel_reply(state: StateManager, ref: str) -> dict:
    """Take one answer back for good if it hasn't left. Returns its status."""
    async with aiosqlite.connect(state.db_path) as db:
        await db.execute(
            "UPDATE outbox SET status = 'cancelled', error = ?, updated_at = ?"
            " WHERE campaign_id = ? AND kind = ? AND status IN ('approved', 'pending_review')",
            (CANCEL_REASON, _utcnow().isoformat(), REPLY_PREFIX + _clean_ref(ref), MANUAL_KIND),
        )
        await db.commit()
    return await reply_status(state, ref)


async def _item(state: StateManager, ref: str, step: int) -> dict | None:
    return await _outbox_row(state, CAMPAIGN_PREFIX + _clean_ref(ref), int(step), "sequence")


async def _outbox_row(state: StateManager, campaign_id: str, step: int, kind: str) -> dict | None:
    async with aiosqlite.connect(state.db_path) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute(
            "SELECT id, status, error, sent_at, message_id, thread_ref FROM outbox"
            " WHERE campaign_id = ? AND step = ? AND kind = ?",
            (campaign_id, step, kind),
        ) as cursor:
            row = await cursor.fetchone()
    return dict(row) if row else None


async def email_status(state: StateManager, ref: str, step: int) -> dict:
    """What became of one queued email, without its address or content.

    ``status`` is queued, sending, sent, held (Sellbird's own checks want a
    person to look), failed, cancelled, returned (recalled or expired: it may
    be queued again) or unknown (never queued here). ``uncertain`` marks a
    failure where the email may have gone out all the same: never resend it.
    """
    out = _describe(await _item(state, ref, step))
    return {"ref": ref, "step": step, **out}


def _describe(row: dict | None) -> dict:
    from sellbird.state import MAYBE_SENT_PREFIX
    out = {"status": "unknown", "id": "", "sent_at": "",
           "message_id": "", "thread_ref": "", "uncertain": False}
    if row is None:
        return out
    error = row["error"] or ""
    status = {"approved": "queued", "pending_review": "held"}.get(row["status"], row["status"])
    if status == "cancelled" and error in REQUEUEABLE:
        status = "returned"
    out.update(id=row["id"], status=status, message_id=row["message_id"] or "",
               thread_ref=row["thread_ref"] or "",
               uncertain=status == "failed" and error.startswith(MAYBE_SENT_PREFIX))
    if status == "sent" and row["sent_at"]:
        out["sent_at"] = f"{row['sent_at']}Z"  # stored as naive UTC
    return out


async def recall_email(state: StateManager, ref: str, step: int) -> dict:
    """Take one email back if it hasn't left. Returns its status afterwards."""
    async with aiosqlite.connect(state.db_path) as db:
        await db.execute(
            "UPDATE outbox SET status = 'cancelled', error = ?, updated_at = ?"
            " WHERE campaign_id = ? AND step = ? AND kind = 'sequence'"
            " AND status IN ('approved', 'pending_review')",
            (RECALL_REASON, _utcnow().isoformat(), CAMPAIGN_PREFIX + _clean_ref(ref), int(step)),
        )
        await db.commit()
    return await email_status(state, ref, step)


async def expire_due(state: StateManager) -> int:
    """Take back every email whose expires_at has passed. Returns how many."""
    now = _utcnow().isoformat()
    async with aiosqlite.connect(state.db_path) as db:
        await db.execute(EXPIRY_TABLE)
        cursor = await db.execute(
            "UPDATE outbox SET status = 'cancelled', error = ?, updated_at = ?"
            " WHERE status = 'approved' AND id IN"
            " (SELECT item_id FROM queue_api_expiry WHERE expires_at <= ?)",
            (EXPIRED_REASON, now, now),
        )
        await db.commit()
        return cursor.rowcount


async def set_hold(state: StateManager, held: bool) -> bool:
    """Stop all sending, or lift that stop. Returns whether sending is stopped.

    It uses Sellbird's own pause. Lifting it never lifts a pause someone else
    set (the bounce guard, or a person)."""
    from sellbird.agents.sender import KILL_SWITCH_KEY
    current = await state.get_setting(KILL_SWITCH_KEY)
    if held and not current:
        current = HOLD_REASON
        await state.set_setting(KILL_SWITCH_KEY, current)
    elif not held and current == HOLD_REASON:
        current = ""
        await state.set_setting(KILL_SWITCH_KEY, current)
    return bool(current)


async def cancel_ref(state: StateManager, ref: str) -> int:
    prospect_id = await prospect_for_ref(state, ref)
    if not prospect_id:
        return 0
    return await state.cancel_pending_outbox_for_prospect(prospect_id, reason=CANCEL_REASON)


async def ensure_inbound_table(state: StateManager) -> None:
    async with aiosqlite.connect(state.db_path) as db:
        await db.execute(INBOUND_TABLE)
        await db.commit()


async def store_inbound(state: StateManager, mailbox: str, messages) -> int:
    """Keep what was read, once each, and stop sequences to whoever wrote.
    Returns how many were new."""
    await ensure_inbound_table(state)
    new = 0
    now = _utcnow().isoformat()
    for m in messages:
        async with aiosqlite.connect(state.db_path) as db:
            cursor = await db.execute(
                "INSERT OR IGNORE INTO queue_api_inbound (provider_id, mailbox, from_email,"
                " subject, body, message_id, in_reply_to, thread_ref, received, is_bounce, read_at)"
                " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (m.provider_id, mailbox, (m.from_email or "").strip().lower(), m.subject or "",
                 m.body or "", m.message_id or "", m.in_reply_to or "", m.thread_ref or "",
                 m.date or "", int(bool(m.is_bounce)), now),
            )
            await db.commit()
        if cursor.rowcount <= 0:
            continue
        new += 1
        if m.is_bounce:
            continue  # the bounced address is in the report, not the sender: the caller cancels
        prospect = await state.get_prospect_by_email((m.from_email or "").strip().lower())
        if prospect is not None:
            await state.cancel_pending_outbox_for_prospect(prospect.id, reason=REPLY_STOP_REASON)
    return new


async def inbound_since(state: StateManager, cursor: int, limit: int = 200) -> dict:
    await ensure_inbound_table(state)
    limit = max(1, min(int(limit), 500))
    async with aiosqlite.connect(state.db_path) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute(
            "SELECT * FROM queue_api_inbound WHERE seq > ? ORDER BY seq LIMIT ?",
            (int(cursor), limit),
        ) as rows:
            items = [dict(r) for r in await rows.fetchall()]
    for item in items:
        item["is_bounce"] = bool(item["is_bounce"])
    return {"items": items, "cursor": items[-1]["seq"] if items else int(cursor)}


@dataclass
class MailboxView:
    address: str
    main: bool
    connected: bool
    sent_today: int
    cap: int
    paused_reason: str
    warmup_started: str = ""


async def mailbox_views(inboxes, warmup: dict[str, str] | None = None) -> list[dict]:
    warmup = warmup or {}
    return [asdict(MailboxView(
        address=i.address, main=i.main, connected=i.connected, sent_today=i.sent_today,
        cap=i.cap, paused_reason=i.paused_reason,
        warmup_started=warmup.get(i.address.lower(), ""),
    )) for i in inboxes.inboxes.values()]


async def warmup_starts(state: StateManager) -> dict[str, str]:
    """Each extra inbox's warm-up start day (YYYY-MM-DD), by address."""
    async with aiosqlite.connect(state.db_path) as db, db.execute(
        "SELECT address, warmup_started_at FROM mailboxes WHERE state != 'retired'"
    ) as rows:
        return {str(a).lower(): str(w or "")[:10] for a, w in await rows.fetchall()}


class ConnectLinkBody(BaseModel):
    address: str = Field(default="", max_length=254)
    warmup_started: str = Field(default="", max_length=10)


class ConsentLinksBody(BaseModel):
    addresses: list[str] = Field(min_length=1, max_length=50)
    warmup_started: str = Field(default="", max_length=10)


class Engine:
    """One read-then-send cycle, the same order Sellbird's heartbeat keeps:
    replies are read and stop-on-reply has run before anything is sent."""

    def __init__(self, state: StateManager, config, env):
        from sellbird.agents.sender import Sender
        self.state = state
        self.config = config
        self.env = env
        self.sender = Sender(brain=None, state=state, config=config, env=env)
        self.sender.presentation = lambda item: reply_presentation(state, item)
        self.sender.threading = lambda item: follow_up_thread(state, item)

    async def inboxes(self):
        from sellbird.mailboxes import load_inboxes
        return await load_inboxes(self.state, self.config, self.env, self.sender.provider,
                                  secrets=self.sender.secrets, cache=self.sender._inbox_providers)

    async def read_all(self) -> bool:
        ok = True
        for inbox in (await self.inboxes()).readers():
            try:
                messages = await inbox.provider.get_replies()
                await store_inbound(self.state, inbox.address, messages)
            except Exception as e:  # noqa: BLE001 - one inbox must not stop the rest
                ok = False
                logger.error(f"Queue API: reading inbox {inbox.id} failed: {type(e).__name__}")
        return ok

    async def cycle(self) -> None:
        if not await self.read_all():
            logger.error("Queue API: not sending this cycle, an inbox couldn't be read.")
            return
        await expire_due(self.state)
        await self.sender.run()


class QueueBody(BaseModel):
    ref: str
    to: str
    subject: str
    body: str
    step: int = 1
    send_after: str
    mailbox: str = ""
    first_name: str = ""
    last_name: str = ""
    company: str = ""
    expires_at: str = ""
    from_name: str = ""


class ReplyBody(BaseModel):
    id: str
    mailbox: str
    provider_id: str
    to: str
    body: str
    html: str = ""
    from_name: str = ""
    expires_at: str = ""


class ReplyIds(BaseModel):
    ids: list[str] = Field(max_length=500)


class ReplyId(BaseModel):
    id: str


class CancelBody(BaseModel):
    ref: str


class EmailRef(BaseModel):
    ref: str = Field(min_length=1, max_length=120)
    step: int = Field(ge=1, le=20)


class EmailRefs(BaseModel):
    emails: list[EmailRef] = Field(max_length=500)


class HoldBody(BaseModel):
    held: bool


def _authorised(header: str, token: str) -> bool:
    scheme, _, given = (header or "").partition(" ")
    return scheme.lower() == "bearer" and hmac.compare_digest(given.strip(), token)


def build_app(state: StateManager, token: str, engine: Engine | None = None, *,
              signin=None, links=None, consents=None):
    from fastapi import FastAPI, HTTPException, Request

    if len(token or "") < MIN_TOKEN_LENGTH:
        raise RuntimeError(f"{TOKEN_ENV} must be at least {MIN_TOKEN_LENGTH} characters")

    app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)

    @app.middleware("http")
    async def require_token(request: Request, call_next):
        from fastapi.responses import JSONResponse
        if request.url.path != "/health" and not _authorised(
                request.headers.get("authorization", ""), token):
            return JSONResponse({"error": "unauthorised"}, status_code=401)
        return await call_next(request)

    @app.get("/health")
    async def health():
        return {"ok": True}

    async def main_address() -> str:
        if engine is None:
            return ""
        views = await mailbox_views(await engine.inboxes())
        return next((v["address"] for v in views if v["main"]), "")

    @app.post("/v1/queue")
    async def queue(body: QueueBody):
        main = await main_address() if body.mailbox else ""
        try:
            return await queue_email(state, **body.model_dump(), main_mailbox=main)
        except QueueRefused as e:
            raise HTTPException(status_code=422, detail=str(e)) from None

    @app.post("/v1/reply")
    async def reply(body: ReplyBody):
        try:
            return await queue_reply(state, **body.model_dump(),
                                     main_mailbox=await main_address())
        except WroteAgain as e:
            raise HTTPException(status_code=409, detail=str(e)) from None
        except QueueRefused as e:
            raise HTTPException(status_code=422, detail=str(e)) from None

    @app.post("/v1/reply/status")
    async def replies_status(body: ReplyIds):
        try:
            return {"replies": [await reply_status(state, i) for i in body.ids]}
        except QueueRefused as e:
            raise HTTPException(status_code=422, detail=str(e)) from None

    @app.post("/v1/reply/cancel")
    async def reply_cancel(body: ReplyId):
        try:
            return await cancel_reply(state, body.id)
        except QueueRefused as e:
            raise HTTPException(status_code=422, detail=str(e)) from None

    @app.post("/v1/cancel")
    async def cancel(body: CancelBody):
        try:
            return {"cancelled": await cancel_ref(state, body.ref)}
        except QueueRefused as e:
            raise HTTPException(status_code=422, detail=str(e)) from None

    async def each(body: EmailRefs, action):
        try:
            return {"emails": [await action(state, e.ref, e.step) for e in body.emails]}
        except QueueRefused as e:
            raise HTTPException(status_code=422, detail=str(e)) from None

    @app.post("/v1/status")
    async def status(body: EmailRefs):
        return await each(body, email_status)

    @app.post("/v1/recall")
    async def recall(body: EmailRefs):
        return await each(body, recall_email)

    @app.post("/v1/hold")
    async def hold(body: HoldBody):
        return {"held": await set_hold(state, body.held)}

    @app.get("/v1/replies")
    async def replies(cursor: int = 0, limit: int = 200):
        return await inbound_since(state, cursor, limit)

    @app.get("/v1/mailboxes")
    async def mailboxes():
        if engine is None:
            return {"mailboxes": []}
        return {"mailboxes": await mailbox_views(await engine.inboxes(),
                                                  await warmup_starts(state))}

    @app.post("/v1/mailboxes/connect-link")
    async def connect_link(body: ConnectLinkBody):
        from sellbird.mailboxes import ConnectRefused, check_warmup_start
        if signin is None or links is None:
            raise HTTPException(status_code=503, detail="Hosted sign-in is off.")
        address = body.address.strip().lower()
        if address and not signin.allows(address):
            raise HTTPException(status_code=422, detail=(
                "That address isn't the main mailbox or on a sending domain "
                "Sellbird may connect."))
        try:
            warmup = check_warmup_start(body.warmup_started)
        except ConnectRefused as e:
            raise HTTPException(status_code=422, detail=str(e)) from None
        link = links.issue(address, warmup)
        if link is None:
            raise HTTPException(status_code=429, detail="Too many open sign-in links.")
        from sellbird.hosted_signin import LINK_TTL_SECONDS
        return {"url": signin.link_url(link), "expires_in": LINK_TTL_SECONDS}

    @app.post("/v1/mailboxes/consent-links")
    async def consent_links(body: ConsentLinksBody):
        from sellbird.hosted_signin import CONSENT_TTL_SECONDS
        from sellbird.mailboxes import ConnectRefused, check_warmup_start
        if signin is None or consents is None:
            raise HTTPException(status_code=503, detail="Hosted sign-in is off.")
        if not all(signin.allows(a) for a in body.addresses):
            raise HTTPException(status_code=422, detail=(
                "Every address must be on a sending domain Sellbird may connect."))
        try:
            warmup = check_warmup_start(body.warmup_started)
        except ConnectRefused as e:
            raise HTTPException(status_code=422, detail=str(e)) from None
        issued = consents.issue(signin, body.addresses, warmup)
        if issued is None:
            raise HTTPException(status_code=429, detail="Too many open sign-in links.")
        return {"client_id": signin.client_id, "links": issued,
                "expires_in": CONSENT_TTL_SECONDS}

    return app


async def _loop(engine: Engine, seconds: int, stop: asyncio.Event) -> None:
    while not stop.is_set():
        try:
            await engine.cycle()
        except Exception as e:  # noqa: BLE001 - keep serving; the next cycle retries
            logger.error(f"Queue API: cycle failed: {type(e).__name__}: {e}")
        try:
            await asyncio.wait_for(stop.wait(), timeout=seconds)
        except TimeoutError:
            pass


async def serve() -> None:
    import dataclasses

    from sellbird.secrets import backend_from_env
    from sellbird.workspace_home import default_home, use_home

    home = default_home()
    backend = backend_from_env(os.environ, home.data_dir)
    if backend is None:
        await _serve()
        return
    # Extra inboxes' sign-ins go to the encrypted file on the data volume.
    with use_home(dataclasses.replace(home, secret_backend=backend)):
        logger.info("Queue API: encrypted secret store is on")
        await _serve()


async def _serve() -> None:
    import uvicorn

    from sellbird.config import load_config, load_env

    token = os.environ.get(TOKEN_ENV, "")
    config = load_config()
    env = load_env()
    state = StateManager()
    await state.init_db()
    await ensure_inbound_table(state)
    engine = Engine(state, config, env)
    from sellbird import hosted_signin
    signin = hosted_signin.settings_from_env(os.environ)
    links = hosted_signin.ConnectLinks() if signin is not None else None
    consents = hosted_signin.ConsentLinks() if signin is not None else None
    app = build_app(state, token, engine, signin=signin, links=links, consents=consents)
    seconds = max(60, int(os.environ.get("SELLBIRD_QUEUE_API_CYCLE_SECONDS", "300")))
    stop = asyncio.Event()
    loop_task = asyncio.create_task(_loop(engine, seconds, stop))
    server = uvicorn.Server(uvicorn.Config(
        app, host=os.environ.get("SELLBIRD_QUEUE_API_HOST", "::"),
        port=int(os.environ.get("PORT", "8080")), log_level="warning"))
    servers = [server]
    if signin is not None and links is not None:
        from sellbird.mailboxes import MailboxStore
        from sellbird.secrets import SecretStore

        async def connect_extra(address: str, token: dict, warmup: str) -> None:
            store = MailboxStore(state.db_path)
            await hosted_signin.save_extra_mailbox(store, SecretStore(), config, address,
                                                   token, warmup)

        # The sign-in port is the one a public address points at, and public
        # routing arrives over IPv4, so it listens on 0.0.0.0 by default.
        servers.append(uvicorn.Server(uvicorn.Config(
            hosted_signin.build_app(signin, links, connect_extra=connect_extra,
                                    consents=consents),
            host=os.environ.get("SELLBIRD_SIGNIN_HOST", "0.0.0.0"),
            port=int(os.environ.get("SELLBIRD_SIGNIN_PORT", "8081")),
            log_level="warning")))
        logger.info("Queue API: hosted Gmail sign-in is on")
    try:
        tasks = [asyncio.create_task(s.serve()) for s in servers]
        await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        # One server ending (shutdown, or a port that failed to bind) ends both.
        for s in servers:
            s.should_exit = True
        await asyncio.gather(*tasks, return_exceptions=True)
    finally:
        stop.set()
        await loop_task
    if not all(s.started for s in servers):
        # A port that never bound (say, already in use) must not leave a
        # process that looks alive and answers nothing.
        raise SystemExit(1)


_ADDRESS = re.compile(r"[A-Za-z0-9._%+'-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")


class RedactAddresses(logging.Filter):
    """Mask email addresses in every log line. A caller that runs Sellbird as
    a hosted sender keys its logs by its own refs, and Sellbird's own lines
    (``sent step 1 to ...``) would otherwise put recipients in the host's
    log store."""

    def filter(self, record: logging.LogRecord) -> bool:
        message = record.getMessage()
        masked = _ADDRESS.sub("<address>", message)
        if masked != message:
            record.msg, record.args = masked, ()
        return True


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    for handler in logging.getLogger().handlers:
        handler.addFilter(RedactAddresses())
    asyncio.run(serve())


if __name__ == "__main__":
    main()
