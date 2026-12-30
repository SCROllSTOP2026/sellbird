"""Gmail MIME bodies are base64url bytes in each part's declared charset."""

import base64

import httpx
import pytest

from sellbird.integrations.gmail import GmailProvider


def _part(body: bytes, content_type: str | None = None, mime_type="text/plain"):
    part = {
        "mimeType": mime_type,
        "body": {"data": base64.urlsafe_b64encode(body).decode().rstrip("=")},
    }
    if content_type is not None:
        part["headers"] = [{"name": "cOnTeNt-TyPe", "value": content_type}]
    return part


@pytest.mark.parametrize("charset, text", [
    ("UTF-8", "Je préfère mardi à 14h.\n"),
    ("ISO-8859-1", "Je préfère mardi à 14h.\n"),
    ("WINDOWS-1252", "Le prix est de 20 € pour l’été.\n"),
    ("UTF-16", "火曜日でお願いします。\n"),
])
def test_extract_text_uses_declared_charset(charset, text):
    part = _part(text.encode(charset), f'text/plain; CHARSET="{charset}"')
    assert GmailProvider._extract_text(part) == text


@pytest.mark.parametrize("content_type", [
    None,
    "text/plain",
    'text/plain; charset=""',
    "text/plain; charset",
    "text/plain; charset=unknown-charset",
    'text/plain; charset="utf-8\0"',
    "text/plain; charset=base64_codec",
    'text/plain; charset="☃"',
])
def test_extract_text_falls_back_to_utf8(content_type):
    part = _part("café".encode() + b"\xff", content_type)
    assert GmailProvider._extract_text(part) == "café�"


def test_extract_text_replaces_invalid_bytes_in_declared_charset():
    part = _part(b"caf\xe9", "text/plain; charset=us-ascii")
    assert GmailProvider._extract_text(part) == "caf�"


def test_nested_parts_use_their_own_charset():
    text = "Je préfère mardi à 14h."
    payload = {
        "mimeType": "multipart/mixed",
        "headers": [{"name": "Content-Type", "value": "multipart/mixed; charset=utf-8"}],
        "parts": [
            _part(b"not the body", mime_type="application/octet-stream"),
            {
                "mimeType": "multipart/alternative",
                "parts": [
                    _part(text.encode("iso-8859-1"), "text/plain; charset=iso-8859-1"),
                    _part(b"<p>HTML alternative</p>", mime_type="text/html"),
                ],
            },
        ],
    }
    assert GmailProvider._extract_text(payload) == text


def test_missing_child_charset_does_not_inherit_parent_charset():
    payload = {
        "mimeType": "multipart/alternative",
        "headers": [{"name": "Content-Type", "value": "multipart/alternative; charset=iso-8859-1"}],
        "parts": [_part("café".encode())],
    }
    assert GmailProvider._extract_text(payload) == "café"


def test_html_fallback_decodes_before_stripping_tags():
    part = _part(
        "<p>Ça coûte 20 €.</p>".encode("windows-1252"),
        "text/html; charset=windows-1252", mime_type="text/html",
    )
    assert GmailProvider._extract_text({"mimeType": "multipart/alternative", "parts": [part]}) == (
        " Ça coûte 20 €. "
    )


@pytest.mark.parametrize("body", [{}, {"attachmentId": "attachment"}, {"data": "a"}])
def test_missing_or_invalid_body_data_remains_empty(body):
    part = {
        "mimeType": "text/plain",
        "headers": [{"name": "Content-Type", "value": "text/plain; charset=iso-8859-1"}],
        "body": body,
    }
    assert GmailProvider._extract_text(part) == ""


def test_parse_message_preserves_decoded_reply():
    text = "Je préfère mardi à 14h."
    payload = _part(text.encode("iso-8859-1"), "text/plain; charset=iso-8859-1")
    payload["headers"].extend([
        {"name": "From", "value": "Customer <reader@example.invalid>"},
        {"name": "Subject", "value": "Re: Meeting"},
    ])
    message = GmailProvider._parse_message({
        "id": "reply-1", "threadId": "thread-1", "payload": payload,
        "snippet": "Snippet should not replace the body",
    })
    assert message is not None
    assert message.body == text
    assert message.from_email == "reader@example.invalid"
    assert message.thread_ref == "thread-1"


@pytest.mark.parametrize("headers", [
    ["not a header", {"name": "Content-Type", "value": "text/plain; charset=iso-8859-1"}],
    [{"name": None, "value": 3}, {"name": "Content-Type", "value": "text/plain; charset=iso-8859-1"}],
    "Content-Type: text/plain",
    None,
])
def test_malformed_part_headers_never_lose_the_reply(headers):
    """An unsubscribe must survive odd headers: before #58 nothing here could
    fail, so a failure must not turn into an empty body."""
    import base64
    from sellbird.integrations.gmail import GmailProvider
    raw = "Please unsubscribe me. Merci, très bien.".encode("iso-8859-1")
    part = {"mimeType": "text/plain", "headers": headers,
            "body": {"data": base64.urlsafe_b64encode(raw).decode()}}
    text = GmailProvider._extract_text(part)
    assert "unsubscribe" in text


@pytest.mark.parametrize("charset", ["punycode", "idna", "utf-7", "unicode_escape", "raw-unicode-escape"])
def test_codecs_that_arent_mail_charsets_fall_back_to_utf8(charset):
    """punycode is quadratic (a few MB stalled the heartbeat for minutes) and
    turned "unsubscribe" into garbage; the escape codecs let a sender shape
    the text. None is a real mail charset."""
    import time
    body = b"Please unsubscribe me. " + b"9" * 300_000
    started = time.perf_counter()
    text = GmailProvider._extract_text(_part(body, f"text/plain; charset={charset}"))
    assert time.perf_counter() - started < 1
    assert text.startswith("Please unsubscribe me.")


def test_a_huge_part_is_only_decoded_as_far_as_sellbird_reads():
    body = "Please unsubscribe me. ".encode("iso-8859-1") + b"x" * 5_000_000
    text = GmailProvider._extract_text(_part(body, "text/plain; charset=iso-8859-1"))
    assert text.startswith("Please unsubscribe me.") and len(text) <= 200_000


@pytest.mark.asyncio
async def test_html_and_sender_name_go_out_beside_the_plain_text():
    import email
    import json
    from email import policy

    import httpx

    from sellbird.integrations.mail_provider import MailIdentity

    seen = {}

    def handler(request):
        if request.method == "POST" and request.url.path.endswith("/messages/send"):
            seen.update(json.loads(request.content))
            return httpx.Response(200, json={"id": "g1", "threadId": "t1"})
        if request.method == "POST":
            return httpx.Response(200, json={"access_token": "a", "expires_in": 3600})
        return httpx.Response(200, json={"payload": {"headers": []}})

    class Tokens:
        def load(self):
            return {"refresh_token": "r"}

    class Env:
        gmail_client_id = gmail_client_secret = "x"

    provider = GmailProvider(None, Env(), transport=httpx.MockTransport(handler),
                             identity=MailIdentity("box@example.net", "Company"), tokens=Tokens())
    result = await provider.send_email("pat@example.com", "Re: Hi", "Plain.", thread_ref="t1",
                                       in_reply_to="<r1@example.com>", html="<p>Rich</p>",
                                       from_name="Sam Example")
    assert result.ok and seen["threadId"] == "t1"
    msg = email.message_from_bytes(base64.urlsafe_b64decode(seen["raw"]), policy=policy.default)
    assert msg["From"] == "Sam Example <box@example.net>"
    assert msg["In-Reply-To"] == "<r1@example.com>"
    assert msg.get_body(("plain",)).get_content().strip() == "Plain."
    assert msg.get_body(("html",)).get_content().strip() == "<p>Rich</p>"


def _refusing_provider(answer):
    """A Gmail inbox whose token refresh gets ``answer``; the stored sign-in can be changed."""
    stored = {"refresh_token": "old"}

    class Tokens:
        def load(self):
            return dict(stored)

    class Env:
        gmail_client_id = gmail_client_secret = "x"

    def handler(request):
        if b"refresh_token=old" in request.content:
            return answer
        return httpx.Response(200, json={"access_token": "a", "expires_in": 3600})

    return GmailProvider(None, Env(), transport=httpx.MockTransport(handler),
                         tokens=Tokens()), stored


@pytest.mark.asyncio
async def test_a_revoked_sign_in_disconnects_the_inbox_until_a_new_one():
    provider, stored = _refusing_provider(httpx.Response(400, json={"error": "invalid_grant"}))
    assert provider.is_configured()
    assert await provider._token() is None
    assert not provider.is_configured()
    stored["refresh_token"] = "new"
    assert provider.is_configured()
    assert await provider._token() == "a"


@pytest.mark.asyncio
@pytest.mark.parametrize("answer", [
    httpx.Response(401, json={"error": "invalid_client"}),
    httpx.Response(400, text="not json"),
    httpx.Response(503),
])
async def test_other_refusals_leave_the_inbox_connected(answer):
    provider, _ = _refusing_provider(answer)
    assert await provider._token() is None
    assert provider.is_configured()


@pytest.mark.asyncio
async def test_access_withdrawn_early_is_asked_about_again():
    provider, _ = _refusing_provider(httpx.Response(400, json={"error": "invalid_grant"}))
    provider._access_token, provider._access_expires = "a", 9e12
    provider._transport = httpx.MockTransport(lambda r: httpx.Response(
        *((400,) if "token" in r.url.path else (401,)), json={"error": "invalid_grant"}))
    for _ in range(2):
        with pytest.raises(RuntimeError):
            await provider.get_replies()
    assert not provider.is_configured()
