"""Hosted Gmail sign-in for the queue API.

`sellbird gmail auth` waits for Google on http://localhost:8765, which only
works on the machine in front of you. A hosted Sellbird (a container with no
browser) needs the round-trip to land on its own public address instead.

The page is off unless the Google client, an https public address and at
least one allowed mailbox are set. Allowed means the main address
(SELLBIRD_SIGNIN_ADDRESS) or any address on a sending domain listed in
SELLBIRD_SIGNIN_DOMAINS; a sign-in as any other account saves nothing.

Nobody can start a sign-in from the public page alone: each one needs a
single-use link that the caller asks for over the private queue API
(``POST /v1/mailboxes/connect-link``), valid for 15 minutes. A link may name
the one address it is for.

For the Zapmail mailboxes the caller can instead ask for direct Google consent
links (``POST /v1/mailboxes/consent-links``), one per named address, which
Zapmail completes on its own schedule. Each works once, for 24 hours, and only
for the address it names.

The main address's token goes to the same token file the CLI writes. Any
other address becomes an extra inbox, its sign-in kept in the secret store
(on a hosted box, the encrypted file backend), never in SQLite. Signing in
again as an inbox that is already connected replaces its stored sign-in.

It runs on its own port (SELLBIRD_SIGNIN_PORT, default 8081) beside the
queue API, so the public address you give Google reaches these pages and
nothing else. Nothing here logs a token, a code or a full address.
"""

from __future__ import annotations

import asyncio
import re
import secrets
import time
import urllib.parse
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

import httpx

from sellbird.integrations import gmail

START_PATH = "/signin/gmail"
CALLBACK_PATH = "/signin/gmail/callback"
STATE_TTL_SECONDS = 600
LINK_TTL_SECONDS = 900
MAX_PENDING = 20
MAX_LINKS = 100
CONSENT_TTL_SECONDS = 24 * 3600
MAX_CONSENTS = 200
MAX_CONSENTS_PER_CALL = 50

_DOMAIN = re.compile(r"^[a-z0-9-]+(\.[a-z0-9-]+)+$")


@dataclass(frozen=True)
class SigninSettings:
    client_id: str
    client_secret: str
    public_url: str
    address: str = ""
    domains: tuple[str, ...] = ()

    @property
    def redirect_uri(self) -> str:
        return self.public_url.rstrip("/") + CALLBACK_PATH

    def link_url(self, link: str) -> str:
        return self.public_url.rstrip("/") + START_PATH + "?" + urllib.parse.urlencode(
            {"link": link})

    def allows(self, address: str) -> bool:
        addr = (address or "").strip().lower()
        if not addr or addr.count("@") != 1:
            return False
        if self.address and addr == self.address:
            return True
        return addr.rsplit("@", 1)[1] in self.domains


def parse_domains(value: str) -> tuple[str, ...]:
    out = []
    for part in re.split(r"[\s,]+", (value or "").strip().lower()):
        part = part.lstrip("@")
        if part and _DOMAIN.match(part) and part not in out:
            out.append(part)
    return tuple(out)


def settings_from_env(environ) -> SigninSettings | None:
    """Every required value present, or None (the page stays off)."""
    client_id = (environ.get("GMAIL_CLIENT_ID") or "").strip()
    client_secret = (environ.get("GMAIL_CLIENT_SECRET") or "").strip()
    public_url = (environ.get("SELLBIRD_SIGNIN_URL") or "").strip()
    address = (environ.get("SELLBIRD_SIGNIN_ADDRESS") or "").strip().lower()
    domains = parse_domains(environ.get("SELLBIRD_SIGNIN_DOMAINS") or "")
    if not (client_id and client_secret and public_url.startswith("https://")):
        return None
    if not address and not domains:
        return None
    return SigninSettings(client_id, client_secret, public_url, address, domains)


@dataclass(frozen=True)
class ConnectLink:
    address: str
    warmup_started: str
    expires: float


class ConnectLinks:
    """Single-use sign-in links, held in memory by the one process that
    serves both the queue API (which issues them) and the sign-in page
    (which spends them). A restart voids every open link."""

    def __init__(self, ttl: int = LINK_TTL_SECONDS, limit: int = MAX_LINKS) -> None:
        self._ttl = ttl
        self._limit = limit
        self._links: dict[str, ConnectLink] = {}

    def _prune(self, now: float) -> None:
        for key in [k for k, v in self._links.items() if v.expires < now]:
            self._links.pop(key, None)

    def issue(self, address: str = "", warmup_started: str = "") -> str | None:
        now = time.time()
        self._prune(now)
        if len(self._links) >= self._limit:
            return None
        token = secrets.token_urlsafe(24)
        self._links[token] = ConnectLink((address or "").strip().lower(),
                                         (warmup_started or "").strip(), now + self._ttl)
        return token

    def take(self, token: str) -> ConnectLink | None:
        self._prune(time.time())
        return self._links.pop(token or "", None)


class ConsentLinks:
    """Google consent links handed out directly (not through the start page)
    for a named address each. In memory like ConnectLinks: a restart voids
    every open one."""

    def __init__(self, ttl: int = CONSENT_TTL_SECONDS, limit: int = MAX_CONSENTS) -> None:
        self._ttl = ttl
        self._limit = limit
        self._states: dict[str, ConnectLink] = {}

    def _prune(self, now: float) -> None:
        for key in [k for k, v in self._states.items() if v.expires < now]:
            self._states.pop(key, None)

    def issue(self, settings: SigninSettings, addresses: list[str],
              warmup_started: str = "") -> list[dict] | None:
        """One link per address, or None when too many are open. A new link
        for an address voids its older one."""
        now = time.time()
        self._prune(now)
        wanted = list(dict.fromkeys(a.strip().lower() for a in addresses))
        for key in [k for k, v in self._states.items() if v.address in wanted]:
            self._states.pop(key, None)
        if len(self._states) + len(wanted) > self._limit:
            return None
        out = []
        for address in wanted:
            state = secrets.token_urlsafe(24)
            self._states[state] = ConnectLink(address, (warmup_started or "").strip(),
                                              now + self._ttl)
            out.append({"address": address,
                        "url": consent_url(settings, state, address, prompt="consent")})
        return out

    def take(self, state: str) -> ConnectLink | None:
        self._prune(time.time())
        return self._states.pop(state or "", None)


def consent_url(settings: SigninSettings, state: str, hint: str, *, prompt: str) -> str:
    params = {
        "client_id": settings.client_id,
        "redirect_uri": settings.redirect_uri,
        "response_type": "code",
        "scope": gmail.SCOPE,
        "access_type": "offline",
        "prompt": prompt,
        "state": state,
    }
    if hint:
        params["login_hint"] = hint
    return gmail.AUTH_URL + "?" + urllib.parse.urlencode(params)


ConnectExtra = Callable[[str, dict, str], Awaitable[None]]


def _page(title: str, text: str, status: int = 200):
    from fastapi.responses import HTMLResponse
    html = (f"<!doctype html><meta charset=utf-8><title>{title}</title>"
            f"<body style='font-family:sans-serif;max-width:32rem;margin:4rem auto'>"
            f"<h2>{title}</h2><p>{text}</p></body>")
    return HTMLResponse(html, status_code=status)


def build_app(settings: SigninSettings, links: ConnectLinks, *, transport=None, save=None,
              connect_extra: ConnectExtra | None = None,
              consents: ConsentLinks | None = None):
    """A separate app with only the sign-in routes, served on its own port
    so a public address never reaches the queue API. `transport` and `save`
    are for tests; `connect_extra` records an inbox that isn't the main one
    (without it, only the main address can connect)."""
    from fastapi import FastAPI
    from fastapi.responses import RedirectResponse

    from sellbird.mailboxes import ConnectRefused
    from sellbird.secrets import SecretStoreUnavailable

    app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)

    pending: dict[str, tuple[float, ConnectLink]] = {}

    def _prune(now: float) -> None:
        for key in [k for k, (exp, _) in pending.items() if exp < now]:
            pending.pop(key, None)

    @app.get(START_PATH)
    async def start(link: str = ""):
        now = time.time()
        _prune(now)
        if len(pending) >= MAX_PENDING:
            return _page("Try again shortly", "Too many sign-ins are open.", 429)
        entry = links.take(link)
        if entry is None:
            return _page("Link expired",
                         "This sign-in link has expired or was already used. "
                         "Start again from the Connect mailbox button.", 403)
        state = secrets.token_urlsafe(24)
        pending[state] = (now + STATE_TTL_SECONDS, entry)
        hint = entry.address or (settings.address if not settings.domains else "")
        return RedirectResponse(
            consent_url(settings, state, hint, prompt="consent select_account"),
            status_code=302)

    @app.get(CALLBACK_PATH)
    async def callback(state: str = "", code: str = "", error: str = ""):
        now = time.time()
        _prune(now)
        held = pending.pop(state, None) if state else None
        entry = held[1] if held else (consents.take(state) if consents is not None else None)
        if entry is None:
            return _page("Sign-in expired", "Start again from the Connect mailbox button.", 400)
        if error or not code:
            return _page("Not connected", "Google did not grant access.", 400)
        got = await asyncio.to_thread(_exchange, settings, code, transport)
        if got is None:
            return _page("Not connected", "The sign-in didn't finish. Try again.", 400)
        address, record = got
        if (entry.address and address != entry.address) or not settings.allows(address):
            gmail.logger.warning("Hosted sign-in: an account outside the allowed "
                                 "addresses signed in; nothing saved")
            return _page("Not connected",
                         "That account can't be connected here. Sign in as a mailbox "
                         "on one of the sending domains, then try again.", 400)
        if settings.address and address == settings.address:
            await asyncio.to_thread(save or gmail._save_token, record)
        elif connect_extra is None:
            return _page("Not connected", "Only the main mailbox can connect here.", 400)
        else:
            try:
                await connect_extra(address, record, entry.warmup_started)
            except (ConnectRefused, SecretStoreUnavailable) as e:
                return _page("Not connected", str(e), 400)
        gmail.logger.info("Hosted sign-in: mailbox connected")
        return _page("Mailbox connected",
                     "Sellbird can now send from and read this mailbox. "
                     "You can close this tab.")

    @app.get("/health")
    async def health():
        return {"ok": True}

    return app


def _exchange(settings: SigninSettings, code: str, transport) -> tuple[str, dict] | None:
    """The signed-in address and the token record to keep, or None."""
    with httpx.Client(timeout=30, transport=transport) as client:
        resp = client.post(gmail.TOKEN_URL, data={
            "client_id": settings.client_id,
            "client_secret": settings.client_secret,
            "code": code,
            "grant_type": "authorization_code",
            "redirect_uri": settings.redirect_uri,
        })
    if resp.status_code != 200:
        gmail.logger.warning(f"Hosted sign-in: token exchange failed ({resp.status_code})")
        return None
    data = resp.json()
    if not data.get("refresh_token"):
        gmail.logger.warning("Hosted sign-in: Google returned no refresh token")
        return None
    record = {
        "refresh_token": data["refresh_token"],
        "scope": data.get("scope", gmail.SCOPE),
        "obtained_at": int(time.time()),
    }
    try:
        got = gmail.authorized_address(data.get("access_token", ""), transport)
    except Exception as e:  # noqa: BLE001 - network or a malformed answer
        gmail.logger.warning(f"Hosted sign-in: could not read the account ({type(e).__name__})")
        return None
    return (got or "").strip().lower(), record


async def save_extra_mailbox(store, secret_store, config, address: str, token: dict,
                             warmup_started: str) -> None:
    """Connect an extra Gmail inbox, or replace the sign-in of one already
    connected (a token that expired or was revoked)."""
    from sellbird.mailboxes import connect_oauth_mailbox, keychain_token, oauth_ref

    existing = await store.get_mailbox_by_address(address)
    if existing and existing.get("state") != "retired":
        if existing.get("connection") != "oauth" or existing.get("provider") != "google":
            from sellbird.mailboxes import ConnectRefused
            raise ConnectRefused("That inbox is connected another way already.")
        ref = existing.get("credential_ref") or oauth_ref(existing["id"])
        secret_store.set(ref, keychain_token(token, "Google"))
        return
    await connect_oauth_mailbox(store, secret_store, config, provider="google",
                                address=address, display_name="",
                                warmup_started_at=warmup_started, token=token)
