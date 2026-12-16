"""Hosted Gmail sign-in for the queue API.

`sellbird gmail auth` waits for Google on http://localhost:8765, which only
works on the machine in front of you. A hosted Sellbird (a container with no
browser) needs the round-trip to land on its own public address instead.

The page is off unless every setting is present, and it can only connect the
one address named in SELLBIRD_SIGNIN_ADDRESS: a sign-in as any other account
saves nothing. It runs on its own port (SELLBIRD_SIGNIN_PORT, default 8081)
beside the queue API, so the public address you give Google reaches these
two pages and nothing else. The refresh token goes to the same token file the CLI writes,
so keep that directory on a persistent volume. Nothing here logs a token, a
code or a full address.
"""

from __future__ import annotations

import asyncio
import secrets
import time
import urllib.parse
from dataclasses import dataclass

import httpx

from sellbird.integrations import gmail

START_PATH = "/signin/gmail"
CALLBACK_PATH = "/signin/gmail/callback"
STATE_TTL_SECONDS = 600
MAX_PENDING = 20


@dataclass(frozen=True)
class SigninSettings:
    client_id: str
    client_secret: str
    public_url: str
    address: str

    @property
    def redirect_uri(self) -> str:
        return self.public_url.rstrip("/") + CALLBACK_PATH


def settings_from_env(environ) -> SigninSettings | None:
    """Every value present, or None (the page stays off)."""
    values = {
        "client_id": (environ.get("GMAIL_CLIENT_ID") or "").strip(),
        "client_secret": (environ.get("GMAIL_CLIENT_SECRET") or "").strip(),
        "public_url": (environ.get("SELLBIRD_SIGNIN_URL") or "").strip(),
        "address": (environ.get("SELLBIRD_SIGNIN_ADDRESS") or "").strip().lower(),
    }
    if not all(values.values()) or not values["public_url"].startswith("https://"):
        return None
    return SigninSettings(**values)


def _page(title: str, text: str, status: int = 200):
    from fastapi.responses import HTMLResponse
    html = (f"<!doctype html><meta charset=utf-8><title>{title}</title>"
            f"<body style='font-family:sans-serif;max-width:32rem;margin:4rem auto'>"
            f"<h2>{title}</h2><p>{text}</p></body>")
    return HTMLResponse(html, status_code=status)


def build_app(settings: SigninSettings, *, transport=None, save=None):
    """A separate app with only the two sign-in routes, served on its own port
    so a public address never reaches the queue API. `transport` and `save`
    are for tests."""
    from fastapi import FastAPI
    from fastapi.responses import RedirectResponse

    app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)

    pending: dict[str, float] = {}

    def _prune(now: float) -> None:
        for key in [k for k, exp in pending.items() if exp < now]:
            pending.pop(key, None)

    @app.get(START_PATH)
    async def start():
        now = time.time()
        _prune(now)
        if len(pending) >= MAX_PENDING:
            return _page("Try again shortly", "Too many sign-ins are open.", 429)
        state = secrets.token_urlsafe(24)
        pending[state] = now + STATE_TTL_SECONDS
        url = gmail.AUTH_URL + "?" + urllib.parse.urlencode({
            "client_id": settings.client_id,
            "redirect_uri": settings.redirect_uri,
            "response_type": "code",
            "scope": gmail.SCOPE,
            "access_type": "offline",
            "prompt": "consent",
            "login_hint": settings.address,
            "state": state,
        })
        return RedirectResponse(url, status_code=302)

    @app.get(CALLBACK_PATH)
    async def callback(state: str = "", code: str = "", error: str = ""):
        now = time.time()
        _prune(now)
        if not state or pending.pop(state, None) is None:
            return _page("Sign-in expired", "Start again from the sign-in link.", 400)
        if error or not code:
            return _page("Not connected", "Google did not grant access.", 400)
        ok = await asyncio.to_thread(_finish, settings, code, transport, save)
        if not ok:
            return _page("Not connected",
                         "Sign in with the mailbox this page is set up for, "
                         "then try again.", 400)
        return _page("Mailbox connected",
                     "Sellbird can now send from and read this mailbox. "
                     "You can close this tab.")

    @app.get("/health")
    async def health():
        return {"ok": True}

    return app


def _finish(settings: SigninSettings, code: str, transport, save) -> bool:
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
        return False
    data = resp.json()
    if not data.get("refresh_token"):
        gmail.logger.warning("Hosted sign-in: Google returned no refresh token")
        return False
    record = {
        "refresh_token": data["refresh_token"],
        "scope": data.get("scope", gmail.SCOPE),
        "obtained_at": int(time.time()),
    }
    try:
        got = gmail.authorized_address(data.get("access_token", ""), transport)
    except Exception as e:  # noqa: BLE001 - network or a malformed answer
        gmail.logger.warning(f"Hosted sign-in: could not read the account ({type(e).__name__})")
        return False
    if got != settings.address:
        gmail.logger.warning("Hosted sign-in: a different account signed in; nothing saved")
        return False
    (save or gmail._save_token)(record)
    gmail.logger.info("Hosted sign-in: mailbox connected")
    return True
