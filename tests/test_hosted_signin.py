"""Hosted Gmail sign-in: off unless configured, one address only, no token in the open."""

import os
import tempfile
import urllib.parse

import httpx
import pytest
import pytest_asyncio
from fastapi.testclient import TestClient

from sellbird import hosted_signin, queue_api
from sellbird.state import StateManager

TOKEN = "t" * 40
ADDRESS = "sender@example.com"
ENV = {
    "GMAIL_CLIENT_ID": "client-id.example",
    "GMAIL_CLIENT_SECRET": "client-secret-example",
    "SELLBIRD_SIGNIN_URL": "https://sellbird.example.com",
    "SELLBIRD_SIGNIN_ADDRESS": ADDRESS,
}


@pytest_asyncio.fixture
async def state():
    with tempfile.TemporaryDirectory() as tmpdir:
        sm = StateManager(os.path.join(tmpdir, "test.db"))
        await sm.init_db()
        yield sm


def _google(signed_in_as=ADDRESS, refresh="refresh-example", token_status=200):
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/token"):
            body = {"access_token": "access-example", "scope": "s"}
            if refresh:
                body["refresh_token"] = refresh
            return httpx.Response(token_status, json=body)
        if request.url.path.endswith("/profile"):
            return httpx.Response(200, json={"emailAddress": signed_in_as})
        return httpx.Response(404)
    return httpx.MockTransport(handler)


def _client(state, transport=None, saved=None, env=ENV):
    app = hosted_signin.build_app(
        hosted_signin.settings_from_env(env), transport=transport,
        save=(saved.append if saved is not None else None))
    return TestClient(app)


def _start(client):
    resp = client.get(hosted_signin.START_PATH, follow_redirects=False)
    assert resp.status_code == 302
    query = urllib.parse.parse_qs(urllib.parse.urlparse(resp.headers["location"]).query)
    return query


def test_settings_need_every_value_and_https():
    assert hosted_signin.settings_from_env(ENV) is not None
    for key in ENV:
        assert hosted_signin.settings_from_env({**ENV, key: ""}) is None
    assert hosted_signin.settings_from_env(
        {**ENV, "SELLBIRD_SIGNIN_URL": "http://sellbird.example.com"}) is None


@pytest.mark.asyncio
async def test_start_redirects_to_google_with_hosted_callback(state):
    query = _start(_client(state))
    assert query["redirect_uri"] == ["https://sellbird.example.com/signin/gmail/callback"]
    assert query["login_hint"] == [ADDRESS]
    assert query["access_type"] == ["offline"]
    assert "client_secret" not in query


@pytest.mark.asyncio
async def test_callback_saves_token_for_the_named_address(state):
    saved: list = []
    client = _client(state, _google(), saved)
    query = _start(client)
    resp = client.get(hosted_signin.CALLBACK_PATH,
                      params={"state": query["state"][0], "code": "code-example"})
    assert resp.status_code == 200
    assert "connected" in resp.text
    assert saved and saved[0]["refresh_token"] == "refresh-example"
    assert "refresh-example" not in resp.text


@pytest.mark.asyncio
async def test_other_account_saves_nothing(state):
    saved: list = []
    client = _client(state, _google(signed_in_as="someone@example.org"), saved)
    query = _start(client)
    resp = client.get(hosted_signin.CALLBACK_PATH,
                      params={"state": query["state"][0], "code": "code-example"})
    assert resp.status_code == 400
    assert saved == []
    assert "someone@example.org" not in resp.text


@pytest.mark.asyncio
async def test_unknown_or_reused_state_is_refused(state):
    saved: list = []
    client = _client(state, _google(), saved)
    bad = client.get(hosted_signin.CALLBACK_PATH, params={"state": "made-up", "code": "c"})
    assert bad.status_code == 400
    query = _start(client)
    params = {"state": query["state"][0], "code": "code-example"}
    assert client.get(hosted_signin.CALLBACK_PATH, params=params).status_code == 200
    assert client.get(hosted_signin.CALLBACK_PATH, params=params).status_code == 400
    assert len(saved) == 1


@pytest.mark.asyncio
async def test_no_refresh_token_or_failed_exchange_saves_nothing(state):
    for transport in (_google(refresh=None), _google(token_status=400)):
        saved: list = []
        client = _client(state, transport, saved)
        query = _start(client)
        resp = client.get(hosted_signin.CALLBACK_PATH,
                          params={"state": query["state"][0], "code": "code-example"})
        assert resp.status_code == 400
        assert saved == []



@pytest.mark.asyncio
async def test_queue_api_has_no_signin_routes(state):
    client = TestClient(queue_api.build_app(state, TOKEN))
    assert client.get(hosted_signin.START_PATH).status_code == 401
    headers = {"Authorization": f"Bearer {TOKEN}"}
    assert client.get(hosted_signin.START_PATH, headers=headers).status_code == 404


def test_signin_app_has_no_queue_routes():
    client = TestClient(hosted_signin.build_app(hosted_signin.settings_from_env(ENV)))
    assert client.post("/v1/queue", json={}).status_code == 404
    assert client.get("/v1/mailboxes").status_code == 404
