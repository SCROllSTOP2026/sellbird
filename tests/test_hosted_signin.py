"""Hosted Gmail sign-in: off unless configured, single-use links, allowed addresses only,
no token in the open."""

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


def _client(state, transport=None, saved=None, env=ENV, connect_extra=None, consents=None):
    links = hosted_signin.ConnectLinks()
    app = hosted_signin.build_app(
        hosted_signin.settings_from_env(env), links, transport=transport,
        save=(saved.append if saved is not None else None), connect_extra=connect_extra,
        consents=consents)
    client = TestClient(app)
    client.links = links
    return client


def _start(client, address="", warmup=""):
    link = client.links.issue(address, warmup)
    resp = client.get(hosted_signin.START_PATH, params={"link": link}, follow_redirects=False)
    assert resp.status_code == 302
    query = urllib.parse.parse_qs(urllib.parse.urlparse(resp.headers["location"]).query)
    return query


def test_settings_need_every_value_and_https():
    assert hosted_signin.settings_from_env(ENV) is not None
    for key in ("GMAIL_CLIENT_ID", "GMAIL_CLIENT_SECRET", "SELLBIRD_SIGNIN_URL"):
        assert hosted_signin.settings_from_env({**ENV, key: ""}) is None
    # Some allowed mailbox is needed: the main address or a sending domain.
    assert hosted_signin.settings_from_env({**ENV, "SELLBIRD_SIGNIN_ADDRESS": ""}) is None
    assert hosted_signin.settings_from_env(
        {**ENV, "SELLBIRD_SIGNIN_ADDRESS": "", "SELLBIRD_SIGNIN_DOMAINS": "send.example.net"})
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
    client = TestClient(hosted_signin.build_app(hosted_signin.settings_from_env(ENV),
                                                hosted_signin.ConnectLinks()))
    assert client.post("/v1/queue", json={}).status_code == 404
    assert client.get("/v1/mailboxes").status_code == 404


# ── Single-use links and sending domains ──

DOMAINS_ENV = {**ENV, "SELLBIRD_SIGNIN_DOMAINS": "send-one.example.net, @Send-Two.example.net"}


def test_domains_are_parsed_and_checked():
    settings = hosted_signin.settings_from_env(DOMAINS_ENV)
    assert settings.domains == ("send-one.example.net", "send-two.example.net")
    assert settings.allows(ADDRESS)
    assert settings.allows("Pat@Send-Two.example.net")
    assert not settings.allows("pat@example.com")
    assert not settings.allows("pat@evil-send-one.example.net")
    assert not settings.allows("pat@send-one.example.net.example.org")
    assert not settings.allows("not-an-address")


@pytest.mark.asyncio
async def test_start_needs_a_live_single_use_link(state):
    client = _client(state, env=DOMAINS_ENV)
    assert client.get(hosted_signin.START_PATH, follow_redirects=False).status_code == 403
    assert client.get(hosted_signin.START_PATH, params={"link": "made-up"},
                      follow_redirects=False).status_code == 403
    link = client.links.issue()
    first = client.get(hosted_signin.START_PATH, params={"link": link}, follow_redirects=False)
    assert first.status_code == 302
    again = client.get(hosted_signin.START_PATH, params={"link": link}, follow_redirects=False)
    assert again.status_code == 403


def test_links_expire():
    links = hosted_signin.ConnectLinks(ttl=-1)
    link = links.issue()
    assert links.take(link) is None


@pytest.mark.asyncio
async def test_extra_inbox_on_a_sending_domain_is_connected(state):
    calls: list = []

    async def connect_extra(address, token, warmup):
        calls.append((address, token["refresh_token"], warmup))

    saved: list = []
    client = _client(state, _google(signed_in_as="pat@send-one.example.net"), saved,
                     env=DOMAINS_ENV, connect_extra=connect_extra)
    query = _start(client, warmup="2026-01-05")
    assert "login_hint" not in query
    resp = client.get(hosted_signin.CALLBACK_PATH,
                      params={"state": query["state"][0], "code": "code-example"})
    assert resp.status_code == 200
    assert calls == [("pat@send-one.example.net", "refresh-example", "2026-01-05")]
    assert saved == []  # the main token file is untouched


@pytest.mark.asyncio
async def test_off_domain_account_is_refused_even_with_a_link(state):
    calls: list = []

    async def connect_extra(address, token, warmup):
        calls.append(address)

    for who in ("pat@example.com", "pat@other.example.org"):
        client = _client(state, _google(signed_in_as=who), env=DOMAINS_ENV,
                         connect_extra=connect_extra)
        query = _start(client)
        resp = client.get(hosted_signin.CALLBACK_PATH,
                          params={"state": query["state"][0], "code": "code-example"})
        assert resp.status_code == 400
        assert who not in resp.text
    assert calls == []


@pytest.mark.asyncio
async def test_link_for_one_address_refuses_another(state):
    calls: list = []

    async def connect_extra(address, token, warmup):
        calls.append(address)

    client = _client(state, _google(signed_in_as="sam@send-one.example.net"),
                     env=DOMAINS_ENV, connect_extra=connect_extra)
    query = _start(client, address="pat@send-one.example.net")
    assert query["login_hint"] == ["pat@send-one.example.net"]
    resp = client.get(hosted_signin.CALLBACK_PATH,
                      params={"state": query["state"][0], "code": "code-example"})
    assert resp.status_code == 400
    assert calls == []


@pytest.mark.asyncio
async def test_save_extra_mailbox_stores_and_replaces_the_sign_in(state):
    from types import SimpleNamespace

    from sellbird.mailboxes import MailboxStore
    from sellbird.secrets import MemorySecretBackend, SecretStore

    store = MailboxStore(state.db_path)
    secret_store = SecretStore(backend=MemorySecretBackend())
    config = SimpleNamespace(channels=SimpleNamespace(email=SimpleNamespace(provider="gmail")),
                             persona=SimpleNamespace(email=ADDRESS))
    addr = "pat@send-one.example.net"
    await hosted_signin.save_extra_mailbox(store, secret_store, config, addr,
                                           {"refresh_token": "first-example"}, "2026-01-05")
    row = await store.get_mailbox_by_address(addr)
    assert row["provider"] == "google" and row["connection"] == "oauth"
    assert str(row["warmup_started_at"]).startswith("2026-01-05")
    assert "first-example" in secret_store.get(row["credential_ref"])
    await hosted_signin.save_extra_mailbox(store, secret_store, config, addr,
                                           {"refresh_token": "second-example"}, "")
    assert "second-example" in secret_store.get(row["credential_ref"])
    assert len(await store.list_mailboxes()) == 1


@pytest.mark.asyncio
async def test_connect_link_endpoint(state):
    settings = hosted_signin.settings_from_env(DOMAINS_ENV)
    links = hosted_signin.ConnectLinks()
    client = TestClient(queue_api.build_app(state, TOKEN, signin=settings, links=links))
    headers = {"Authorization": f"Bearer {TOKEN}"}
    path = "/v1/mailboxes/connect-link"
    assert client.post(path, json={}).status_code == 401
    ok = client.post(path, json={"address": "pat@send-one.example.net",
                                 "warmup_started": "2026-01-05"}, headers=headers)
    assert ok.status_code == 200
    url = ok.json()["url"]
    assert url.startswith("https://sellbird.example.com/signin/gmail?link=")
    link = urllib.parse.parse_qs(urllib.parse.urlparse(url).query)["link"][0]
    entry = links.take(link)
    assert entry.address == "pat@send-one.example.net" and entry.warmup_started == "2026-01-05"
    refused = client.post(path, json={"address": "pat@example.com"}, headers=headers)
    assert refused.status_code == 422
    bad_day = client.post(path, json={"warmup_started": "next week"}, headers=headers)
    assert bad_day.status_code == 422
    off = TestClient(queue_api.build_app(state, TOKEN))
    assert off.post(path, json={}, headers=headers).status_code == 503


# ── Direct consent links, one per named mailbox ──

BULK = ["pat@send-one.example.net", "sam@send-one.example.net"]


def _state_of(url):
    return urllib.parse.parse_qs(urllib.parse.urlparse(url).query)["state"][0]


@pytest.mark.asyncio
async def test_consent_links_endpoint(state):
    settings = hosted_signin.settings_from_env(DOMAINS_ENV)
    client = TestClient(queue_api.build_app(
        state, TOKEN, signin=settings, links=hosted_signin.ConnectLinks(),
        consents=hosted_signin.ConsentLinks()))
    headers = {"Authorization": f"Bearer {TOKEN}"}
    path = "/v1/mailboxes/consent-links"
    assert client.post(path, json={"addresses": BULK}).status_code == 401
    ok = client.post(path, json={"addresses": BULK}, headers=headers)
    assert ok.status_code == 200
    body = ok.json()
    assert body["client_id"] == ENV["GMAIL_CLIENT_ID"]
    assert [x["address"] for x in body["links"]] == BULK
    for item in body["links"]:
        assert item["url"].startswith("https://accounts.google.com/")
        query = urllib.parse.parse_qs(urllib.parse.urlparse(item["url"]).query)
        assert query["login_hint"] == [item["address"]]
        assert query["prompt"] == ["consent"]
        assert "client-secret-example" not in item["url"]
    for bad in ([*BULK, "pat@example.com"], []):
        assert client.post(path, json={"addresses": bad}, headers=headers).status_code == 422
    off = TestClient(queue_api.build_app(state, TOKEN))
    assert off.post(path, json={"addresses": BULK}, headers=headers).status_code == 503


@pytest.mark.asyncio
async def test_consent_link_connects_only_its_own_address_once(state):
    calls: list = []

    async def connect_extra(address, token, warmup):
        calls.append((address, warmup))

    settings = hosted_signin.settings_from_env(DOMAINS_ENV)
    consents = hosted_signin.ConsentLinks()
    client = _client(state, _google(signed_in_as=BULK[0]), env=DOMAINS_ENV,
                     connect_extra=connect_extra, consents=consents)
    links = consents.issue(settings, BULK, "2026-01-05")
    mine, other = (_state_of(x["url"]) for x in links)
    # signed in as pat, so sam's link connects nothing
    assert client.get(hosted_signin.CALLBACK_PATH,
                      params={"state": other, "code": "c"}).status_code == 400
    assert calls == []
    params = {"state": mine, "code": "c"}
    assert client.get(hosted_signin.CALLBACK_PATH, params=params).status_code == 200
    assert client.get(hosted_signin.CALLBACK_PATH, params=params).status_code == 400
    assert calls == [(BULK[0], "2026-01-05")]


def test_consent_links_expire_are_replaced_and_limited():
    settings = hosted_signin.settings_from_env(DOMAINS_ENV)
    expired = hosted_signin.ConsentLinks(ttl=-1)
    assert expired.take(_state_of(expired.issue(settings, BULK)[0]["url"])) is None
    links = hosted_signin.ConsentLinks(limit=2)
    first = links.issue(settings, BULK)
    second = links.issue(settings, BULK)
    assert links.take(_state_of(first[0]["url"])) is None
    assert links.take(_state_of(second[0]["url"])).address == BULK[0]
    assert hosted_signin.ConsentLinks(limit=1).issue(settings, BULK) is None


def test_encrypted_file_backend_round_trip(tmp_path):
    from cryptography.fernet import Fernet

    from sellbird.secrets import SecretStore, backend_from_env

    assert backend_from_env({}, tmp_path) is None
    key = Fernet.generate_key().decode()
    backend = backend_from_env({"SELLBIRD_SECRET_KEY": key}, tmp_path)
    store = SecretStore(backend=backend)
    store.set("mailbox:abc:oauth", '{"refresh_token":"secret-example"}')
    on_disk = (tmp_path / "secrets.enc.json").read_text()
    assert "secret-example" not in on_disk
    assert oct((tmp_path / "secrets.enc.json").stat().st_mode & 0o777) == "0o600"
    again = SecretStore(backend=backend_from_env({"SELLBIRD_SECRET_KEY": key}, tmp_path))
    assert "secret-example" in again.get("mailbox:abc:oauth")
    other = SecretStore(backend=backend_from_env(
        {"SELLBIRD_SECRET_KEY": Fernet.generate_key().decode()}, tmp_path))
    assert other.get("mailbox:abc:oauth") is None
    with pytest.raises(ValueError):
        backend_from_env({"SELLBIRD_SECRET_KEY": "not-a-key"}, tmp_path)
