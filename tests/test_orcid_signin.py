''' Sign in through orcid.org: /login/orcid and /login/orcid/callback.

    The two views and their helpers are lifted out of dis_responder.py with ast
    (the module needs a config file and a database to import) and run inside a
    minimal Flask app, against a fake orcid.org and a fake roster. So these are
    tests of the real code path - state, replay, token exchange, roster
    decision, session - not of its source text.

    What is NOT covered, because it cannot be from here: that orcid.org accepts
    the registered redirect URI, and that the pod can reach orcid.org. Those are
    the sandbox's job.
'''

import ast
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit
import secrets as real_secrets

import pytest
import requests as real_requests
from flask import Flask, make_response, redirect, session, request, url_for
from markupsafe import Markup, escape

ROOT = Path(__file__).resolve().parents[1]
SOURCE = (ROOT / 'api' / 'dis_responder.py').read_text(encoding='utf-8')
_TREE = ast.parse(SOURCE)
_FUNCS = {n.name: n for n in _TREE.body if isinstance(n, ast.FunctionDef)}

JANELIAN = '0000-0002-1825-0097'
OTHER = '0000-0001-5109-3700'
STRANGER = '0000-0003-1234-5678'
SHARED = '0000-0002-9999-9991'

VIEWS = ('orcid_oauth_config', 'orcid_redirect_uri', 'orcid_authorize_url',
         'orcid_exchange_code', 'roster_signin_decision', '_orcid_signin_page',
         'orcid_login', 'orcid_callback', 'may_sign_in', 'display_person_name', '_safe_next')


class FakeResponse:
    def __init__(self, status=200, body=None, bad_json=False):
        self.status_code = status
        self._body = body
        self._bad_json = bad_json

    def json(self):
        if self._bad_json:
            raise ValueError('not json')
        return self._body


class FakeRequests:
    ''' Stands in for the requests module: records the POST, answers from `reply`. '''
    RequestException = real_requests.RequestException

    def __init__(self):
        self.reply = FakeResponse(200, {"orcid": JANELIAN, "name": "Test Person"})
        self.calls = []

    def post(self, url, **kwargs):
        self.calls.append((url, kwargs))
        if isinstance(self.reply, Exception):
            raise self.reply
        return self.reply


class FakeCursor(list):
    def limit(self, count):
        return FakeCursor(self[:count])


class FakeOrcid:
    def __init__(self, docs):
        self.docs = docs
        self.broken = False

    def find(self, query):
        if self.broken:
            raise RuntimeError('database down')
        return FakeCursor(d for d in self.docs if d.get('orcid') == query.get('orcid'))


@pytest.fixture
def env(monkeypatch):
    for name in ('ORCID_CLIENT_ID', 'ORCID_CLIENT_SECRET', 'DIS_ORCID_ENV',
                 'DIS_ORCID_REDIRECT_URI'):
        monkeypatch.delenv(name, raising=False)
    return monkeypatch


@pytest.fixture
def rig(env):
    ''' A Flask app with the real views wired to fakes. '''
    env.setenv('ORCID_CLIENT_ID', 'APP-TEST')
    env.setenv('ORCID_CLIENT_SECRET', 'shh-its-a-secret')
    app = Flask(__name__)
    app.secret_key = 'test-secret'
    fake = FakeRequests()
    roster = FakeOrcid([
        {"orcid": JANELIAN, "given": ["Ada"], "family": ["Lovelace"]},
        {"orcid": OTHER, "alumni": True, "workerType": "Employee"},
        {"orcid": '0000-0002-0000-0001', "alumni": True, "workerType": "Contingent Worker"},
        {"orcid": SHARED}, {"orcid": SHARED},
    ])
    photos = []
    ns = {'os': __import__('os'), 'secrets': real_secrets, 'requests': fake,
          'urlencode': __import__('urllib.parse').parse.urlencode,
          'urlsplit': urlsplit, 'session': session, 'request': request,
          'redirect': redirect, 'url_for': url_for, 'make_response': make_response,
          'render_template': lambda _t, urlroot=None, title='', message='': f"{title}|{message}",
          'render_warning': lambda msg, *a, **k: msg, 'safe': Markup, 'escape': escape,
          'ORCID_RE': re.compile(r'^\d{4}-\d{4}-\d{4}-\d{3}[\dX]$'),
          'ORCID_HOSTS': {'sandbox': 'https://sandbox.orcid.org',
                          'production': 'https://orcid.org'},
          'ORCID_OAUTH_KEY': 'orcid_oauth', 'ORCID_OAUTH_SCOPE': '/authenticate',
          'ORCID_OAUTH_TIMEOUT': 10, 'RESTRICTED_SESSION_KEY': 'orcid',
          'DB': {'dis': SimpleNamespace(orcid=roster)}, 'app': app,
          '_refresh_photo': lambda person: photos.append(person['orcid']),
          'datetime': datetime, 'timedelta': timedelta, 'timezone': timezone}
    for name in VIEWS:
        exec(ast.get_source_segment(SOURCE, _FUNCS[name]), ns)    # pylint: disable=W0122
    app.add_url_rule('/login/orcid', 'orcid_login', ns['orcid_login'])
    app.add_url_rule('/login/orcid/callback', 'orcid_callback', ns['orcid_callback'])
    return SimpleNamespace(app=app, ns=ns, fake=fake, roster=roster, photos=photos)


def start(client, next_url=None):
    ''' Begin a sign-in; return the state ORCID would send back. '''
    resp = client.get('/login/orcid', query_string={"next": next_url} if next_url else None)
    assert resp.status_code == 302
    return resp, parse_qs(urlsplit(resp.headers['Location']).query)['state'][0]


# --- configuration ---------------------------------------------------------------

def test_off_until_both_credentials_are_set(rig, env):
    env.delenv('ORCID_CLIENT_SECRET')
    assert rig.ns['orcid_oauth_config']() is None
    env.setenv('ORCID_CLIENT_SECRET', 'x')
    assert rig.ns['orcid_oauth_config']() is not None


def test_sandbox_is_the_default_and_production_must_be_named(rig, env):
    assert rig.ns['orcid_oauth_config']()['host'] == 'https://sandbox.orcid.org'
    env.setenv('DIS_ORCID_ENV', 'production')
    assert rig.ns['orcid_oauth_config']()['host'] == 'https://orcid.org'
    env.setenv('DIS_ORCID_ENV', ' Production ')
    assert rig.ns['orcid_oauth_config']()['env'] == 'production'


def test_an_unrecognized_environment_name_turns_it_off_rather_than_guessing(rig, env):
    env.setenv('DIS_ORCID_ENV', 'prod')
    assert rig.ns['orcid_oauth_config']() is None


def test_both_routes_answer_503_when_unconfigured(rig, env):
    env.delenv('ORCID_CLIENT_ID')
    client = rig.app.test_client()
    assert client.get('/login/orcid').status_code == 503
    assert client.get('/login/orcid/callback?code=a&state=b').status_code == 503


# --- the trip out ----------------------------------------------------------------

def test_login_sends_the_browser_to_orcid_with_the_expected_query(rig):
    resp, _state = start(rig.app.test_client())
    parts = urlsplit(resp.headers['Location'])
    assert f"{parts.scheme}://{parts.netloc}{parts.path}" == 'https://sandbox.orcid.org/oauth/authorize'
    query = parse_qs(parts.query)
    assert query['client_id'] == ['APP-TEST']
    assert query['response_type'] == ['code']
    assert query['scope'] == ['/authenticate']
    assert query['redirect_uri'] == ['http://localhost/login/orcid/callback']
    assert 'shh-its-a-secret' not in resp.headers['Location']    # the secret never rides the URL


def test_the_state_is_unpredictable_and_new_every_time(rig):
    client = rig.app.test_client()
    states = {start(client)[1] for _ in range(5)}
    assert len(states) == 5
    assert all(len(s) >= 24 for s in states)


def test_the_registered_redirect_uri_can_be_set_explicitly(rig, env):
    env.setenv('DIS_ORCID_REDIRECT_URI', 'https://dis.int.example/login/orcid/callback')
    resp, _ = start(rig.app.test_client())
    assert parse_qs(urlsplit(resp.headers['Location']).query)['redirect_uri'] == \
        ['https://dis.int.example/login/orcid/callback']


# --- the trip back ---------------------------------------------------------------

def test_a_good_sign_in_lands_on_the_page_that_was_asked_for(rig):
    client = rig.app.test_client()
    _, state = start(client, '/doiui/10.1/x')
    resp = client.get('/login/orcid/callback', query_string={"code": "abc", "state": state})
    assert resp.status_code == 302
    assert resp.headers['Location'].endswith('/doiui/10.1/x')
    with client.session_transaction() as sess:
        assert sess['orcid'] == JANELIAN
        assert 'orcid_oauth' not in sess          # the one-time state is gone
    assert rig.photos == [JANELIAN]


def test_the_token_exchange_carries_the_secret_in_the_body_to_the_right_host(rig):
    client = rig.app.test_client()
    _, state = start(client)
    client.get('/login/orcid/callback', query_string={"code": "abc", "state": state})
    url, kwargs = rig.fake.calls[0]
    assert url == 'https://sandbox.orcid.org/oauth/token'
    assert kwargs['data']['client_secret'] == 'shh-its-a-secret'
    assert kwargs['data']['code'] == 'abc'
    assert kwargs['data']['grant_type'] == 'authorization_code'
    assert kwargs['timeout'] == 10


@pytest.mark.parametrize('nxt', ['https://evil.example/', '//evil.example/', '/\\evil.example'])
def test_next_cannot_become_an_open_redirect(rig, nxt):
    client = rig.app.test_client()
    _, state = start(client, nxt)
    resp = client.get('/login/orcid/callback', query_string={"code": "abc", "state": state})
    assert resp.headers['Location'].endswith('/') and 'evil' not in resp.headers['Location']


def test_a_callback_with_the_wrong_state_is_refused_before_any_exchange(rig):
    client = rig.app.test_client()
    start(client)
    resp = client.get('/login/orcid/callback', query_string={"code": "abc", "state": "forged"})
    assert resp.status_code == 400
    assert rig.fake.calls == []
    with client.session_transaction() as sess:
        assert 'orcid' not in sess


def test_a_callback_nobody_started_is_refused(rig):
    resp = rig.app.test_client().get('/login/orcid/callback',
                                     query_string={"code": "abc", "state": "anything"})
    assert resp.status_code == 400
    assert rig.fake.calls == []


def test_a_callback_with_no_state_at_all_is_refused(rig):
    client = rig.app.test_client()
    start(client)
    assert client.get('/login/orcid/callback', query_string={"code": "abc"}).status_code == 400
    assert rig.fake.calls == []


def test_a_callback_cannot_be_replayed(rig):
    client = rig.app.test_client()
    _, state = start(client)
    first = client.get('/login/orcid/callback', query_string={"code": "abc", "state": state})
    assert first.status_code == 302
    again = client.get('/login/orcid/callback', query_string={"code": "abc", "state": state})
    assert again.status_code == 400
    assert len(rig.fake.calls) == 1


def test_a_callback_started_in_another_browser_is_refused(rig):
    _, state = start(rig.app.test_client())
    resp = rig.app.test_client().get('/login/orcid/callback',
                                     query_string={"code": "abc", "state": state})
    assert resp.status_code == 400
    assert rig.fake.calls == []


def test_pressing_deny_at_orcid_is_explained_not_signed_in(rig):
    client = rig.app.test_client()
    _, state = start(client)
    resp = client.get('/login/orcid/callback',
                      query_string={"error": "access_denied", "state": state})
    assert resp.status_code == 400
    assert rig.fake.calls == []
    with client.session_transaction() as sess:
        assert 'orcid' not in sess


def test_a_missing_code_is_refused(rig):
    client = rig.app.test_client()
    _, state = start(client)
    assert client.get('/login/orcid/callback', query_string={"state": state}).status_code == 400


# --- what ORCID says -------------------------------------------------------------

@pytest.mark.parametrize('reply', [
    FakeResponse(400, {"error": "invalid_grant"}),
    FakeResponse(200, {}),                                  # no iD at all
    FakeResponse(200, {"orcid": ""}),
    FakeResponse(200, {"orcid": "<script>alert(1)</script>"}),
    FakeResponse(200, {"orcid": "not-an-id"}),
    FakeResponse(200, bad_json=True),
    real_requests.ConnectionError('refused'),
    real_requests.Timeout('slow'),
])
def test_a_bad_answer_from_orcid_never_signs_anyone_in(rig, reply):
    rig.fake.reply = reply
    client = rig.app.test_client()
    _, state = start(client)
    resp = client.get('/login/orcid/callback', query_string={"code": "abc", "state": state})
    assert resp.status_code == 502
    with client.session_transaction() as sess:
        assert 'orcid' not in sess


def test_an_error_page_does_not_echo_the_secret(rig):
    rig.fake.reply = real_requests.ConnectionError('boom shh-its-a-secret')
    client = rig.app.test_client()
    _, state = start(client)
    resp = client.get('/login/orcid/callback', query_string={"code": "abc", "state": state})
    assert b'shh-its-a-secret' not in resp.data


# --- what the roster says --------------------------------------------------------

def test_an_iD_that_is_not_on_the_roster_is_named_back_and_refused(rig):
    rig.fake.reply = FakeResponse(200, {"orcid": STRANGER})
    client = rig.app.test_client()
    _, state = start(client)
    resp = client.get('/login/orcid/callback', query_string={"code": "abc", "state": state})
    assert resp.status_code == 403
    assert STRANGER.encode() in resp.data       # they can see which iD ORCID gave us
    with client.session_transaction() as sess:
        assert 'orcid' not in sess


def test_a_departed_employee_is_refused_but_a_departed_contingent_worker_is_not(rig):
    for iD, status in ((OTHER, 403), ('0000-0002-0000-0001', 302)):
        rig.fake.reply = FakeResponse(200, {"orcid": iD})
        client = rig.app.test_client()
        _, state = start(client)
        resp = client.get('/login/orcid/callback', query_string={"code": "abc", "state": state})
        assert resp.status_code == status, iD


def test_an_iD_on_two_roster_records_is_not_guessed_at(rig):
    rig.fake.reply = FakeResponse(200, {"orcid": SHARED})
    client = rig.app.test_client()
    _, state = start(client)
    resp = client.get('/login/orcid/callback', query_string={"code": "abc", "state": state})
    assert resp.status_code == 409
    with client.session_transaction() as sess:
        assert 'orcid' not in sess


def test_an_unreadable_roster_denies_rather_than_admits(rig):
    rig.roster.broken = True
    client = rig.app.test_client()
    _, state = start(client)
    resp = client.get('/login/orcid/callback', query_string={"code": "abc", "state": state})
    assert resp.status_code == 503
    with client.session_transaction() as sess:
        assert 'orcid' not in sess


def test_signing_in_replaces_whatever_the_session_held(rig):
    client = rig.app.test_client()
    with client.session_transaction() as sess:
        sess['orcid'] = OTHER
        sess['leftover'] = 'x'
    _, state = start(client)
    client.get('/login/orcid/callback', query_string={"code": "abc", "state": state})
    with client.session_transaction() as sess:
        assert sess['orcid'] == JANELIAN
        assert 'leftover' not in sess
