''' Sign in through orcid.org: /login/orcid and /login/orcid/callback, and what
    a sign-in means afterwards (how long it lasts, what signing out does, where
    it is recorded).

    The views and their helpers are lifted out of dis_responder.py with ast
    (the module needs a config file and a database to import) and run inside a
    minimal Flask app, against a fake orcid.org, a fake roster and fake
    collections. The constants are lifted the same way rather than retyped, so
    a test that asserts the scope or a limit asserts the value the application
    really uses. So these are tests of the real code path - state, replay,
    token exchange, roster decision, session - not of its source text.

    What is NOT covered, because it cannot be from here: that orcid.org accepts
    the registered redirect URI and the openid scope, that it asks for the
    password again when sent prompt=login, and that the pod can reach
    orcid.org. Those are seen by signing in on a local run (api/run_local.sh),
    which goes through orcid.org itself.
'''

import ast
import os
import re
from datetime import datetime, timedelta, timezone
from functools import wraps
from html import unescape
from pathlib import Path
from time import time as real_time
from types import SimpleNamespace
from urllib.parse import parse_qs, urlencode, urlsplit
import secrets as real_secrets

import pytest
import requests as real_requests
from flask import Flask, g, make_response, redirect, session, request, url_for
from markupsafe import Markup, escape
from werkzeug.security import check_password_hash, generate_password_hash

ROOT = Path(__file__).resolve().parents[1]
SOURCE = (ROOT / 'api' / 'dis_responder.py').read_text(encoding='utf-8')
_TREE = ast.parse(SOURCE)
_FUNCS = {n.name: n for n in _TREE.body if isinstance(n, ast.FunctionDef)}
_ASSIGNS = {t.id: n for n in _TREE.body if isinstance(n, ast.Assign)
            for t in n.targets if isinstance(t, ast.Name)}

JANELIAN = '0000-0002-1825-0097'
OTHER = '0000-0001-5109-3700'
STRANGER = '0000-0003-1234-5678'
SHARED = '0000-0002-9999-9991'
PASSWORD = 'correct horse battery staple'
# Hashed once: scrypt is slow on purpose, and the rig is built for every test.
PASSWORD_HASH = generate_password_hash(PASSWORD)
NO_SUCH_USER_HASH = generate_password_hash(real_secrets.token_urlsafe(32))

VIEWS = ('orcid_oauth_config', 'orcid_redirect_uri', 'orcid_authorize_url',
         'orcid_exchange_code', 'roster_signin_decision', '_orcid_signin_page',
         'orcid_login', 'orcid_callback', 'may_sign_in', 'display_person_name', '_safe_next',
         '_session_hours', '_session_lapsed', 'current_user', '_start_session',
         '_record_sign_in', '_auth_record', '_credential_count', '_restriction_unavailable',
         '_utcnow', '_login_attempts', '_attempt_keys', '_too_many_attempts',
         '_note_failed_attempt', '_forget_attempts', 'login', 'logout', 'restricted')
# Module-level settings the views read, taken from the source so the tests
# cannot drift from it.
CONSTANTS = ('ORCID_RE', 'RESTRICTED_SESSION_KEY', 'SESSION_STARTED_KEY', 'AUTH_COLLECTION',
             'LOGIN_ATTEMPT_COLLECTION', 'LOGIN_ATTEMPT_WINDOW', 'LOGIN_ATTEMPTS_PER_ADDRESS',
             'LOGIN_ATTEMPTS_PER_ID', 'LOGIN_ATTEMPT_INDEXED', 'ORCID_HOSTS',
             'ORCID_OAUTH_KEY', 'ORCID_OAUTH_SCOPE', 'ORCID_OAUTH_TIMEOUT',
             'ORCID_STATE_SECONDS', 'ORCID_REAUTH_KEY', 'ORCID_HELP_URL',
             'PASSWORD_LINK_ON_SIGNIN')
# Compiled once, here, and run into a fresh namespace for every test.
# ast.get_source_segment re-splits the whole file on each call, which at this
# file's size is most of a second a time; every statement lifted is top-level,
# so its lines are its source.
_LINES = SOURCE.split('\n')
_CODE = [compile('\n'.join(_LINES[node.lineno - 1:node.end_lineno]), 'dis_responder.py', 'exec')
         for node in [_ASSIGNS[name] for name in CONSTANTS] + [_FUNCS[name] for name in VIEWS]]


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
    ''' Stands in for the requests module: records the POST, answers from `reply`.
        Like orcid.org, it honors an authorization code once: a second exchange
        of the same code is refused. '''
    RequestException = real_requests.RequestException

    def __init__(self):
        self.reply = FakeResponse(200, {"orcid": JANELIAN, "name": "Test Person"})
        self.calls = []
        self.spent = set()

    def post(self, url, **kwargs):
        self.calls.append((url, kwargs))
        if isinstance(self.reply, Exception):
            raise self.reply
        code = kwargs['data']['code']
        if code in self.spent:
            return FakeResponse(400, {"error": "invalid_grant"})
        self.spent.add(code)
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

    def find_one(self, query):
        found = self.find(query)
        return found[0] if found else None


class FakeAuth:
    ''' Enough of the user_auth collection: one document per iD. '''

    def __init__(self):
        self.docs = {}
        self.broken = False

    def _check(self):
        if self.broken:
            raise RuntimeError('database down')

    def find_one(self, query):
        self._check()
        return self.docs.get(query.get('orcid'))

    def update_one(self, query, update, upsert=False):
        self._check()
        doc = self.docs.get(query['orcid'])
        if doc is None:
            if not upsert:
                return
            doc = self.docs[query['orcid']] = {"orcid": query['orcid'],
                                               **update.get('$setOnInsert', {})}
        doc.update(update.get('$set', {}))

    def count_documents(self, query):
        self._check()
        if query == {"password": {"$exists": True}}:
            return sum(1 for d in self.docs.values() if 'password' in d)
        if query == {}:
            return len(self.docs)
        raise NotImplementedError(f"the fake does not answer {query}")


class FakeAttempts:
    ''' Enough of the login_attempts collection for the limiter. '''

    def __init__(self):
        self.docs = []
        self.broken = False

    def _check(self):
        if self.broken:
            raise ConnectionError('mongo is down')

    def create_index(self, _keys, **_options):
        self._check()

    def _match(self, query):
        since = query.get('at', {}).get('$gte')
        return [d for d in self.docs
                if d['key'] == query['key'] and (since is None or d['at'] >= since)]

    def count_documents(self, query):
        self._check()
        return len(self._match(query))

    def find_one(self, query, sort=None):    # pylint: disable=W0613
        self._check()
        found = sorted(self._match(query), key=lambda d: d['at'])
        return found[0] if found else None

    def insert_many(self, docs):
        self._check()
        self.docs.extend(docs)

    def delete_many(self, query):
        self._check()
        self.docs = [d for d in self.docs if d['key'] != query['key']]


class FakeDb:
    ''' A database whose collections answer to db.name and db['name'] alike. '''

    def __init__(self, **collections):
        self.__dict__.update(collections)

    def __getitem__(self, name):
        return self.__dict__[name]


class Clock:
    ''' time() that a test can move forward. '''

    def __init__(self):
        self.offset = 0

    def __call__(self):
        return real_time() + self.offset


@pytest.fixture
def env(monkeypatch):
    for name in ('ORCID_CLIENT_ID', 'ORCID_CLIENT_SECRET', 'DIS_ORCID_ENV',
                 'DIS_ORCID_REDIRECT_URI', 'DIS_SESSION_HOURS'):
        monkeypatch.delenv(name, raising=False)
    return monkeypatch


@pytest.fixture
def rig(env):
    ''' A Flask app with the real views wired to fakes. '''
    env.setenv('ORCID_CLIENT_ID', 'APP-TEST')
    env.setenv('ORCID_CLIENT_SECRET', 'shh-its-a-secret')
    env.setenv('DIS_ORCID_ENV', 'sandbox')
    app = Flask(__name__)
    app.secret_key = 'test-secret'
    fake = FakeRequests()
    roster = FakeOrcid([
        {"orcid": JANELIAN, "given": ["Ada"], "family": ["Lovelace"]},
        {"orcid": OTHER, "alumni": True, "workerType": "Employee"},
        {"orcid": '0000-0002-0000-0001', "alumni": True, "workerType": "Contingent Worker"},
        {"orcid": SHARED}, {"orcid": SHARED},
    ])
    auth = FakeAuth()
    attempts = FakeAttempts()
    clock = Clock()
    photos = []
    seen = []
    ns = {'os': os, 're': re, 'secrets': real_secrets, 'requests': fake,
          'urlencode': urlencode, 'urlsplit': urlsplit, 'session': session,
          'request': request, 'g': g, 'redirect': redirect, 'url_for': url_for,
          'make_response': make_response, 'wraps': wraps,
          'render_template': lambda _t, **kw: (f"{kw.get('title', '')}|{kw.get('message', '')}"
                                               f"{kw.get('html', '')}"),
          'render_warning': lambda msg, *a, **k: msg, 'safe': Markup, 'escape': escape,
          'DB': {'dis': FakeDb(orcid=roster, user_auth=auth, login_attempts=attempts)},
          'app': app, 'time': clock,
          # The photograph is cached on the document a sign-in creates, so what
          # is recorded is whether that document was there to update.
          '_refresh_photo': lambda person: photos.append(
              (person['orcid'], person['orcid'] in auth.docs)),
          '_touch_last_seen': seen.append,
          'api_token_user': lambda: None, 'is_service_account': lambda person: False,
          'check_password_hash': check_password_hash, 'NO_SUCH_USER_HASH': NO_SUCH_USER_HASH,
          'ALLOW_HTTP_SESSION': True, 'endpoint_access': lambda: None,
          'generate_navbar': lambda *_a: '',
          'CFF_KEPT_COOKIE': 'dis_cff_kept', 'CFF_KEPT_HOW': {'path': '/'},
          'datetime': datetime, 'timedelta': timedelta, 'timezone': timezone}
    for code in _CODE:
        exec(code, ns)    # pylint: disable=W0122
    ns['SESSION_HOURS'] = ns['_session_hours'](None)

    def whoami():
        person = ns['current_user']()
        return person['orcid'] if person else 'nobody'

    app.add_url_rule('/login/orcid', 'orcid_login', ns['orcid_login'])
    app.add_url_rule('/login/orcid/callback', 'orcid_callback', ns['orcid_callback'])
    app.add_url_rule('/login', 'login', ns['login'], methods=['GET', 'POST'])
    app.add_url_rule('/logout', 'logout', ns['logout'], methods=['GET', 'POST'])
    app.add_url_rule('/profile', 'profile', lambda: 'profile')
    app.add_url_rule('/whoami', 'whoami', whoami)
    # A page for signed-in readers only, behind the real decorator.
    app.add_url_rule('/mine', 'mine', ns['restricted'](lambda: 'mine'))
    return SimpleNamespace(app=app, ns=ns, fake=fake, roster=roster, photos=photos,
                           auth=auth, attempts=attempts, clock=clock, seen=seen)


def start(client, next_url=None):
    ''' Begin a sign-in; return the state ORCID would send back. '''
    resp = client.get('/login/orcid', query_string={"next": next_url} if next_url else None)
    assert resp.status_code == 302
    return resp, parse_qs(urlsplit(resp.headers['Location']).query)['state'][0]


def sign_in(client, code='abc', next_url=None):
    ''' A whole good sign-in; return the callback's response. '''
    _, state = start(client, next_url)
    return client.get('/login/orcid/callback', query_string={"code": code, "state": state})


def asked_of_orcid(resp):
    ''' The query string of the redirect to orcid.org. '''
    return parse_qs(urlsplit(resp.headers['Location']).query)


# --- configuration ---------------------------------------------------------------

def test_off_until_both_credentials_are_set(rig, env):
    env.delenv('ORCID_CLIENT_SECRET')
    assert rig.ns['orcid_oauth_config']() is None
    env.setenv('ORCID_CLIENT_SECRET', 'x')
    assert rig.ns['orcid_oauth_config']() is not None


def test_the_registry_has_to_be_named_and_there_is_no_default(rig, env, capsys):
    ''' A server that forgot DIS_ORCID_ENV used to be pointed at the sandbox
        without a word. Unset now means ORCID sign-in is off, and the log says
        which three settings it needs. '''
    env.delenv('DIS_ORCID_ENV')
    assert rig.ns['orcid_oauth_config']() is None
    assert rig.app.test_client().get('/login/orcid').status_code == 503
    assert "DIS_ORCID_ENV ('sandbox' or 'production')" in capsys.readouterr().out
    env.setenv('DIS_ORCID_ENV', 'sandbox')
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
    # openid, not /authenticate: ORCID honors prompt=login only alongside it.
    assert query['scope'] == ['openid']
    assert query['redirect_uri'] == ['http://localhost/login/orcid/callback']
    # An ordinary sign-in rides the orcid.org session the browser already has.
    assert 'prompt' not in query
    assert 'shh-its-a-secret' not in resp.headers['Location']    # the secret never rides the URL


def test_the_state_is_unpredictable_and_new_every_time(rig):
    client = rig.app.test_client()
    states = {start(client)[1] for _ in range(5)}
    assert len(states) == 5
    assert all(len(s) >= 24 for s in states)


def test_the_registered_redirect_uri_can_be_set_explicitly(rig, env):
    env.setenv('DIS_ORCID_REDIRECT_URI', 'https://dis.int.example/login/orcid/callback')
    resp, _ = start(rig.app.test_client())
    assert asked_of_orcid(resp)['redirect_uri'] == \
        ['https://dis.int.example/login/orcid/callback']


# --- the trip back ---------------------------------------------------------------

def test_a_good_sign_in_lands_on_the_page_that_was_asked_for(rig):
    client = rig.app.test_client()
    resp = sign_in(client, next_url='/doiui/10.1/x')
    assert resp.status_code == 302
    assert resp.headers['Location'].endswith('/doiui/10.1/x')
    with client.session_transaction() as sess:
        assert sess['orcid'] == JANELIAN
        assert 'orcid_oauth' not in sess          # the pending state is gone
    assert [iD for iD, _ in rig.photos] == [JANELIAN]


def test_the_token_exchange_carries_the_secret_in_the_body_to_the_right_host(rig):
    sign_in(rig.app.test_client())
    url, kwargs = rig.fake.calls[0]
    assert url == 'https://sandbox.orcid.org/oauth/token'
    assert kwargs['data']['client_secret'] == 'shh-its-a-secret'
    assert kwargs['data']['code'] == 'abc'
    assert kwargs['data']['grant_type'] == 'authorization_code'
    assert kwargs['timeout'] == 10


@pytest.mark.parametrize('nxt', ['https://evil.example/', '//evil.example/', '/\\evil.example'])
def test_next_cannot_become_an_open_redirect(rig, nxt):
    resp = sign_in(rig.app.test_client(), next_url=nxt)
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


def test_a_reloaded_callback_is_refused_in_the_same_browser(rig):
    ''' Reload, or the Back button: the state was popped, so this browser has
        nothing to offer the second time. '''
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


# --- how long the state is good for ----------------------------------------------
#
# The state rides in a signed cookie, not on the server. Popping it stops a
# reload in the same browser, and nothing more: a saved copy of the cookie
# still carries it. What bounds the copy is the time limit, and what makes a
# replay inside the limit useless is that ORCID trades a code once.

def test_a_state_older_than_the_limit_is_refused_before_any_exchange(rig):
    client = rig.app.test_client()
    _, state = start(client, '/doiui/10.1/x')
    rig.clock.offset += rig.ns['ORCID_STATE_SECONDS'] + 1
    resp = client.get('/login/orcid/callback', query_string={"code": "abc", "state": state})
    assert resp.status_code == 400
    assert rig.fake.calls == []
    with client.session_transaction() as sess:
        assert 'orcid' not in sess
    # Taking too long costs one more click, not the page that was asked for.
    link = urlsplit(re.search(r"<a href='([^']+)'>Start again</a>",
                              resp.get_data(as_text=True)).group(1))
    assert link.path == '/login/orcid'
    assert parse_qs(link.query)['next'] == ['/doiui/10.1/x']


def test_a_state_just_inside_the_limit_still_signs_in(rig):
    client = rig.app.test_client()
    _, state = start(client)
    rig.clock.offset += rig.ns['ORCID_STATE_SECONDS'] - 5
    resp = client.get('/login/orcid/callback', query_string={"code": "abc", "state": state})
    assert resp.status_code == 302


def test_a_state_issued_without_a_time_is_refused(rig):
    ''' What a sign-in begun before the limit existed looks like. '''
    client = rig.app.test_client()
    with client.session_transaction() as sess:
        sess['orcid_oauth'] = {"state": "old-style", "next": "/"}
    resp = client.get('/login/orcid/callback',
                      query_string={"code": "abc", "state": "old-style"})
    assert resp.status_code == 400
    assert rig.fake.calls == []


def test_a_saved_copy_of_the_cookie_is_only_good_until_the_state_goes_stale(rig):
    client = rig.app.test_client()
    _, state = start(client)
    with client.session_transaction() as sess:
        saved = dict(sess)                  # what a copy of the cookie holds
    assert client.get('/login/orcid/callback',
                      query_string={"code": "abc", "state": state}).status_code == 302

    def replay():
        thief = rig.app.test_client()
        with thief.session_transaction() as sess:
            sess.update(saved)
        resp = thief.get('/login/orcid/callback', query_string={"code": "abc", "state": state})
        with thief.session_transaction() as sess:
            assert 'orcid' not in sess
        return resp

    # Inside the limit the copy's state still matches, so the replay reaches
    # ORCID - which has already traded that code and refuses it.
    assert replay().status_code == 502
    assert len(rig.fake.calls) == 2
    # Past the limit it does not get that far.
    rig.clock.offset += rig.ns['ORCID_STATE_SECONDS'] + 1
    assert replay().status_code == 400
    assert len(rig.fake.calls) == 2


def test_the_state_limit_is_minutes_not_hours(rig):
    assert 5 * 60 <= rig.ns['ORCID_STATE_SECONDS'] <= 30 * 60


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
    resp = sign_in(client)
    assert resp.status_code == 502
    with client.session_transaction() as sess:
        assert 'orcid' not in sess
    assert rig.auth.docs == {}                  # and nothing is recorded as a sign-in


def test_an_error_page_does_not_echo_the_secret(rig):
    rig.fake.reply = real_requests.ConnectionError('boom shh-its-a-secret')
    resp = sign_in(rig.app.test_client())
    assert b'shh-its-a-secret' not in resp.data


# --- what the roster says --------------------------------------------------------

def test_an_iD_that_is_not_on_the_roster_is_named_back_and_refused(rig):
    rig.fake.reply = FakeResponse(200, {"orcid": STRANGER})
    client = rig.app.test_client()
    resp = sign_in(client)
    assert resp.status_code == 403
    assert STRANGER.encode() in resp.data       # they can see which iD ORCID gave us
    with client.session_transaction() as sess:
        assert 'orcid' not in sess
    assert rig.auth.docs == {}


def test_a_departed_employee_is_refused_but_a_departed_contingent_worker_is_not(rig):
    for iD, status in ((OTHER, 403), ('0000-0002-0000-0001', 302)):
        rig.fake.reply = FakeResponse(200, {"orcid": iD})
        resp = sign_in(rig.app.test_client(), code=f"code-for-{iD}")
        assert resp.status_code == status, iD


def test_an_iD_on_two_roster_records_is_not_guessed_at(rig):
    rig.fake.reply = FakeResponse(200, {"orcid": SHARED})
    client = rig.app.test_client()
    resp = sign_in(client)
    assert resp.status_code == 409
    with client.session_transaction() as sess:
        assert 'orcid' not in sess


def test_an_unreadable_roster_denies_rather_than_admits(rig):
    rig.roster.broken = True
    client = rig.app.test_client()
    resp = sign_in(client)
    assert resp.status_code == 503
    with client.session_transaction() as sess:
        assert 'orcid' not in sess


def test_signing_in_replaces_whatever_the_session_held(rig):
    client = rig.app.test_client()
    with client.session_transaction() as sess:
        sess['orcid'] = OTHER
        sess['leftover'] = 'x'
    sign_in(client)
    with client.session_transaction() as sess:
        assert sess['orcid'] == JANELIAN
        assert 'leftover' not in sess


# --- where a sign-in is recorded -------------------------------------------------
#
# last_seen, the cached photograph and the /access page all read the person's
# user_auth document. Somebody who signs in through orcid.org was never issued
# a password, so has no such document until the sign-in makes one.

def test_a_sign_in_through_orcid_is_recorded_where_the_access_page_reads_it(rig):
    assert rig.auth.docs == {}
    sign_in(rig.app.test_client())
    doc = rig.auth.find_one({"orcid": JANELIAN})
    assert doc is not None, "an ORCID sign-in left no user_auth document"
    assert isinstance(doc['last_login'], datetime)
    assert isinstance(doc['created'], datetime)
    # It is a record of a sign-in, not a credential: nothing here can be typed
    # into the password form.
    assert 'password' not in doc
    # The photograph is cached on that document, so it has to exist first.
    assert rig.photos == [(JANELIAN, True)]


def test_a_later_sign_in_moves_last_login_and_keeps_the_rest(rig):
    first = datetime(2026, 1, 1)
    rig.auth.docs[JANELIAN] = {"orcid": JANELIAN, "password": PASSWORD_HASH, "created": first,
                               "last_login": first, "photoURL": "https://example.org/a.jpg"}
    sign_in(rig.app.test_client())
    doc = rig.auth.docs[JANELIAN]
    assert doc['last_login'] > first
    assert doc['created'] == first
    assert doc['password'] == PASSWORD_HASH
    assert doc['photoURL'] == "https://example.org/a.jpg"


def test_a_sign_in_does_not_fail_because_it_could_not_be_recorded(rig):
    rig.auth.broken = True
    client = rig.app.test_client()
    assert sign_in(client).status_code == 302
    with client.session_transaction() as sess:
        assert sess['orcid'] == JANELIAN


# --- how long a sign-in lasts -----------------------------------------------------

def test_a_sign_in_carries_the_time_it_was_made(rig):
    client = rig.app.test_client()
    sign_in(client)
    with client.session_transaction() as sess:
        assert abs(sess['signed_in_at'] - real_time()) < 5
        assert sess.permanent is False          # and still ends with the browser
    assert client.get('/whoami').data == JANELIAN.encode()
    assert rig.seen == [JANELIAN]


def test_a_sign_in_older_than_the_limit_is_no_longer_honored(rig, capsys):
    ''' The cookie is signed, not stored, so nothing could end a session: one
        copied off a machine worked for as long as its owner was on the roster. '''
    client = rig.app.test_client()
    sign_in(client)
    with client.session_transaction() as sess:
        sess['doi_note'] = 'kept'
    rig.clock.offset += rig.ns['SESSION_HOURS'] * 3600 - 60
    assert client.get('/whoami').data == JANELIAN.encode()
    rig.clock.offset += 120
    assert client.get('/whoami').data == b'nobody'
    assert f"Session lapsed for {JANELIAN}" in capsys.readouterr().out
    with client.session_transaction() as sess:
        assert 'orcid' not in sess and 'signed_in_at' not in sess
        assert sess['doi_note'] == 'kept'       # only the sign-in is dropped


def test_a_session_with_no_start_time_is_treated_as_lapsed(rig):
    ''' Every session made before the limit existed. Letting those stand would
        exempt exactly the oldest ones. '''
    client = rig.app.test_client()
    with client.session_transaction() as sess:
        sess['orcid'] = JANELIAN
    assert client.get('/whoami').data == b'nobody'
    assert rig.seen == []


def test_a_lapsed_session_falls_back_to_an_api_token_like_no_session_at_all(rig):
    client = rig.app.test_client()
    sign_in(client)
    rig.clock.offset += rig.ns['SESSION_HOURS'] * 3600 + 1
    rig.ns['api_token_user'] = lambda: {"orcid": '0000-0002-0000-0001', "alumni": True,
                                        "workerType": "Contingent Worker"}
    assert client.get('/whoami').data == b'0000-0002-0000-0001'


def test_signing_in_again_starts_the_clock_again(rig):
    client = rig.app.test_client()
    sign_in(client)
    rig.clock.offset += rig.ns['SESSION_HOURS'] * 3600 + 1
    assert client.get('/whoami').data == b'nobody'
    sign_in(client, code='second')
    assert client.get('/whoami').data == JANELIAN.encode()


@pytest.mark.parametrize('raw,hours', [
    (None, 12), ('', 12), (' ', 12), ('8', 8), (' 0.5 ', 0.5), ('72', 72),
    ('0', 12), ('-3', 12), ('twelve', 12), ('inf', 12), ('nan', 12),
])
def test_the_limit_is_twelve_hours_unless_set_to_a_positive_number(rig, raw, hours):
    ''' A typo must not turn into a session that never ends. '''
    assert rig.ns['_session_hours'](raw) == hours


def test_the_limit_is_read_once_from_the_environment():
    assert "SESSION_HOURS = _session_hours(os.environ.get('DIS_SESSION_HOURS'))" in SOURCE


# --- signing out ------------------------------------------------------------------
#
# orcid.org keeps its own session in the browser, so after a DIS sign-out the
# next person to press "Sign in with your ORCiD" was let straight back in as the one
# who had just left. A sign-out now leaves a mark, and while the mark is there
# the trip to ORCID asks for the password again.

def test_after_a_sign_out_orcid_is_asked_for_the_password_again(rig):
    client = rig.app.test_client()
    sign_in(client)
    with client.session_transaction() as sess:
        sess['doi_note'] = 'for the person who just left'
    assert client.post('/logout').status_code == 302
    with client.session_transaction() as sess:
        assert 'orcid' not in sess and 'signed_in_at' not in sess
        assert 'doi_note' not in sess           # everything the sign-in held is gone
        assert sess['orcid_reauth'] is True
        assert sess.permanent is True           # outlives the browser being closed
    assert client.get('/whoami').data == b'nobody'
    resp, state = start(client)
    assert asked_of_orcid(resp)['prompt'] == ['login']
    assert asked_of_orcid(resp)['scope'] == ['openid']    # ORCID ignores prompt without it
    # A sign-in that does not finish leaves the mark in place.
    client.get('/login/orcid/callback', query_string={"error": "access_denied", "state": state})
    assert asked_of_orcid(start(client)[0])['prompt'] == ['login']
    # One that does clears it: the next trip is an ordinary one again.
    assert sign_in(client, code='after-sign-out').status_code == 302
    with client.session_transaction() as sess:
        assert 'orcid_reauth' not in sess
        assert sess.permanent is False
    assert 'prompt' not in asked_of_orcid(start(client)[0])


def test_only_a_post_signs_out(rig):
    client = rig.app.test_client()
    sign_in(client)
    resp = client.get('/logout')
    assert resp.status_code == 302 and resp.headers['Location'].endswith('/profile')
    assert client.get('/whoami').data == JANELIAN.encode()


def test_a_sign_out_leaves_no_mark_where_orcid_sign_in_is_off(rig, env):
    client = rig.app.test_client()
    sign_in(client)
    env.delenv('ORCID_CLIENT_ID')
    client.post('/logout')
    with client.session_transaction() as sess:
        assert dict(sess) == {}


def test_a_password_sign_in_clears_the_mark_too(rig):
    rig.auth.docs[JANELIAN] = {"orcid": JANELIAN, "password": PASSWORD_HASH}
    client = rig.app.test_client()
    sign_in(client)
    client.post('/logout')
    resp = client.post('/login', data={"orcid": JANELIAN, "password": PASSWORD,
                                       "next": "/doiui/10.1/x"})
    assert resp.status_code == 302 and resp.headers['Location'].endswith('/doiui/10.1/x')
    with client.session_transaction() as sess:
        assert sess['orcid'] == JANELIAN
        assert 'orcid_reauth' not in sess
        assert abs(sess['signed_in_at'] - real_time()) < 5
    assert client.get('/whoami').data == JANELIAN.encode()
    assert isinstance(rig.auth.docs[JANELIAN]['last_login'], datetime)


# --- the sign-in page -------------------------------------------------------------
#
# A restricted page sends a signed-out reader to /login?next=<that page>. The
# page used to hold the password form and nothing else, so there was no way to
# reach orcid.org from it and the destination was lost on the way. Then it held
# both, and read as the password routine with a button added: a browser fills
# the form in with the password it saved. Where ORCID sign-in is on, the page
# is the ORCID button. The password form is a view of its own that the page
# does not mention: passwords are on their way out, and the form is kept only
# until the orcid.org route has been relied on for a while.

def sign_in_links(html):
    ''' The page's links back to /login, as {text: (path, query)}. '''
    found = {}
    for href, text in re.findall(r'<a href="(/login[^"]*)">([^<]*)</a>', html):
        parts = urlsplit(unescape(href))
        found[' '.join(text.split())] = (parts.path, parse_qs(parts.query))
    return found


def test_the_sign_in_page_is_the_orcid_button_and_carries_the_destination(rig):
    page = rig.app.test_client().get('/login', query_string={"next": "/doiui/10.1/x"})
    assert page.status_code == 200
    html = page.get_data(as_text=True)
    assert 'Sign in with your ORCiD' in html
    form = re.search(r'<form method="get" action="/login/orcid">(.*?)</form>', html, re.S)
    assert form, "the ORCID button is not a form that goes to /login/orcid"
    assert '<input type="hidden" name="next" value="/doiui/10.1/x">' in form.group(1)
    assert 'will soon sign in through orcid.org' not in html


@pytest.mark.parametrize('query', [{}, {"next": "/doiui/10.1/x"}, {"with": "orcid"},
                                   {"with": "PASSWORD"}])
def test_the_password_form_is_not_on_the_sign_in_page(rig, query):
    ''' Somebody whose browser saved the old password opened /login and was
        shown the old routine, filled in and ready to send. '''
    rig.auth.docs[JANELIAN] = {"orcid": JANELIAN, "password": PASSWORD_HASH}
    html = rig.app.test_client().get('/login', query_string=query).get_data(as_text=True)
    assert html.count('<form') == 1 and 'method="post"' not in html
    for field in ('type="password"', 'name="password"', 'name="orcid"', 'current-password'):
        assert field not in html
    # Nor is it mentioned: no link to it, and no word of a DIS password.
    assert not sign_in_links(html)
    assert 'DIS assigned' not in html and 'DIS password' not in html


def test_the_password_form_is_kept_at_its_own_address(rig):
    ''' Hidden, not removed: until the orcid.org route has been relied on for
        a while, DIS can still point somebody at the form. '''
    page = rig.app.test_client().get('/login', query_string={"with": "password",
                                                             "next": "/doiui/10.1/x"})
    assert page.status_code == 200
    html = page.get_data(as_text=True)
    form = re.search(r'<form method="post" action="/login"[^>]*>(.*?)</form>', html, re.S)
    assert form and 'name="orcid"' in form.group(1) and 'name="password"' in form.group(1)
    assert '<input type="hidden" name="next" value="/doiui/10.1/x">' in form.group(1)
    # This view is the form alone, with the way back to orcid.org beside it.
    assert html.count('<form') == 1 and 'Sign in with your ORCiD' not in html
    path, query = sign_in_links(html)['Sign in through orcid.org']
    assert path == '/login' and query == {"next": ["/doiui/10.1/x"]}


def test_the_link_to_the_password_form_can_be_put_back(rig):
    ''' One switch, off as shipped. The link it restores carries the
        destination, and still leaves the form itself off the page. '''
    assert rig.ns['PASSWORD_LINK_ON_SIGNIN'] is False
    rig.ns['PASSWORD_LINK_ON_SIGNIN'] = True
    html = rig.app.test_client().get('/login', query_string={"next": "/doiui/10.1/x"}) \
              .get_data(as_text=True)
    path, query = sign_in_links(html)['Sign in with it']
    assert path == '/login' and query == {"with": ["password"], "next": ["/doiui/10.1/x"]}
    assert 'type="password"' not in html


@pytest.mark.parametrize('query, through_orcid', [({}, True), ({"with": "password"}, True),
                                                  ({}, False)])
def test_people_without_an_id_are_pointed_to_the_dis_instructions(rig, env, query, through_orcid):
    if not through_orcid:
        rig.auth.docs[JANELIAN] = {"orcid": JANELIAN, "password": PASSWORD_HASH}
        env.delenv('ORCID_CLIENT_ID')
    html = rig.app.test_client().get('/login', query_string=query).get_data(as_text=True)
    section = html[html.index('I do not have'):]
    assert re.search(r'<a href="https://hhmionline\.sharepoint\.com/sites/DataInfo/SitePages/'
                     r'ORCID\.aspx"\s+target="_blank"\s+rel="noopener">', section)
    # They are the one way forward. A link straight to orcid.org's registration
    # sat beside them, and let people skip what the instructions ask for.
    assert 'orcid.org/register' not in html
    assert re.findall(r'<a\s+href="([^"]*)"', section) == [rig.ns['ORCID_HELP_URL']]
    # Help with setting one up is what those instructions are for.
    assert 'library staff' not in html.lower()


@pytest.mark.parametrize('query', [{}, {"with": "password"}])
def test_a_new_id_reaches_dis_overnight_so_dis_is_asked_only_in_a_hurry(rig, query):
    html = rig.app.test_client().get('/login', query_string=query).get_data(as_text=True)
    section = ' '.join(html[html.index('I do not have'):].split())
    assert ("<p>Once you have one, it will sync with the DIS system overnight. If you can't "
            "wait until tomorrow to log in, contact DIS so they can add it to your Janelia "
            "record.</p>") in section
    assert 'so it can be added' not in section


def test_where_orcid_is_off_a_new_id_still_needs_dis_for_a_password(rig, env):
    ''' The overnight sync puts the iD on the roster, but there is no way in
        without a password, and only DIS issues those. '''
    rig.auth.docs[JANELIAN] = {"orcid": JANELIAN, "password": PASSWORD_HASH}
    env.delenv('ORCID_CLIENT_ID')
    html = rig.app.test_client().get('/login').get_data(as_text=True)
    section = ' '.join(html[html.index('I do not have'):].split())
    assert ('<p>Once you have one, contact DIS so it can be added to your Janelia record '
            'and a password issued.</p>') in section
    assert 'overnight' not in section


# --- what the pages call the identifier ---------------------------------------------
#
# The organization is ORCID, and an identifier it issues is an ORCiD: DIS's own
# styling, on every page. So the button names the identifier ("Sign in with
# your ORCiD"), and the password is still the organization's ("ORCID password").

def words_of(html):
    ''' A page's prose without its markup: the icon's file name is not prose. '''
    return ' '.join(re.sub(r'<[^>]*>', ' ', html).split())


def names_the_identifier_only_as_orcid_with_a_small_i(html):
    ''' True when the prose says "ORCiD" and never "ORCID iD" or a bare "iD". '''
    text = words_of(html)
    return 'ORCiD' in text and not re.search(r'\biD\b', text)


def says_nothing_of_a_roster(html):
    ''' True when the prose has no "roster" in it. The people DIS knows are
        spoken of as what DIS has on record, not as a roster somebody is on. '''
    return not re.search(r'roster', words_of(html), re.I)


# What both pages say when one ORCiD is on record for two people.
SHARED_BY_TWO = ('DIS has the ORCiD you signed in with on record for more than one person, '
                 'so we cannot tell which of them you are.')


@pytest.mark.parametrize('query, through_orcid', [({}, True), ({"with": "password"}, True),
                                                  ({}, False)])
def test_the_sign_in_page_writes_orcid_with_a_small_i(rig, env, query, through_orcid):
    if not through_orcid:
        rig.auth.docs[JANELIAN] = {"orcid": JANELIAN, "password": PASSWORD_HASH}
        env.delenv('ORCID_CLIENT_ID')
    html = rig.app.test_client().get('/login', query_string=query).get_data(as_text=True)
    assert names_the_identifier_only_as_orcid_with_a_small_i(html)
    text = words_of(html)
    assert 'Signing in to DIS requires an ORCiD .' in text
    assert 'I do not have an ORCiD' in text
    if query:
        assert '>ORCiD</label>' in html and 'Enter it with your ORCiD.' in text
    else:
        assert 'I have an ORCiD' in text
    if through_orcid and not query:
        # The button names the identifier; the password is the organization's.
        assert 'Sign in with your ORCiD' in text and 'your own ORCID password' in text
        assert 'which ORCiD is yours' in text


def test_the_password_form_refuses_in_the_same_words(rig):
    rig.auth.docs[JANELIAN] = {"orcid": JANELIAN, "password": PASSWORD_HASH}
    rig.auth.docs[OTHER] = {"orcid": OTHER, "password": PASSWORD_HASH}
    client = rig.app.test_client()
    wrong = client.post('/login', data={"orcid": JANELIAN, "password": "wrong"})
    assert 'That ORCiD and password were not recognized.' in wrong.get_data(as_text=True)
    assert names_the_identifier_only_as_orcid_with_a_small_i(wrong.get_data(as_text=True))
    gone = client.post('/login', data={"orcid": OTHER, "password": PASSWORD})
    assert 'but this ORCiD no longer has access' in gone.get_data(as_text=True)
    assert names_the_identifier_only_as_orcid_with_a_small_i(gone.get_data(as_text=True))


@pytest.mark.parametrize('orcid, status, said', [
    # Somebody who registered today is told what the sign-in page tells them:
    # the new ORCiD arrives overnight, and DIS is asked only in a hurry.
    (STRANGER, 403, ('ORCiD not recognized', 'but DIS does not have that ORCiD on record.',
                     'have just registered it, it will sync with the DIS system overnight.',
                     "If you can't wait until tomorrow to log in, contact DIS so they can add "
                     "it to your Janelia record.")),
    (OTHER, 403, ('but this ORCiD no longer has access',)),
    (SHARED, 409, (SHARED_BY_TWO, 'Please ask for the duplicate records to be corrected.')),
])
def test_a_refusal_after_orcid_writes_it_the_same_way(rig, orcid, status, said):
    rig.fake.reply = FakeResponse(200, {"orcid": orcid})
    resp = sign_in(rig.app.test_client())
    html = resp.get_data(as_text=True)
    assert resp.status_code == status
    for phrase in said:
        assert phrase in words_of(html)
    assert names_the_identifier_only_as_orcid_with_a_small_i(html)
    assert says_nothing_of_a_roster(html)


def test_a_restricted_page_refuses_a_shared_orcid_in_the_same_words(rig):
    ''' Not the callback's page but the one a signed-in reader is given, when
        the iD in their session has come to sit on two roster records. '''
    client = rig.app.test_client()
    assert client.get('/mine').status_code == 302       # signed out: off to /login
    with client.session_transaction() as sess:
        sess['orcid'] = SHARED
        sess['signed_in_at'] = real_time()
    resp = client.get('/mine')
    html = resp.get_data(as_text=True)
    assert resp.status_code == 409
    assert SHARED_BY_TWO in words_of(html)
    assert 'This page shows personal publication data, so it will not guess.' in words_of(html)
    assert names_the_identifier_only_as_orcid_with_a_small_i(html)
    assert says_nothing_of_a_roster(html)


def test_a_sign_in_dis_cannot_check_says_what_failed(rig):
    ''' The ORCiD is confirmed but DIS's own records cannot be read: the page
        says what DIS could not do, and that trying again is the remedy. '''
    rig.fake.reply = FakeResponse(200, {"orcid": JANELIAN})
    rig.roster.broken = True
    resp = sign_in(rig.app.test_client())
    html = resp.get_data(as_text=True)
    assert resp.status_code == 503
    assert 'DIS could not look up your ORCiD just now. Please try again.' in words_of(html)
    assert says_nothing_of_a_roster(html)


def test_a_refused_password_comes_back_to_the_password_form(rig):
    ''' Not to the ORCID button: the warning belongs beside the form it is
        about, with the destination still in it for the next try. '''
    rig.auth.docs[JANELIAN] = {"orcid": JANELIAN, "password": PASSWORD_HASH}
    resp = rig.app.test_client().post('/login', data={"orcid": JANELIAN, "password": "wrong",
                                                      "next": "/doiui/10.1/x"})
    html = resp.get_data(as_text=True)
    assert resp.status_code == 200 and 'were not recognized' in html
    assert 'name="password"' in html and 'Sign in with your ORCiD' not in html
    assert '<input type="hidden" name="next" value="/doiui/10.1/x">' in html


def test_the_button_takes_the_reader_through_orcid_to_the_page_they_asked_for(rig):
    client = rig.app.test_client()
    resp = client.get('/login/orcid', query_string={"next": "/doiui/10.1/x"})
    state = asked_of_orcid(resp)['state'][0]
    back = client.get('/login/orcid/callback', query_string={"code": "abc", "state": state})
    assert back.headers['Location'].endswith('/doiui/10.1/x')


@pytest.mark.parametrize('view', [{}, {"with": "password"}])
def test_a_hostile_destination_cannot_break_out_of_the_page(rig, view):
    hostile = '/x"><script>alert(1)</script>'
    rig.ns['PASSWORD_LINK_ON_SIGNIN'] = True    # so that both views carry a link
    page = rig.app.test_client().get('/login', query_string={"next": hostile, **view})
    html = page.get_data(as_text=True)
    assert '<script>alert(1)</script>' not in html
    # It is still where the reader is going, in the form and in the link alike.
    assert f'value="{escape(hostile)}"' in html
    assert [query['next'] for _, query in sign_in_links(html).values()] == [[hostile]]


def test_the_sign_in_page_is_the_password_form_alone_where_orcid_is_off(rig, env):
    rig.auth.docs[JANELIAN] = {"orcid": JANELIAN, "password": PASSWORD_HASH}
    env.delenv('ORCID_CLIENT_ID')
    html = rig.app.test_client().get('/login').get_data(as_text=True)
    assert 'Sign in with your ORCiD' not in html
    assert 'the password you were given' in html
    assert '<form method="post" action="/login"' in html
    # Nothing to switch between: the form is the page.
    assert not sign_in_links(html)


def test_the_sign_in_page_says_why_orcid_will_ask_again_after_a_sign_out(rig):
    client = rig.app.test_client()
    assert 'You signed out of DIS' not in client.get('/login').get_data(as_text=True)
    sign_in(client)
    client.post('/logout')
    assert 'You signed out of DIS' in client.get('/login').get_data(as_text=True)


# --- whether the restricted pages can run at all ----------------------------------

def test_restricted_pages_run_on_orcid_sign_in_alone(rig):
    ''' Nobody has been issued a password: user_auth is empty, or holds only
        the records ORCID sign-ins leave. That used to be a 503 on every
        restricted page, although everyone on the roster could sign in. '''
    assert rig.auth.docs == {}
    assert rig.ns['_restriction_unavailable']() is None
    sign_in(rig.app.test_client())
    assert rig.ns['_restriction_unavailable']() is None


def test_restricted_pages_run_on_passwords_alone(rig, env):
    env.delenv('ORCID_CLIENT_ID')
    rig.auth.docs[JANELIAN] = {"orcid": JANELIAN, "password": PASSWORD_HASH}
    assert rig.ns['_restriction_unavailable']() is None


def test_with_neither_door_the_pages_refuse_and_say_how_to_open_one(rig, env):
    env.delenv('ORCID_CLIENT_ID')
    problem = rig.ns['_restriction_unavailable']()
    assert 'ORCID_CLIENT_ID' in problem and 'manage_restricted_users.py' in problem


def test_a_record_of_an_orcid_sign_in_is_not_a_credential(rig, env):
    ''' Turn ORCID sign-in off again and the records it left must not make the
        site look as if somebody could sign in. '''
    sign_in(rig.app.test_client())
    assert rig.auth.docs[JANELIAN]
    assert rig.ns['_credential_count']() == 0
    env.delenv('ORCID_CLIENT_ID')
    assert rig.ns['_restriction_unavailable']() is not None


def test_a_missing_session_secret_refuses_whatever_else_is_configured(rig):
    rig.app.secret_key = ''
    assert 'DIS_SESSION_SECRET' in rig.ns['_restriction_unavailable']()


def test_a_grant_is_not_called_useless_where_orcid_sign_in_is_on():
    ''' /person warned that an authorization "does nothing" until a password
        is issued. With ORCID sign-in on, the person can already sign in. '''
    assert ("    elif not orcid_oauth_config() and not _auth_record(orc.get('orcid') or ''):\n"
            in SOURCE)


# --- the limiter ------------------------------------------------------------------
#
# The exchange is a call to orcid.org made on the say-so of whoever sent the
# callback. Failures are counted against the caller's address, in the same
# collection the password form uses, and an address over the limit is refused
# before ORCID is called.

def test_failed_exchanges_are_counted_and_then_refused_before_orcid_is_called(rig):
    rig.fake.reply = FakeResponse(400, {"error": "invalid_grant"})
    limit = rig.ns['LOGIN_ATTEMPTS_PER_ADDRESS']
    client = rig.app.test_client()
    for _ in range(limit):
        assert sign_in(client, code='junk').status_code == 502
    assert len(rig.fake.calls) == limit
    assert {d['key'] for d in rig.attempts.docs} == {'addr:127.0.0.1'}
    resp = sign_in(client, code='junk')
    assert resp.status_code == 429
    assert 0 < int(resp.headers['Retry-After']) <= rig.ns['LOGIN_ATTEMPT_WINDOW'] + 1
    assert len(rig.fake.calls) == limit         # ORCID was not called again
    # Not even a sign-in that would have succeeded gets through until the
    # window moves on: the count is the address's, not the code's.
    rig.fake.reply = FakeResponse(200, {"orcid": JANELIAN})
    assert sign_in(client, code='good').status_code == 429
    with client.session_transaction() as sess:
        assert 'orcid' not in sess


def test_a_good_sign_in_counts_against_nobody(rig):
    for i in range(5):
        assert sign_in(rig.app.test_client(), code=f"code-{i}").status_code == 302
    assert rig.attempts.docs == []


def test_a_refusal_by_the_roster_is_counted_but_an_unreadable_roster_is_not(rig):
    rig.fake.reply = FakeResponse(200, {"orcid": STRANGER})
    assert sign_in(rig.app.test_client(), code='a').status_code == 403
    assert len(rig.attempts.docs) == 1
    rig.roster.broken = True
    assert sign_in(rig.app.test_client(), code='b').status_code == 503
    assert len(rig.attempts.docs) == 1


def test_the_limiter_being_down_does_not_stop_a_sign_in(rig, capsys):
    rig.attempts.broken = True
    assert sign_in(rig.app.test_client()).status_code == 302
    assert 'unavailable' in capsys.readouterr().out
