''' Sign-in hardening: what the form does before and after a password check.

    On a public-facing host the sign-in form is the whole anonymous surface
    (see test_public_gate.py), so this pins down:

      - the next= destination can only ever be a path on this site;
      - an unknown iD costs the same single hash check as a wrong password,
        against a reference hash made once, not per request;
      - failed sign-ins are counted in MongoDB per client address and per iD,
        and a POST over either limit is refused before any hash is computed;
      - the client address comes through ProxyFix, every response carries the
        security headers, request bodies are capped, and signing out is a POST.

    Extracted with ast rather than imported (dis_responder needs Flask, a
    config file and a database).
'''

import ast
import re
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SOURCE = (ROOT / 'api' / 'dis_responder.py').read_text(encoding='utf-8')
_TREE = ast.parse(SOURCE)
_FUNCS = {n.name: n for n in _TREE.body if isinstance(n, ast.FunctionDef)}


def _body(name):
    return ast.get_source_segment(SOURCE, _FUNCS[name])


def _ns(*names, **extra):
    ns = {'urlsplit': __import__('urllib.parse').parse.urlsplit,
          'datetime': datetime, 'timedelta': timedelta, 'timezone': timezone,
          'ORCID_RE': re.compile(r'^\d{4}-\d{4}-\d{4}-\d{3}[\dX]$'),
          'LOGIN_ATTEMPT_COLLECTION': 'login_attempts',
          'LOGIN_ATTEMPT_WINDOW': 900,
          'LOGIN_ATTEMPTS_PER_ADDRESS': 30,
          'LOGIN_ATTEMPTS_PER_ID': 10,
          'LOGIN_ATTEMPT_INDEXED': set(),
          'request': SimpleNamespace(remote_addr='10.1.2.3')}
    ns.update(extra)
    for name in names:
        exec(_body(name), ns)    # pylint: disable=W0122
    return ns


# --- next= ------------------------------------------------------------------------

LIMITER_NAMES = ('_utcnow', '_login_attempts', '_attempt_keys', '_too_many_attempts',
                 '_note_failed_attempt', '_forget_attempts')


@pytest.mark.parametrize('raw,expected', [
    (None, '/'), ('', '/'), ('/', '/'),
    ('/doiui/10.1/x', '/doiui/10.1/x'),
    ('/acktag_search?term=visiting&tag=X', '/acktag_search?term=visiting&tag=X'),
    ('https://evil.example/', '/'), ('//evil.example/', '/'),
    ('/\\evil.example', '/'),             # a browser reads this as //evil.example
    ('/\\\\evil.example', '/'),
    ('/ok\r\nSet-Cookie: a=b', '/'),      # header injection
    ('/ok\x00', '/'), ('/ok\x7f', '/'), ('/ok\t', '/'),
    ('javascript:alert(1)', '/'), ('relative/path', '/'),
    ('/' + 'a' * 2001, '/'),
])
def test_next_is_only_ever_a_local_path(raw, expected):
    assert _ns('_safe_next')['_safe_next'](raw) == expected


def test_login_reads_next_through_the_helper():
    body = _body('login')
    assert "nxt = _safe_next(request.values.get('next'))" in body
    assert "startswith('//')" not in body    # the inline check is gone, not duplicated


# --- the reference hash -------------------------------------------------------------

def test_the_reference_hash_is_made_once_at_start_up_not_per_request():
    ''' generate_password_hash per unknown iD was a second scrypt round: an
        unknown iD took twice as long to reject as a wrong password, and every
        bogus POST cost two hashes. '''
    assert re.search(r"^NO_SUCH_USER_HASH = generate_password_hash\(secrets\.token_urlsafe\(",
                     SOURCE, re.M)
    body = _body('login')
    assert 'reference = digest or NO_SUCH_USER_HASH' in body
    assert 'generate_password_hash(' not in body


# --- the limiter --------------------------------------------------------------------

class FakeCollection:
    ''' Enough of a pymongo collection for the limiter. '''

    def __init__(self, fail=False):
        self.docs = []
        self.indexes = []
        self.fail = fail

    def _check(self):
        if self.fail:
            raise ConnectionError('mongo is down')

    def create_index(self, keys, **options):
        self._check()
        self.indexes.append((keys, options))

    def _match(self, query):
        since = query.get('at', {}).get('$gte')
        return [d for d in self.docs
                if d['key'] == query['key'] and (since is None or d['at'] >= since)]

    def count_documents(self, query):
        self._check()
        return len(self._match(query))

    def find_one(self, query, sort=None):
        self._check()
        found = sorted(self._match(query), key=lambda d: d['at'])
        return found[0] if found else None

    def insert_many(self, docs):
        self._check()
        self.docs.extend(docs)

    def delete_many(self, query):
        self._check()
        self.docs = [d for d in self.docs if d['key'] != query['key']]


def _limiter(fail=False):
    coll = FakeCollection(fail)
    ns = _ns(*LIMITER_NAMES, DB={'dis': {'login_attempts': coll}})
    return ns, coll


ID = '0000-0002-1825-0097'


def test_nothing_counted_means_no_wait():
    ns, _ = _limiter()
    assert ns['_too_many_attempts'](ID) == 0


def test_a_failure_counts_against_the_address_and_a_well_formed_id():
    ns, coll = _limiter()
    ns['_note_failed_attempt'](ID)
    assert sorted(d['key'] for d in coll.docs) == [f"addr:10.1.2.3", f"id:{ID}"]
    coll.docs.clear()
    ns['_note_failed_attempt']('not an id')
    assert [d['key'] for d in coll.docs] == ["addr:10.1.2.3"]


def test_the_id_limit_refuses_with_time_left_in_the_window():
    ns, coll = _limiter()
    for _ in range(ns['LOGIN_ATTEMPTS_PER_ID']):
        ns['_note_failed_attempt'](ID)
    wait = ns['_too_many_attempts'](ID)
    assert 0 < wait <= ns['LOGIN_ATTEMPT_WINDOW'] + 1
    # Another iD from the same address is still under the address limit.
    assert ns['_too_many_attempts']('0000-0001-5109-3700') == 0


def test_the_address_limit_refuses_every_id_from_that_address():
    ns, _ = _limiter()
    for i in range(ns['LOGIN_ATTEMPTS_PER_ADDRESS']):
        ns['_note_failed_attempt'](f"garbage {i}")
    assert ns['_too_many_attempts'](ID) > 0
    assert ns['_too_many_attempts']('') > 0


def test_old_failures_are_not_counted_even_if_the_sweep_has_not_run():
    ns, coll = _limiter()
    stale = ns['_utcnow']() - timedelta(seconds=ns['LOGIN_ATTEMPT_WINDOW'] + 5)
    coll.docs = [{"key": f"id:{ID}", "at": stale} for _ in range(50)]
    assert ns['_too_many_attempts'](ID) == 0


def test_signing_in_clears_the_ids_failures_but_not_the_addresss():
    ns, coll = _limiter()
    for _ in range(3):
        ns['_note_failed_attempt'](ID)
    ns['_forget_attempts'](ID)
    assert {d['key'] for d in coll.docs} == {"addr:10.1.2.3"}
    assert len(coll.docs) == 3


def test_the_limiter_fails_open_when_the_database_is_unreachable(capsys):
    ''' The password check that follows reads the same database and fails
        too, so refusing here gains nothing and an outage must not be a
        lockout. '''
    ns, _ = _limiter(fail=True)
    assert ns['_too_many_attempts'](ID) == 0
    ns['_note_failed_attempt'](ID)      # no exception
    ns['_forget_attempts'](ID)
    assert 'unavailable' in capsys.readouterr().out


def test_the_ttl_index_is_created_once_per_process():
    ns, coll = _limiter()
    ns['_note_failed_attempt'](ID)
    ns['_note_failed_attempt'](ID)
    ttl = [o for k, o in coll.indexes if k == 'at']
    assert ttl == [{'expireAfterSeconds': ns['LOGIN_ATTEMPT_WINDOW']}]
    assert len(coll.indexes) == 2


def test_timestamps_are_naive_utc_for_the_ttl_index():
    ''' A TTL index compares against the server's UTC clock; a naive local
        time would be read as UTC and expire hours early or late. '''
    now = _ns('_utcnow')['_utcnow']()
    assert now.tzinfo is None
    assert abs((now - datetime.now(timezone.utc).replace(tzinfo=None)).total_seconds()) < 5


def test_the_limits_are_sane():
    # Written as an arithmetic expression (15 * 60), so evaluated, not parsed.
    expr = re.search(r"^LOGIN_ATTEMPT_WINDOW = ([\d* ]+)$", SOURCE, re.M).group(1)
    window = eval(expr)    # pylint: disable=W0123
    assert 300 <= window <= 3600
    per_id = int(re.search(r"^LOGIN_ATTEMPTS_PER_ID = (\d+)$", SOURCE, re.M).group(1))
    per_addr = int(re.search(r"^LOGIN_ATTEMPTS_PER_ADDRESS = (\d+)$", SOURCE, re.M).group(1))
    assert 3 <= per_id < per_addr <= 100


# --- how login() uses it ----------------------------------------------------------

def test_login_checks_the_limit_before_it_hashes_anything():
    body = _body('login')
    assert body.index('_too_many_attempts(orcid)') < body.index('check_password_hash(')
    assert 'status = 429' in body
    assert "response.headers['Retry-After'] = str(retry_after)" in body
    assert "title=\"Sign in\", html=html,\n" in body


def test_login_counts_every_failure_and_clears_on_success():
    body = _body('login')
    # Counted once, after the success branch returned - so the access-rule
    # refusal ("those credentials are correct") is counted too.
    assert body.count('_note_failed_attempt(orcid)') == 1
    assert body.index('return redirect(nxt)') < body.index('_note_failed_attempt(orcid)')
    assert body.index('_forget_attempts(orcid)') < body.index('return redirect(nxt)')


# --- the client address -------------------------------------------------------------

@pytest.mark.parametrize('raw,hops', [
    (None, 1), ('', 1), (' ', 1), ('1', 1), ('2', 2), ('0', 0), ('-3', 0), ('two', 1),
])
def test_proxy_hops_default_to_the_router(raw, hops):
    assert _ns('_proxy_hops')['_proxy_hops'](raw) == hops


def test_proxyfix_trusts_only_the_configured_hops_and_leaves_host_alone():
    line = re.search(r"^\s+app\.wsgi_app = ProxyFix\((.*)\)$", SOURCE, re.M).group(1)
    assert line == 'app.wsgi_app, x_for=PROXY_HOPS, x_proto=PROXY_HOPS'
    assert "PROXY_HOPS = _proxy_hops(os.environ.get('DIS_PROXY_HOPS'))" in SOURCE
    assert "if PROXY_HOPS:\n    app.wsgi_app = ProxyFix(" in SOURCE


# --- headers, body size, sign-out ---------------------------------------------------

def test_every_response_carries_the_security_headers():
    assert "@app.after_request\ndef security_headers(" in SOURCE
    body = _body('security_headers')
    for header in ('X-Content-Type-Options', 'X-Frame-Options', 'Referrer-Policy',
                   'Permissions-Policy', 'Strict-Transport-Security'):
        assert f"headers.setdefault('{header}'" in body
    assert "if request.is_secure:\n" in body
    assert body.index('is_secure') < body.index('Strict-Transport-Security')
    assert 'return response' in body


def test_request_bodies_are_capped():
    assert "app.config['MAX_CONTENT_LENGTH'] = 16 * 1024 * 1024" in SOURCE


def test_signing_out_is_a_post():
    assert "@app.route('/logout', methods=['GET', 'POST'])" in SOURCE
    body = _body('logout')
    assert "if request.method != 'POST':\n        return redirect(url_for('profile'))" in body
    # clear(), not a pop of the iD: everything the sign-in held goes with it.
    assert body.index("!= 'POST'") < body.index('session.clear()')
    assert 'session.pop(' not in body
    # The profile page's control is a form; no page links to /logout.
    assert "<form method='post' action='{escape(url_for('logout'))}'" in SOURCE
    assert "href='{escape(url_for('logout'))}'" not in SOURCE
    assert re.search(r"href=['\"]/logout", SOURCE) is None


def test_signing_out_forgets_a_remembered_github_token():
    # The CITATION.cff builder remembers a GitHub token in a cookie that only the
    # sign-in it was kept for can use (tests/test_cff_token_kept.py). It goes when
    # that sign-in ends, with the attributes it was set with, or the browser keeps it.
    body = _body('logout')
    assert 'resp.delete_cookie(CFF_KEPT_COOKIE, **CFF_KEPT_HOW)' in body
    assert body.index('session.clear()') < body.index('delete_cookie(') < body.index('return resp')
    assert "CFF_KEPT_HOW = {'path': '/', 'httponly': True, 'samesite': 'Lax'," in SOURCE
