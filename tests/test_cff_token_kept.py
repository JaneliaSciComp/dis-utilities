''' Page-level tests for a GitHub token that the CITATION.cff builder remembers.

    A remembered token used to be kept in the browser's storage just as it was typed.
    Any script on the site could read it there, and it was filled in for whoever signed
    in to DIS on that browser next. It is now a cookie that no script can read,
    encrypted under a key made from the session secret and the roster record of the
    person who is signed in. These check that it is used when no token is typed, that
    it is never shown, that only the sign-in it was remembered for can use it, and what
    forgets it.

    The pages and the faked world are those of tests/test_cff_pages.py. The browser is
    Flask's test client, which keeps cookies between requests as a browser does; who
    is signed in is Site.person.
'''

import base64
import json
import re
import time

import pytest

from test_cff_pages import (OLD, OTHER_TOKEN, PRIVATE_CFF, SESSION_SECRET, TEAM, USER_TOKEN,
                            box_of, fixture_site, make_site, state_from, token_status)

flask = pytest.importorskip('flask')
fernet = pytest.importorskip('cryptography.fernet')

import dis_cff                                       # noqa: E402  pylint: disable=wrong-import-position

__all__ = ('fixture_site',)

COOKIE = 'dis_cff_token'
YEAR = 365 * 24 * 3600
KEPT_SAYS = 'A token is remembered: leave this empty to use it'
ASKS = 'github_pat_...'
SOMEONE_ELSE = {'_id': 'roster-record-2'}
NOT_FOUND = 'No CITATION.cff was found in o/priv'
USED_ONCE = 'The token you entered was used once and was not kept.'
FORGOTTEN = 'The remembered token was used this once more and is now forgotten'
# The form as a browser sends it from a page that says a token is remembered: nothing
# typed, and Remember still ticked
AS_KEPT = {'token': '', 'remember': '1'}


def remember(site, token=USER_TOKEN, **form):
    ''' The existing-file form, sent with a token typed and Remember ticked '''
    return site.client.post('/cff_update', data=dict({'repo': 'o/full', 'token': token,
                                                     'remember': '1'}, **form))


def held(site):
    ''' The cookie the browser holds, or None '''
    found = site.client.get_cookie(COOKIE)
    return found.value if found else None


def sent(resp):
    ''' What a response tells the browser to do with the cookie: Set-Cookie lines '''
    return [line for line in resp.headers.getlist('Set-Cookie')
            if line.startswith(f'{COOKIE}=')]


def removed(resp):
    ''' A response tells the browser to drop the cookie '''
    lines = sent(resp)
    return len(lines) == 1 and lines[0].startswith(f'{COOKIE}=;') and 'Max-Age=0' in lines[0]


def tag(page, ident):
    return re.search(rf"<(?:input|button|div)[^>]*id='{ident}'[^>]*>", page).group(0)


def says(page):
    ''' The first line under the token field '''
    return re.search(r"<div id='cff_token_status'[^>]*>([^<]*)</div>", page).group(1)


def is_kept(page):
    ''' A page says a token is remembered: in every place where it says so, or in none '''
    signs = ("data-kept='1'" in tag(page, 'cff_token'),
             f"placeholder='{KEPT_SAYS}'" in tag(page, 'cff_token'),
             ' checked' in tag(page, 'cff_remember'),
             'display:inline-block' in tag(page, 'cff_forget'),
             'min-height:1.5em' in tag(page, 'cff_token_status'),
             'min-height:1.5em' in tag(page, 'cff_token_repo'))
    assert all(signs) or not any(signs), signs
    if not signs[0]:
        assert f"placeholder='{ASKS}'" in tag(page, 'cff_token')
        assert 'display:none' in tag(page, 'cff_forget')
    return signs[0]


def text_of(resp):
    return resp.get_data(as_text=True)


def opened(value):
    ''' A cookie's value with its outer encoding taken off: what it holds, encrypted '''
    return base64.urlsafe_b64decode(value + '=' * (-len(value) % 4))


# ---- remembering -------------------------------------------------------------

def test_remember_sends_the_token_out_encrypted_in_a_cookie_no_script_can_read(site):
    resp = remember(site)
    (line,) = sent(resp)
    assert 'HttpOnly' in line and 'SameSite=Lax' in line and 'Path=/' in line
    assert f'Max-Age={YEAR}' in line
    # As the session cookie: this test site is plain http, where a Secure cookie is not kept
    assert 'Secure' not in line
    value = held(site)
    assert value and USER_TOKEN not in line
    assert USER_TOKEN.encode() not in opened(value) and b'github_pat' not in opened(value)
    assert resp.headers.get('Cache-Control') == 'no-store'


def test_the_cookie_is_secure_where_the_session_cookie_is(monkeypatch):
    app = flask.Flask('a site served over https')
    app.config['SESSION_COOKIE_SECURE'] = True
    site = make_site(monkeypatch, app=app)
    resp = site.client.post('/cff_update', base_url='https://localhost',
                            data={'repo': 'o/full', 'token': USER_TOKEN, 'remember': '1'})
    (line,) = sent(resp)
    assert 'Secure' in line and 'HttpOnly' in line
    gone = site.client.post('/cff_token_forget', base_url='https://localhost')
    assert removed(gone) and 'Secure' in sent(gone)[0]


def test_a_page_says_a_token_is_remembered_and_never_shows_it(site):
    assert not is_kept(site.get('/cff'))
    page = text_of(remember(site))
    assert is_kept(page) and says(page) == ''
    assert 'goldenrod' not in tag(page, 'cff_token_status')
    assert 'value=' not in tag(page, 'cff_token')
    # Every page from then on, the first one included
    later = [site.get('/cff'), site.update(repo='o/full', version='2.0', **AS_KEPT),
             site.whonew(repo='o/team', **AS_KEPT), site.post('/cff', {'repo': 'o/missing',
                                                                        **AS_KEPT})]
    for page in [page] + later:
        assert is_kept(page) and USER_TOKEN not in page and held(site) not in page
        assert 'encrypted there, so that it works only on this site and only under your '\
               'DIS sign-in' in page


def test_a_token_typed_without_remember_is_not_remembered(site):
    resp = site.client.post('/cff_update', data={'repo': 'o/full', 'token': USER_TOKEN})
    page = text_of(resp)
    assert sent(resp) == [] and held(site) is None
    assert not is_kept(page) and says(page).startswith(USED_ONCE)
    assert 'goldenrod' in tag(page, 'cff_token_status')


# ---- using what is remembered ------------------------------------------------

@pytest.mark.parametrize('form, shows', [
    ({'fetch': '1'}, 'Loaded the CITATION.cff from o/priv'),
    ({'version': '2.0'}, 'Set version = 2.0'),
    ({'whonew': '1', 'content': TEAM}, 'GitHub lists 1 contributor for o/priv'),
])
def test_a_remembered_token_is_used_when_none_is_typed(site, form, shows):
    remember(site)
    was = held(site)
    del site.file_requests[:]
    resp = site.client.post('/cff_update', data=dict({'repo': 'o/priv'}, **form, **AS_KEPT))
    page = text_of(resp)
    assert shows in page and is_kept(page)
    if 'content' not in form:
        # Read as the user, on api.github.com only
        assert '# private note' in box_of(page)
        assert site.sent_to(dis_cff.API) == [f'Bearer {USER_TOKEN}']
        assert site.sent_to(dis_cff.RAW) == []
    # It stays as it was: nothing is sent to the browser again
    assert sent(resp) == [] and held(site) == was and USER_TOKEN not in page


def test_a_new_file_is_built_with_the_remembered_token(site, monkeypatch):
    monkeypatch.setenv('GITHUB_TOKEN', 'ghp_' + 's' * 30)   # configured, and not what is used
    remember(site)
    resp = site.client.post('/cff', data=dict({'repo': 'o/priv'}, **AS_KEPT))
    page = text_of(resp)
    state = state_from(page)
    assert state is not None and state['name'] == 'priv' and 'your token' in page
    assert sent(resp) == [] and USER_TOKEN not in page
    # Step two has no token field. It asks GitHub for nothing, and changes nothing here.
    built = site.client.post('/cff', data={'build': '1', 'state': json.dumps(state),
                                           'use': 'rob'})
    assert 'repository-code: https://github.com/o/priv' in text_of(built)
    assert sent(built) == [] and held(site)


def test_a_typed_token_comes_first_and_takes_the_place_of_the_remembered_one(site):
    remember(site)
    del site.file_requests[:]
    resp = site.client.post('/cff_update', data={'repo': 'o/priv', 'fetch': '1',
                                                 'token': OTHER_TOKEN, 'remember': '1'})
    page = text_of(resp)
    # The other token was not given the private repository
    assert NOT_FOUND in page and site.sent_to(dis_cff.API) == [f'Bearer {OTHER_TOKEN}']
    assert len(sent(resp)) == 1 and is_kept(page)
    site.update(repo='o/full', fetch='1', **AS_KEPT)
    assert site.sent_to(dis_cff.API)[-1] == f'Bearer {OTHER_TOKEN}'


def test_a_get_only_says_whether_a_token_is_remembered(site):
    remember(site)
    was = held(site)
    del site.file_requests[:]
    resp = site.client.get('/cff?repo=o/priv&token=x&remember=0')
    assert is_kept(text_of(resp)) and sent(resp) == [] and held(site) == was
    assert site.file_requests == []


# ---- forgetting --------------------------------------------------------------

def test_the_form_sent_with_remember_unticked_forgets_the_token(site):
    remember(site)
    resp = site.client.post('/cff_update', data={'repo': 'o/priv', 'fetch': '1', 'token': ''})
    page = text_of(resp)
    # Used this one last time, which the page says; then it is gone
    assert box_of(page) == PRIVATE_CFF and says(page).startswith(FORGOTTEN)
    assert 'goldenrod' in tag(page, 'cff_token_status')
    assert removed(resp) and held(site) is None and not is_kept(page)
    assert NOT_FOUND in site.update(repo='o/priv', fetch='1', **AS_KEPT)


def test_a_token_typed_with_remember_unticked_ends_what_was_remembered(site):
    remember(site)
    resp = site.client.post('/cff_update', data={'repo': 'o/full', 'token': OTHER_TOKEN})
    page = text_of(resp)
    assert removed(resp) and held(site) is None and not is_kept(page)
    assert says(page).startswith(USED_ONCE)


def test_a_typed_token_that_is_not_one_leaves_what_was_remembered(site):
    remember(site)
    was = held(site)
    resp = site.client.post('/cff_update', data={'repo': 'o/priv', 'fetch': '1',
                                                 'token': 'bad token!', 'remember': '1'})
    page = text_of(resp)
    assert 'does not look like a GitHub token' in page
    assert sent(resp) == [] and held(site) == was and is_kept(page)


def test_forget_removes_the_cookie(site):
    remember(site)
    resp = site.client.post('/cff_token_forget')
    assert resp.get_json() == {'forgotten': True} and removed(resp)
    assert resp.headers.get('Cache-Control') == 'no-store'
    assert held(site) is None and not is_kept(site.get('/cff'))
    assert NOT_FOUND in site.update(repo='o/priv', fetch='1', **AS_KEPT)
    # With nothing remembered there is nothing to remove
    again = site.client.post('/cff_token_forget')
    assert again.get_json() == {'forgotten': True} and sent(again) == []


# ---- whose it is -------------------------------------------------------------

def test_only_the_sign_in_it_was_remembered_for_can_use_it(site):
    remember(site)
    was = held(site)
    del site.file_requests[:]
    # Someone else signs in to DIS on the same browser, which still holds the cookie
    site.person = SOMEONE_ELSE
    resp = site.client.post('/cff_update', data=dict({'repo': 'o/priv', 'fetch': '1'},
                                                     **AS_KEPT))
    page = text_of(resp)
    assert NOT_FOUND in page and 'enter a GitHub token of your own' in page
    assert not is_kept(page) and USER_TOKEN not in page
    # The first person's token went nowhere, and their copy is taken off the browser
    assert f'Bearer {USER_TOKEN}' not in site.sent_to(dis_cff.API)
    assert removed(resp) and held(site) is None
    # The copy itself was sound: under the sign-in it was made for, it still opens
    site.client.set_cookie(COOKIE, was)
    assert is_kept(site.get('/cff')) is False
    site.person = {'_id': 'roster-record-1'}
    site.client.set_cookie(COOKIE, was)
    assert is_kept(site.get('/cff'))
    assert box_of(site.update(repo='o/priv', fetch='1', **AS_KEPT)) == PRIVATE_CFF


def test_someone_else_is_told_nothing_about_the_token(site):
    remember(site)
    site.person = SOMEONE_ELSE
    resp = token_status(site, repo='o/priv')
    body = resp.get_json()
    assert 'kept' not in body and body.get('repo') is None and removed(resp)
    assert not is_kept(site.get('/cff'))


def _made_for_another(site):
    site.person = SOMEONE_ELSE
    key = site.names['cff_kept_key']()
    site.person = {'_id': 'roster-record-1'}
    return key.encrypt(USER_TOKEN.encode()).decode()


@pytest.mark.parametrize('damage', [
    lambda site, was: 'not a cookie of ours',
    lambda site, was: was[:-4],
    lambda site, was: was[:20] + ('A' if was[20] != 'A' else 'B') + was[21:],
    lambda site, was: 'café',
    lambda site, was: fernet.Fernet(fernet.Fernet.generate_key()).encrypt(b'x' * 40).decode(),
    lambda site, was: site.names['cff_kept_key']().encrypt(b'not a token!').decode(),
    lambda site, was: _made_for_another(site),
])
def test_a_copy_that_does_not_open_is_no_token_and_is_removed(site, damage):
    remember(site)
    site.client.set_cookie(COOKIE, damage(site, held(site)))
    resp = site.client.get('/cff')
    assert resp.status_code == 200 and not is_kept(text_of(resp))
    assert removed(resp) and held(site) is None
    assert NOT_FOUND in site.update(repo='o/priv', fetch='1', **AS_KEPT)


def test_a_new_session_secret_leaves_what_was_remembered_unreadable(site):
    remember(site)
    assert site.client.application.secret_key == SESSION_SECRET
    site.client.application.secret_key = 'the session secret, once it has been changed'
    resp = site.client.get('/cff')
    assert not is_kept(text_of(resp)) and removed(resp)


def test_a_token_is_remembered_for_a_year(site):
    key = site.names['cff_kept_key']()
    now = int(time.time())
    site.client.set_cookie(COOKIE, key.encrypt_at_time(USER_TOKEN.encode(),
                                                       now - YEAR + 3600).decode())
    assert is_kept(site.get('/cff'))
    site.client.set_cookie(COOKIE, key.encrypt_at_time(USER_TOKEN.encode(),
                                                       now - YEAR - 3600).decode())
    resp = site.client.get('/cff')
    assert not is_kept(text_of(resp)) and removed(resp)


@pytest.mark.parametrize('without', ['secret', 'person', 'record'])
def test_nothing_is_remembered_without_a_session_secret_or_a_sign_in(site, without):
    if without == 'secret':
        site.client.application.secret_key = ''
    else:
        site.person = None if without == 'person' else {'given': ['No'], 'family': ['Record']}
    resp = remember(site)
    page = text_of(resp)
    assert sent(resp) == [] and held(site) is None and not is_kept(page)
    assert says(page).startswith(USED_ONCE)
    assert site.client.post('/cff_token_keep', data={'token': USER_TOKEN}).get_json() == {
        'kept': False}


def test_two_people_get_different_copies_of_the_same_token(site):
    remember(site)
    first = held(site)
    site.client.delete_cookie(COOKIE)
    site.person = SOMEONE_ELSE
    remember(site)
    second = held(site)
    assert first and second and first != second
    assert box_of(site.update(repo='o/priv', fetch='1', **AS_KEPT)) == PRIVATE_CFF


# ---- a token left in the browser's storage by an earlier page ----------------

def test_a_token_from_the_browsers_storage_is_taken_over(site):
    resp = site.client.post('/cff_token_keep', data={'token': USER_TOKEN})
    (line,) = sent(resp)
    assert resp.get_json() == {'kept': True} and 'HttpOnly' in line
    assert resp.headers.get('Cache-Control') == 'no-store'
    assert USER_TOKEN not in line and USER_TOKEN not in text_of(resp)
    assert is_kept(site.get('/cff'))
    assert box_of(site.update(repo='o/priv', fetch='1', **AS_KEPT)) == PRIVATE_CFF


@pytest.mark.parametrize('token', ['', '   ', 'bad token!', 'short', 'x' * 300,
                                   'ghp_good\r\nSet-Cookie: a=b'])
def test_what_is_not_a_token_is_not_taken_over(site, token):
    remember(site)
    was = held(site)
    resp = site.client.post('/cff_token_keep', data={'token': token})
    assert resp.get_json() == {'kept': False} and sent(resp) == [] and held(site) == was


# ---- the lines under the field -----------------------------------------------

def test_the_check_is_about_the_remembered_token_when_none_is_sent(site):
    assert 'kept' not in token_status(site, repo='o/priv').get_json()
    remember(site)
    resp = token_status(site, repo='o/priv')
    body = resp.get_json()
    assert body['valid'] is True and body['kept'] is True
    assert body['repo'] == {'name': 'o/priv', 'readable': True, 'private': True, 'note': ''}
    assert sent(resp) == [] and USER_TOKEN not in text_of(resp)
    # A token that is sent is the one checked, and the answer does not say otherwise
    typed = token_status(site, token=OTHER_TOKEN, repo='o/priv').get_json()
    assert 'kept' not in typed and typed['repo']['readable'] is False
    # What is wrong with the remembered one is said to be about it
    site.rate_limited = True
    body = token_status(site).get_json()
    assert body['valid'] is False and body['kept'] is True and 'rate limit' in body['message']


def test_the_page_asks_about_a_remembered_token_without_holding_it(site):
    page = text_of(remember(site))
    script = page.split("id='cff_token'")[1]
    assert "var kept = tok.getAttribute('data-kept') === '1';" in script
    assert 'kept: function () { return kept; }});' in script
    assert '} else if (kept || tok.value) { line.check(false); }' in script
    # Nothing typed: the request carries no token, and the server checks its own copy
    assert 'var sent = value ? {token: value} : {};' in page
    assert "if (!value && !o.kept()) {" in page
    assert "var name = d.kept ? 'The remembered token' : 'Token';" in page
    assert "if (o.tok.value.trim() || o.kept()) { timer = setTimeout(" in page
    # Forget asks the server, which alone can remove a cookie no script can read
    assert "post('/cff_token_forget').then(function (d) {" in script
    assert 'document.cookie' not in page
    # Remember goes with the form, so the box must be as the page says: a browser that
    # puts back an old, unticked state on a reload would have the token forgotten
    assert "name='remember' value='1' checked>" in page
    assert 'if (!event.persisted && kept) { rem.checked = true; }' in script
    # ... and unticked, a token still in the old storage goes too, once the form does
    assert script.index('return;\n    }') < script.index('if (!rem.checked) { dropOld(); }')


# ---- the token is nowhere it can be read -------------------------------------

def test_the_token_is_in_no_page_and_no_header(site):
    answers = [remember(site), site.client.get('/cff'),
               site.client.post('/cff_update', data=dict({'repo': 'o/priv', 'fetch': '1'},
                                                         **AS_KEPT)),
               site.client.post('/cff', data=dict({'repo': 'o/priv'}, **AS_KEPT)),
               site.client.post('/cff_update', data=dict({'repo': 'o/full', 'content': OLD,
                                                         'version': '9'}, **AS_KEPT)),
               token_status(site, repo='o/priv'),
               site.client.post('/cff_token_keep', data={'token': USER_TOKEN}),
               site.client.post('/cff_token_forget')]
    for resp in answers:
        assert resp.status_code == 200
        assert USER_TOKEN not in text_of(resp)
        assert all(USER_TOKEN not in value for _, value in resp.headers.items())
