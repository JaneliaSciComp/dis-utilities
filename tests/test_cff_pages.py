''' Page-level tests for the CITATION.cff builder: /cff, /cff_update and
    /cff_token_status. tests/test_cff_token_kept.py has those for a GitHub token that
    is remembered.

    tests/test_dis_cff.py covers the file logic in api/dis_cff.py. These drive the
    pages themselves through Flask's test client: what a page shows and where, that
    a GitHub token is never written into one, that the server's own token never
    opens a private repository, that text a contributor controls is escaped, and
    that data which came back through the browser cannot break a page.

    The page code is taken from dis_responder with ast rather than imported
    (importing it needs a config file and a database). Every top-level function
    named cff_* and constant named CFF_* - the whole of the builder, and nothing
    else - is compiled as it stands, decorators included, and run against the real
    dis_cff and dis_html. GitHub, Zenodo, the DOI registrars and the DIS roster are
    faked: nothing is sent anywhere.

    A GitHub token that is remembered goes out as a cookie: encrypted for the person
    who is signed in, whom a test can change (Site.person) to be someone else at the
    same browser.

    These read a page as text. What only a browser can show (a press on a button
    that is lost because the page moved, a field a password manager mistakes for a
    sign-in) is checked by tests/browser/cff_probe.py, which is run by hand.
'''

import ast
import base64
import copy
import html
import json
import os
import re
import types
from datetime import date
from pathlib import Path
from urllib.parse import quote, unquote

import pytest

# The pages need Flask to be driven, and dis_cff needs the rest to import. A checkout
# without them skips this file instead of failing to collect.
flask = pytest.importorskip('flask')
yaml = pytest.importorskip('yaml')
for _needed in ('jsonschema', 'dateutil', 'requests', 'cryptography'):
    pytest.importorskip(_needed)

# pylint: disable=wrong-import-position
from cryptography.fernet import Fernet, InvalidToken             # noqa: E402
from cryptography.hazmat.primitives import hashes                # noqa: E402
from cryptography.hazmat.primitives.kdf.hkdf import HKDF         # noqa: E402
from werkzeug.datastructures import MultiDict       # noqa: E402

import dis_cff                                       # noqa: E402
import dis_html                                      # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
RESPONDER_PATH = ROOT / 'api' / 'dis_responder.py'
CSS = (ROOT / 'api' / 'static' / 'css' / 'main.css').read_text(encoding='utf-8')


def _top_level_name(node):
    if isinstance(node, ast.FunctionDef):
        return node.name
    if isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name):
        return node.targets[0].id
    return ''


def _builder():
    ''' The CITATION.cff builder as dis_responder defines it: compiled code, and the
        names it defines. Compiling the nodes rather than their source text keeps
        the route decorators and the line numbers of the real file. '''
    tree = ast.parse(RESPONDER_PATH.read_text(encoding='utf-8'))
    picked = [node for node in tree.body
              if _top_level_name(node).lower().startswith('cff_')]
    code = compile(ast.Module(body=picked, type_ignores=[]), str(RESPONDER_PATH), 'exec')
    return code, {_top_level_name(node) for node in picked}


BUILDER, BUILDER_NAMES = _builder()

# Tokens are put together here so that no token-shaped text sits in the repository.
USER_TOKEN, SERVER_TOKEN = 'github_pat_' + 'u' * 30, 'ghp_' + 's' * 30
OTHER_TOKEN, DEAD_TOKEN = 'ghp_' + 'o' * 30, 'ghp_' + 'd' * 30
NOPERM_TOKEN = 'github_pat_' + 'n' * 30      # sees the private repository, lacks Contents
CAN_SEE_PRIVATE = {f'Bearer {token}' for token in (USER_TOKEN, SERVER_TOKEN, NOPERM_TOKEN)}

OLD = "# keep me\ncff-version: 1.2.0\nmessage: m\ntitle: t\nversion: '1.0'\nauthors:\n- name: Z\n"
EDITED = OLD.replace('- name: Z', '- name: Zed\n- name: Extra Person')
MISTYPED_ORCID = OLD.replace(
    'name: Z', 'family-names: Z\n  orcid: https://orcid.org/0000-0002-1825-0098')
PRIVATE_CFF = ('cff-version: 1.2.0\nmessage: m\ntitle: priv\n# private note\n'
               'authors:\n- name: Org\n')
TEAM = ('# team file\ncff-version: 1.2.0\nmessage: m\ntitle: team\nauthors:\n'
        '  - family-names: Svirskas\n    given-names: Rob\n')
ZENODO_FOUND = {'doi': '10.5281/zenodo.1000', 'all_versions': True,
                'latest': '10.5281/zenodo.1001', 'version': 'v1.2.3<b>'}
EVIL_NAME = '<script>alert`1`</script> Evil'
EVIL_ESCAPED = '&lt;script&gt;alert`1`&lt;/script&gt; Evil'
ASK_OWN = ('it is private. For a private repository, enter a GitHub token of your own '
           'that can read it')
FORM = "id='cff_form'"
SESSION_SECRET = 'a session secret ' + 'for these tests only'


def _repo(name, **more):
    return dict({'name': name, 'description': 'd', 'html_url': f'https://github.com/o/{name}',
                 'homepage': '', 'license': None}, **more)


def _users(*rows):
    return [{'login': login, 'contributions': count,
             'type': 'Bot' if login.endswith('[bot]') else 'User'} for login, count in rows]


# GitHub's API, as far as the builder reads it. o/r is the everyday repository.
GITHUB = {
    '/rate_limit': {'resources': {'core': {'remaining': 4000, 'limit': 5000, 'reset': 0}}},
    '/repos/o/r': _repo('r', description='d <b>x</b>', license={'spdx_id': 'BSD-3-Clause'}),
    '/repos/o/r/releases/latest': {'tag_name': '1.2', 'published_at': '2026-11-24T10:00:00Z'},
    '/repos/o/r/topics': {'names': ['imaging']},
    '/repos/o/r/contributors': _users(('rob', 9), ('mono', 5), ('bot[bot]', 3), ('vee', 2),
                                      ('evil', 1)),
    '/users/rob': {'name': 'Robert Svirskas', 'company': '@Janelia'},
    '/users/mono': {'name': None, 'company': None},
    '/users/vee': {'name': 'Virginia (Vee) Scarlett', 'company': 'UCSB'},
    # A name and a company that would run as script if a page did not escape them.
    # No parentheses in the name: a display name loses those (they hold nicknames).
    '/users/evil': {'name': EVIL_NAME, 'company': '<img src=x onerror=alert(2)>'},
    '/users/named': {'name': 'Claude Code', 'company': None},
    # no contributors at all
    '/repos/o/empty': _repo('empty', description=None),
    '/repos/o/empty/topics': {'names': []},
    '/repos/o/empty/contributors': [],
    # already has a CITATION.cff (see FILES); o/haz also says where its default branch is
    '/repos/o/has': _repo('has', description=None),
    '/repos/o/has/topics': {'names': []},
    '/repos/o/has/contributors': [],
    '/repos/o/haz': _repo('haz', id=7, default_branch='dev/x y'),
    '/repos/o/haz/topics': {'names': []},
    '/repos/o/haz/contributors': _users(('rob', 9)),
    # AI tools among the contributors
    '/repos/o/ai': _repo('ai'),
    '/repos/o/ai/topics': {'names': []},
    '/repos/o/ai/contributors': _users(('rob', 9), ('claude', 8), ('CursorAgent', 7),
                                       ('claude[bot]', 6), ('named', 5),
                                       ('dependabot[bot]', 4)),
    # private: GitHub shows it only to a token that was given it
    '/repos/o/priv': _repo('priv', id=99, private=True, description='secret thing'),
    '/repos/o/priv/topics': {'names': []},
    '/repos/o/priv/contributors': _users(('rob', 9)),
    # archived on Zenodo, with no CITATION.cff yet
    '/repos/o/zen': _repo('zen', id=4242, default_branch='main'),
    '/repos/o/zen/topics': {'names': []},
    '/repos/o/zen/contributors': _users(('rob', 9)),
    # has a CITATION.cff (TEAM) that names only one of its contributors
    '/repos/o/team': _repo('team', id=8, default_branch='main'),
    '/repos/o/team/contributors': _users(('rob', 1200), ('mono', 5), ('bot[bot]', 3),
                                         ('claude', 3), ('vee', 2), ('evil', 1)),
}
for _login in ('rob', 'mono', 'vee', 'evil', 'named'):
    GITHUB[f'/users/{_login}/social_accounts'] = []

# The CITATION.cff of each public repository that has one
FILES = {'o/has': 'cff-version: 1.2.0\n', 'o/haz': 'cff-version: 1.2.0\n', 'o/full': OLD,
         'o/team': TEAM}


class FakeResponse:
    ''' As much of a requests response as dis_cff reads '''
    def __init__(self, code=200, data=None, text='', headers=None):
        self.status_code, self.data, self.text = code, data, text
        self.content = text.encode()
        self.headers = headers or {'X-RateLimit-Remaining': '50'}

    def json(self):
        return self.data


class Roster:
    ''' The DIS orcid collection: one current employee and one former one '''
    PEOPLE = {'svirskas': [{'orcid': '0000-0002-1111-2222', 'given': ['Robert', 'Rob'],
                            'family': ['Svirskas'], 'workerType': 'Employee'}],
              'scarlett': [{'orcid': '0000-0003-3333-4444', 'given': ['Virginia'],
                            'family': ['Scarlett'], 'workerType': 'Employee',
                            'alumni': True}]}

    def find(self, query, *_args, **_kwargs):
        family = query['family']['$regex'].strip('^$').replace('\\', '').lower()
        return self.PEOPLE.get(family, [])


class NoDois:
    ''' The DIS dois collection, holding nothing '''
    @staticmethod
    def find_one(*_args, **_kwargs):
        return None


class Site:
    ''' The builder's pages behind Flask's test client, and the outside world they
        talk to. A test changes the world through these attributes. '''
    def __init__(self):
        self.client = None
        self.names = {}              # the page code's own names, as it runs
        # Who is signed in: the roster record a remembered token is encrypted for
        self.person = {'_id': 'roster-record-1'}
        self.github = copy.deepcopy(GITHUB)
        self.files = dict(FILES)
        self.zenodo = {4242: dict(ZENODO_FOUND)}    # GitHub repository id -> what Zenodo holds
        self.rate_limited = False
        # What is wrong with the host files are read from: None (nothing), 'down' (no
        # answer), or the HTTP status it gives instead of an answer
        self.file_trouble = None
        self.file_requests = []      # (address, Authorization) of each CITATION.cff request
        self.zenodo_requests = []    # each repository id Zenodo was asked about

    # --- the outside world -------------------------------------------------
    def api(self, path, auth):
        ''' api.github.com '''
        if self.rate_limited:
            return FakeResponse(403, {'message': 'API rate limit exceeded'},
                                headers={'X-RateLimit-Remaining': '0', 'X-RateLimit-Reset': '0'})
        if path == '/rate_limit' and auth:
            return FakeResponse(data=self.github[path], headers={
                'X-RateLimit-Remaining': '4000',
                'github-authentication-token-expiration': '2099-01-01 00:00:00 UTC'})
        if path.startswith('/repos/o/priv') and auth not in CAN_SEE_PRIVATE:
            return FakeResponse(404, {'message': 'Not Found'})
        if path == '/repos/o/priv/releases/latest' and auth == f'Bearer {NOPERM_TOKEN}':
            return FakeResponse(403, {'message': 'Resource not accessible by personal '
                                                 'access token'})
        if path in self.github:
            return FakeResponse(data=self.github[path])
        return FakeResponse(404, {'message': 'Not Found'})

    def file(self, url, timeout=0, headers=None, **_kwargs):   # pylint: disable=unused-argument
        ''' requests.get, which the builder uses only to read a CITATION.cff: the raw
            host is anonymous, so it has public files only; the API serves a public
            repository's file to any token GitHub accepts, and a private one's to a
            token that may read it. '''
        auth = (headers or {}).get('Authorization')
        self.file_requests.append((url, auth))
        if self.file_trouble == 'down':
            raise dis_cff.requests.ConnectionError('no answer')
        if self.file_trouble:
            return FakeResponse(self.file_trouble, text='try later')
        if url.startswith(dis_cff.RAW):
            owner, name = url[len(dis_cff.RAW):].strip('/').split('/')[:2]
            text = self.files.get(f'{owner}/{name}')
            return FakeResponse(text=text) if text is not None \
                else FakeResponse(404, text='404: Not Found')
        asked = re.fullmatch(re.escape(dis_cff.API) + r'/repos/(\w+/\w+)/contents/CITATION\.cff',
                             url)
        if asked and auth == f'Bearer {DEAD_TOKEN}':
            return FakeResponse(401, text='{"message": "Bad credentials"}')
        if asked and asked.group(1) == 'o/priv':
            if auth == f'Bearer {USER_TOKEN}':
                return FakeResponse(text=PRIVATE_CFF)
            if auth == f'Bearer {NOPERM_TOKEN}':
                return FakeResponse(403, text='{"message": "Resource not accessible by '
                                              'personal access token"}')
        elif asked and auth and asked.group(1) in self.files:
            return FakeResponse(text=self.files[asked.group(1)])
        return FakeResponse(404, text='{"message": "Not Found"}')

    @staticmethod
    def registrar(url):
        ''' The DOI registrars: no DOI is registered '''
        if url.startswith(dis_cff.DOI_RA):
            return 200, [{'status': 'DOI does not exist'}]
        return 404, None

    def zenodo_doi(self, repo_id):
        self.zenodo_requests.append(repo_id)
        found = self.zenodo.get(repo_id)
        return dict(found) if found else None

    # --- the pages ---------------------------------------------------------
    def get(self, url):
        return self.client.get(url).get_data(as_text=True)

    def post(self, url, data=None):
        return self.client.post(url, data=data or {}).get_data(as_text=True)

    def step_two(self, repo, **form):
        ''' The page that lists a repository's contributors, and the state it carries '''
        page = self.post('/cff', dict(form, repo=repo))
        return page, state_from(page)

    def build(self, state, *pairs, **form):
        ''' Step two submitted: pairs are the repeated fields (use=login) '''
        text = state if isinstance(state, str) else json.dumps(state)
        return self.post('/cff', MultiDict([('build', '1'), ('state', text)]
                                           + list(form.items()) + list(pairs)))

    def update(self, **form):
        return self.post('/cff_update', form)

    def whonew(self, **form):
        return self.update(whonew='1', **form)

    def sent_to(self, host):
        ''' The Authorization of each file request made to a host '''
        return [auth for url, auth in self.file_requests if url.startswith(host)]


def make_site(monkeypatch, **stand_ins):
    ''' The builder's pages, with the outside world faked.
        Keyword arguments:
          monkeypatch: what undoes the faking afterwards
          stand_ins: replacements for names the page code is given (app,
                     render_template, ...). tests/browser/cff_probe.py uses these to
                     serve the pages in the site's real templates.
        Returns:
          Site
    '''
    # A GITHUB_TOKEN in the developer's shell would turn "no token" into "the
    # server's token"; a test that wants a server token sets one.
    monkeypatch.delenv('GITHUB_TOKEN', raising=False)
    world = Site()

    class Session:
        ''' requests.Session, as the builder's GitHub client uses it '''
        def __init__(self):
            self.headers = {}

        def get(self, url, params=None, timeout=0):     # pylint: disable=unused-argument
            return world.api(url.replace(dis_cff.API, ''), self.headers.get('Authorization'))

    monkeypatch.setattr(dis_cff.requests, 'Session', Session)
    monkeypatch.setattr(dis_cff.requests, 'get', world.file)
    monkeypatch.setattr(dis_cff, '_get_json', world.registrar)
    monkeypatch.setattr(dis_cff, 'zenodo_doi', world.zenodo_doi)

    database = types.SimpleNamespace(orcid=Roster(), dois=NoDois())
    namespace = {
        # what dis_responder imports
        'request': flask.request, 'make_response': flask.make_response,
        'g': flask.g, 'after_this_request': flask.after_this_request, 'base64': base64,
        'Fernet': Fernet, 'InvalidToken': InvalidToken, 'hashes': hashes, 'HKDF': HKDF,
        'jsonify': flask.jsonify, 'escape': html.escape, 'quote': quote, 'json': json,
        'os': os, 're': re, 'dis_cff': dis_cff, 'safe': dis_html.safe, 'cell': dis_html.cell,
        'render_table': dis_html.render_table, 'callout': dis_html.callout,
        'tiny_badge': dis_html.tiny_badge,
        # what it defines elsewhere, stood in for
        'app': flask.Flask(__name__), 'DB': {'dis': database},
        'DL': types.SimpleNamespace(is_datacite=lambda doi: False),
        'restricted': lambda arg=None: arg if callable(arg) else (lambda func: func),
        'current_user': lambda: world.person,
        'endpoint_access': lambda: None,
        'generate_navbar': lambda active: f'[nav:{active}]',
        'render_template': lambda name, **kw: kw.get('navbar', '') + (kw.get('html') or ''),
    }
    namespace.update(stand_ins)
    # What signs the session cookie on the real site. A remembered token's key is made
    # from it, so without one nothing can be remembered.
    namespace['app'].secret_key = namespace['app'].secret_key or SESSION_SECRET
    exec(BUILDER, namespace)                              # pylint: disable=exec-used
    world.client = namespace['app'].test_client()
    world.names = namespace
    return world


@pytest.fixture(name='site')
def fixture_site(monkeypatch):
    return make_site(monkeypatch)


@pytest.fixture(name='state')
def fixture_state(site):
    ''' What step two carries for o/r: four people (rob, mono, vee, evil) and a bot '''
    return site.step_two('o/r', emails='1')[1]


def state_from(page):
    match = re.search(r"name='state' value='([^']*)'", page)
    return json.loads(html.unescape(match.group(1))) if match else None


def cff_from(page):
    ''' The finished file on the page that shows a newly built one '''
    match = re.search(r"<pre id='cfftext'[^>]*>(.*?)</pre>", page, re.S)
    return html.unescape(match.group(1)) if match else None


def box_of(page):
    ''' The text in the box that holds an existing CITATION.cff, as a browser reads it
        (it drops the line break that follows the tag, which the page adds for it to
        drop), or None when the page has no box: no file has been read yet '''
    match = re.search(r"<textarea[^>]*id='cff_content'[^>]*>\n(.*?)</textarea>", page, re.S)
    return html.unescape(match.group(1)) if match else None


def button(page, ident):
    ''' A button's opening tag, or None when the page does not have it '''
    match = re.search(rf"<button[^>]*id='{ident}'[^>]*>", page)
    return match.group(0) if match else None


def callouts(page):
    return re.findall(r"callout-body'>(.*?)</div>", page)


def github_button(page):
    ''' The button that takes the file to GitHub: (label, address, tag), or None '''
    match = re.search(r"<a [^>]*id='cff_github'[^>]*>([^<]*)</a>", page)
    if not match:
        return None
    href = html.unescape(re.search(r"href='([^']*)'", match.group(0)).group(1))
    return match.group(1), href, match.group(0)


# ---- the code under test is the code in dis_responder ------------------------

def test_the_builder_is_found_in_dis_responder(site):
    assert {'cff_builder', 'cff_update', 'cff_token_status', 'cff_main_html',
            'cff_form_values', 'cff_selection_html', 'CFF_TOKEN_FIELD',
            'CFF_TOKEN_CHECK_JS', 'cff_token_keep', 'cff_token_forget', 'cff_form_token',
            'CFF_KEPT_COOKIE'} <= BUILDER_NAMES
    rules = {rule.rule for rule in site.client.application.url_map.iter_rules()}
    assert {'/cff', '/cff_update', '/cff_token_status', '/cff_token_keep',
            '/cff_token_forget'} <= rules


# ---- the main page -----------------------------------------------------------

def test_the_page_is_under_tools_and_has_one_form(site):
    resp = site.client.get('/cff')
    page = resp.get_data(as_text=True)
    assert resp.status_code == 200 and '[nav:Tools]' in page
    assert page.count('<form') == 1 and FORM in page
    assert 'Zenodo, figshare, Code Ocean' in page       # the DOI label names no one registrar
    assert 'Zenodo is asked whether it archives this repository' in page
    # The form may carry a token, so no page of the builder is kept by a cache
    assert resp.headers.get('Cache-Control') == 'no-store'


def test_what_every_button_uses_is_asked_for_once(site):
    # The page used to have a form for a new file and another for an existing one,
    # each with its own repository, token, version, date and DOI.
    first = (site.get('/cff'), site.post('/cff', {'repo': 'o/missing'}),
             site.update(repo='o/none'))
    existing = (site.update(repo='o/full', version='2.0'), site.whonew(repo='o/team'),
                site.update(repo='o/has'))
    for page in first + existing:
        assert page.count('<form') == 1
        for name in ('repo', 'token', 'version', 'released', 'today', 'doi'):
            assert page.count(f"name='{name}'") == 1, name
    # What only a new file uses is in the same form on the first page, and is not
    # asked for on a page about an existing file
    for name in ('affiliation', 'cite_doi', 'emails'):
        assert all(page.count(f"name='{name}'") == 1 for page in first), name
        assert not any(f"name='{name}'" in page for page in existing), name


def test_a_page_about_an_existing_file_shows_only_that_file_and_only_once(site):
    # An update used to come back as the result with the whole first page under it:
    # the file twice, the introduction, and a card for building a new file.
    for page in (site.update(repo='o/full'), site.update(repo='o/full', version='2.0'),
                 site.whonew(repo='o/team'), site.update(repo='o/full', fetch='1'),
                 site.update(repo='o/has')):
        assert page.count('<textarea') == 1 and "id='cfftext'" not in page
        assert 'Builds a CITATION.cff from a GitHub' not in page
        assert '<h5>New file</h5>' not in page and button(page, 'cff_build') is None
        # Every button says what kind it is: one with no type would send the form
        assert not re.search(r"<button(?![^>]*\btype=)", page)
    page = site.update(repo='https://github.com/o/full/tree/main', version='2.0')
    # The repository is a heading and travels unseen: the box holds that one's file
    assert '<h4>o/full</h4>' in page
    assert "<input type='hidden' id='repo' name='repo' value='o/full'>" in page
    # The message, then the file with what takes it away, then what changes it
    assert page.index('callout-success') < page.index('>Copy<') < page.index("id='cff_content'") \
        < page.index("id='version'") < page.index("id='cff_token'") \
        < page.index("id='cff_update'") < page.index("id='cff_whonew'") \
        < page.index("id='cff_reload'")
    # Start over goes back to the first page, with the repository filled in
    assert "<a href='/cff?repo=o%2Ffull' class='btn btn-link'>Start over</a>" in page
    assert "value='o/full'" in site.get('/cff?repo=o%2Ffull')


def test_copy_and_download_take_the_text_as_it_is_in_the_box(site):
    page = site.update(repo='o/full', version='2.0')
    assert "return box ? box.value : document.getElementById('cfftext').textContent" in page
    assert page.count("onclick='navigator.clipboard.writeText(cffText())'") == 2   # Copy, GitHub
    assert "new Blob([cffText()]" in page
    # ... so the page says when that text has been edited and not checked since, and
    # what takes it away is off until Update has checked it
    note = re.search(r"<span id='cff_edited'[^>]*>([^<]*)</span>", page)
    assert 'visibility:hidden' in note.group(0) and 'not checked yet' in note.group(1)
    assert 'the buttons above are off until Update has checked it' in note.group(1)
    assert "var edited = box.value !== box.defaultValue;" in page
    assert "note.style.visibility = edited ? 'visible' : 'hidden';" in page
    assert page.count('cff-take') == 4          # Copy, Download, the GitHub button; the script
    assert "document.querySelectorAll('.cff-take')" in page
    assert 'control.disabled = edited;' in page
    assert "control.classList.toggle('disabled', edited);" in page       # the link among them
    # A browser that puts edited text back in the box fires no input event for it
    assert "box.addEventListener('input', mark);" in page
    assert "window.addEventListener('pageshow', mark);" in page
    # A newly built file is not in a box, and is taken as displayed
    built = site.build(site.step_two('o/r')[1], ('use', 'rob'))
    assert box_of(built) is None and "id='cff_edited'" not in built
    assert "onclick='navigator.clipboard.writeText(cffText())'" in built


def test_a_file_is_offered_to_take_away_only_once_it_has_passed_the_check(site):
    # Copy, Download and the GitHub button used to sit under "This CITATION.cff is not
    # valid", with the instruction to save the file in the repository root.
    def offers(page):
        return ('>Copy<' in page, '>Download<' in page, github_button(page) is not None,
                'in the repository root' in page)
    for page in (site.update(repo='o/has'),                       # failed the check
                 site.update(repo='o/has', version='1'),
                 site.update(content='x: [', repo='o/full'),      # cannot be read
                 site.update(repo='o/full', fetch='1'),           # loaded, not checked
                 site.whonew(repo='o/team')):                     # compared, not checked
        assert box_of(page) is not None and offers(page) == (False, False, False, False)
        assert 'are offered once this text has passed the check: click Update' in page
        assert 'cffText' not in page
        # The box still says when it has been edited
        note = re.search(r"<span id='cff_edited'[^>]*>([^<]*)</span>", page)
        assert note.group(1) == 'Edited, and not checked yet.'
    for page in (site.update(repo='o/full'), site.update(repo='o/full', version='2.0'),
                 site.update(repo='o/full', content=EDITED)):
        assert offers(page) == (True, True, True, True)
        assert 'are offered once this text has passed' not in page


def test_a_file_that_starts_with_a_blank_line_keeps_it_in_the_box(site):
    # A browser drops a line break that directly follows <textarea>
    page = site.update(content='\n' + OLD)
    assert "max-width:900px'>\n\n# keep me" in page and box_of(page) == '\n' + OLD


def test_each_card_has_its_own_buttons(site):
    home = site.get('/cff')
    assert home.index('<h5>New file</h5>') < home.index("id='cff_build'") \
        < home.index('<h5>Existing file</h5>') < home.index("id='cff_update'") \
        < home.index("id='cff_whonew'")
    # Build goes to the form's own address; the existing file's buttons to theirs
    assert "action='/cff'" in home and 'formaction' not in button(home, 'cff_build')
    for ident in ('cff_update', 'cff_whonew'):
        assert "formaction='/cff_update'" in button(home, ident)
    assert "name='whonew' value='1'" in button(home, 'cff_whonew')
    assert "name='whonew'" not in button(home, 'cff_update')


def test_an_existing_file_comes_from_github_so_the_first_page_has_no_box(site):
    home = site.get('/cff')
    assert box_of(home) is None and '<textarea' not in home
    assert button(home, 'cff_reload') is None
    # Once the repository's file has been read it is in a box, to edit and check again
    page = site.update(repo='o/full')
    assert box_of(page) == OLD and "action='/cff_update'" in page
    assert "name='fetch' value='1'" in button(page, 'cff_reload')


def test_what_was_entered_is_kept_until_it_has_been_used(site):
    form = {'repo': 'o/full', 'version': '2.0', 'released': '2026-12-01', 'affiliation': 'X U',
            'cite_doi': '10.1234/x', 'doi': '10.5281/zenodo.9', 'emails': '1'}
    # A button that sets nothing, and an update that did not go ahead
    for page in (site.whonew(**form), site.update(fetch='1', **form),
                 site.update(**dict(form, repo='o/has'))):
        assert box_of(page) is not None
        for typed in ('2.0', '2026-12-01', '10.5281/zenodo.9'):
            assert f"value='{typed}'" in page
        assert "id='today' name='today' value='1'>" in page         # not ticked, so not ticked
    # A page that could not go ahead is the first page again, with everything on it
    for page in (site.post('/cff', dict(form, repo='o/missing')),
                 site.update(**dict(form, repo='o/none'))):
        for typed in ('2.0', '2026-12-01', 'X U', '10.1234/x', '10.5281/zenodo.9'):
            assert f"value='{typed}'" in page
        assert "id='emails' name='emails' value='1' checked" in page
        assert "id='today' name='today' value='1'>" in page


def test_what_an_update_has_set_is_not_set_again(site):
    # The version, date and DOI used to stay in their fields after an update, so the
    # next Update applied them again to the result: a hand edit of one of those lines
    # was put back, and every later check said "Set version = ..." as if it had.
    page = site.update(repo='o/full', version='2.0', released='2026-12-01',
                       doi='10.5281/zenodo.9')
    assert 'Set version = 2.0, date-released = 2026-12-01, doi = 10.5281/zenodo.9' in page
    for name in ('version', 'released', 'doi'):
        assert re.search(rf"<input[^>]*id='{name}'[^>]*value=''", page), name
    assert "<input type='hidden' id='repo' name='repo' value='o/full'>" in page
    # What a browser sends back from that page, with one of those lines edited by hand
    fields = {name: re.search(rf"id='{name}'[^>]*value='([^']*)'", page).group(1)
              for name in ('repo', 'version', 'released', 'doi')}
    edited = box_of(page).replace("version: '2.0'", "version: '2.0.1'")
    assert edited != box_of(page)
    again = site.update(content=edited, **fields)
    assert yaml.safe_load(box_of(again))['version'] == '2.0.1'
    assert 'The text from the box is valid CFF 1.2.0' in again and 'Set version' not in again
    # Today's date is not stamped again on a later day either
    page = site.update(repo='o/full', today='1')
    assert 'Set date-released' in page and "id='today' name='today' value='1'>" in page


def test_a_typed_date_is_switched_off_while_todays_date_is_ticked(site):
    # A date typed beside a ticked "Use today's date" used to be passed over without a
    # word. Both pages have the fields, and the script that goes with them.
    for page in (site.get('/cff'), site.update(repo='o/full')):
        assert page.index("id='today'") < page.index('function sync() { date.disabled = '
                                                     'today.checked; }')
        assert "today.addEventListener('change', sync);" in page
        assert "window.addEventListener('pageshow', sync);" in page


def test_the_token_help_is_folded_but_what_happens_to_the_token_is_not(site):
    home = site.get('/cff')
    shown, folded = home.split('<details')
    assert 'It is sent to GitHub only, is not stored by DIS' in shown
    assert '<summary>Which token to use</summary>' in folded
    assert 'Contents: read-only' in folded.split('</details>')[0]


def test_prefilled_values_are_escaped(site):
    page = site.get('/cff?repo=%22%3E%3Cscript%3Ealert(1)%3C/script%3E&doi=%27onfocus%3D%27x')
    assert '<script>alert(1)' not in page and '&lt;script&gt;' in page


@pytest.mark.parametrize('repo, said', [('', 'Enter a GitHub repository'),
                                        ('not a repo', 'is not a GitHub repository')])
def test_a_missing_or_malformed_repository_is_reported(site, repo, said):
    assert said in site.post('/cff', {'repo': repo})


def test_a_pasted_browser_address_is_accepted(site):
    assert "name='state'" in site.post('/cff', {'repo': 'https://github.com/o/r/tree/main?tab=x'})


def test_the_forms_carry_the_class_the_stylesheet_targets(site):
    assert "id='cff_form' class='cff-form'" in site.get('/cff')
    assert "id='cff_select_form' class='cff-form'" in site.post('/cff', {'repo': 'o/r'})


def _luminance(color):
    parts = [int(color[i:i + 2], 16) / 255 for i in (1, 3, 5)]
    linear = [c / 12.92 if c <= 0.03928 else ((c + 0.055) / 1.055) ** 2.4 for c in parts]
    return 0.2126 * linear[0] + 0.7152 * linear[1] + 0.0722 * linear[2]


def test_placeholder_text_is_clearly_lighter_than_typed_text():
    rule = re.search(r'\.cff-form \.form-control::placeholder\s*\{([^}]*)\}', CSS)
    assert rule is not None
    color = re.search(r'color:\s*(#[0-9a-fA-F]{6})', rule.group(1)).group(1)
    assert _luminance(color) > _luminance('#6c757d') + 0.1     # Bootstrap's own placeholder
    assert _luminance(color) > _luminance('#495057') + 0.25    # typed text
    assert 'opacity: 1' in rule.group(1)       # or Firefox lightens it a second time
    # The token field hides what is typed; its hint must stay readable
    assert '-webkit-text-security: none' in rule.group(1)


# ---- step two: the contributors ----------------------------------------------

def test_step_two_lists_the_people_and_carries_the_state(site):
    resp = site.client.post('/cff', data={'repo': 'o/r', 'emails': '1'})
    page = resp.get_data(as_text=True)
    state = state_from(page)
    assert resp.status_code == 200 and state is not None
    # Bots are set aside; people stay in GitHub's order
    assert [per['login'] for per in state['people']] == ['rob', 'mono', 'vee', 'evil']
    assert 'bot[bot]' in page and 'Skipped automatically' in page
    assert "name='use' value='rob' checked" in page      # a named contributor starts checked
    assert "name='use' value='mono'>" in page            # a nameless one does not
    assert 'GitHub requests left' in page and 'no token' in page


def test_step_two_asks_a_former_employee_for_an_affiliation(site):
    page, _ = site.step_two('o/r')
    assert "name='aff_vee'" in page and 'required' in page.split("name='aff_vee'")[1][:200]
    # A current employee gets no choice: the roster's affiliation is shown
    assert "name='aff_rob'" not in page
    assert 'Janelia Research Campus' in page.split("name='use' value='rob'")[1][:900]


def test_step_two_escapes_what_contributors_control(site):
    page, _ = site.step_two('o/r')
    assert '<script>alert`' not in page and EVIL_ESCAPED in page
    assert 'onerror=alert(2)' not in page.replace('&lt;img src=x onerror=alert(2)&gt;', '')
    assert '&lt;img src=x onerror=alert(2)&gt;' in page


def test_step_two_never_echoes_a_token(site):
    token = 'ghp_' + 'a' * 30
    page, _ = site.step_two('o/r', token=token)
    assert token not in page and 'github_pat' not in page
    assert 'your token' in page         # but it says whose allowance was used


def test_a_repository_with_no_contributors_is_not_blocked(site):
    page, state = site.step_two('o/empty')
    assert 'cff-use' in page and "!form.querySelector('.cff-use')" in page
    assert "name='use'" not in page
    # ... and the owner becomes the author
    assert yaml.safe_load(cff_from(site.build(state)))['authors'] == [{'name': 'o'}]


def test_step_two_warns_about_an_existing_file(site):
    page, _ = site.step_two('o/has')
    assert 'callout-warning' in page
    assert '1 thing to check before you build the file' in page
    assert 'already has a CITATION.cff' in page
    # The pick-an-author error waits, hidden, in the same style as the other messages
    assert ("<div id='cff_pick_error' style='display:none'><div class='callout callout-error'"
            in page)


def test_a_software_doi_that_is_not_registered_is_a_warning(site):
    page, _ = site.step_two('o/r', doi='10.5281/zenodo.9')
    assert 'not registered (yet)' in page


def test_a_doi_that_is_not_one_is_reported_and_escaped(site):
    assert 'is not a DOI' in site.step_two('o/r', doi='junk')[0]
    assert '<img src=x' not in site.step_two('o/r', doi='<img src=x onerror=alert(1)>')[0]


def test_github_failures_are_messages_with_the_form(site):
    site.rate_limited = True
    page = site.post('/cff', {'repo': 'o/r'})
    assert 'rate limit' in page.lower() and 'cff_form' in page
    site.rate_limited = False
    assert 'does not exist, or it is private' in site.post('/cff', {'repo': 'o/missing'})


def test_a_malformed_token_is_rejected_before_use(site):
    page = site.post('/cff', {'repo': 'o/r', 'token': 'bad token!'})
    assert 'does not look like a GitHub token' in page


def test_todays_date_can_be_asked_for_on_a_new_file_too(site, monkeypatch):
    # It was offered for an existing file only. Ticked, it wins over a typed date.
    monkeypatch.setattr(dis_cff, 'janelia_today', lambda: date(2026, 12, 4))
    assert site.step_two('o/r', today='1', released='2020-01-01')[1]['date'] == '2026-12-04'
    assert site.step_two('o/r', released='2020-01-01')[1]['date'] == '2020-01-01'
    assert site.step_two('o/r')[1]['date'] == '2026-11-24'       # the latest release's
    # ... as it always could be for an existing one
    text = box_of(site.update(repo='o/full', today='1'))
    assert yaml.safe_load(text)['date-released'] == '2026-12-04'


# ---- building the file -------------------------------------------------------

def test_build_applies_the_choices_made_on_step_two(site, state):
    page = site.build(state, ('use', 'rob'), ('use', 'vee'), aff_vee='none',
                      license='Apache-2.0', keywords='a, b', name_rob='Robert Svirskas',
                      orcid_rob='0000-0002-1825-0097', pos_rob='2', pos_vee='1')
    built = yaml.safe_load(cff_from(page))
    authors = built['authors']
    assert [auth.get('family-names') for auth in authors] == ['Scarlett', 'Svirskas']  # order
    assert authors[1]['orcid'] == 'https://orcid.org/0000-0002-1825-0097'    # the edited iD
    assert 'affiliation' not in authors[0]       # a former employee, "No affiliation" chosen
    assert built['license'] == 'Apache-2.0' and built['keywords'] == ['a', 'b']
    assert 'Download' in page and 'cffDownload' in page and 'Copy' in page
    assert 'excluded' in page and 'skipped (bot)' in page       # the contributor table


def test_build_goes_back_to_step_two_for_what_is_missing(site, state):
    page = site.build(state, ('use', 'vee'))
    assert 'Choose an affiliation for Virginia Scarlett' in page and 'cff_select_form' in page
    page = site.build(state, ('use', 'rob'), orcid_rob='garbage')
    assert 'is not an ORCID iD' in page and 'cff_select_form' in page


def test_build_adds_a_typed_author_at_the_end(site, state):
    page = site.build(state, ('use', 'rob'),
                      extra='Ann Example | 0000-0002-1825-0097 | Somewhere U\n')
    assert yaml.safe_load(cff_from(page))['authors'][-1]['family-names'] == 'Example'


def test_build_needs_an_author(site, state):
    assert 'Every contributor was unchecked' in site.build(state)


def test_build_escapes_what_contributors_control(site, state):
    page = site.build(state, ('use', 'evil'))
    assert cff_from(page) is not None
    assert '<script>alert`' not in page and EVIL_ESCAPED in page
    assert 'onerror=alert(2)' not in page.replace('&lt;img src=x onerror=alert(2)&gt;', '')


@pytest.mark.parametrize('damaged', ['{}', 'garbage', '[1,2]', '{"people": 1}'])
def test_a_damaged_state_is_a_message_not_a_crash(site, damaged):
    page = site.build(damaged)
    assert 'damaged' in page or 'start over' in page.lower()
    # ... shown above the forms, where it is seen
    assert "id='cff_form'" in page and page.index('damaged') < page.index("id='cff_form'")


def test_tampered_budget_fields_do_not_break_the_result(site, state):
    state.update(remaining='abc', limit={'x': 1}, expires={'date': '<i>', 'days': 'x'},
                 authenticated=True)
    assert cff_from(site.build(state, ('use', 'rob'))) is not None


@pytest.mark.parametrize('count', ['many', None, True, -5, 1.5, [1], {'a': 1}])
def test_a_tampered_commit_count_does_not_break_the_result(site, state, count):
    state['people'][0]['contributions'] = count
    page = site.build(state, ('use', 'rob'))
    assert cff_from(page) is not None and 'Traceback' not in page


# ---- AI tools are not authors ------------------------------------------------

def test_ai_tools_are_set_aside_and_named_as_such(site):
    page, state = site.step_two('o/ai')
    assert [per['login'] for per in state['people']] == ['rob']
    # By login, by a [bot] suffix, or by the name on the profile
    assert {bot['login'] for bot in state['bots'] if bot.get('ai')} == {
        'claude', 'CursorAgent', 'claude[bot]', 'named'}
    assert [bot['login'] for bot in state['bots'] if not bot.get('ai')] == ['dependabot[bot]']
    assert 'claude (AI tool)' in page and 'not listed as authors' in page
    assert "name='use' value='claude'" not in page and "name='use' value='named'" not in page
    built = site.build(state, ('use', 'rob'))
    text = cff_from(built)
    assert [auth.get('family-names') for auth in yaml.safe_load(text)['authors']] == ['Svirskas']
    assert 'laude' not in text and 'ursor' not in text
    assert 'skipped (AI tool)' in built and 'skipped (bot)' in built


def test_a_state_from_before_ai_tools_were_marked_still_builds(site):
    _, state = site.step_two('o/ai')
    state['bots'] = [{'login': 'x[bot]', 'contributions': 3}]
    built = site.build(state, ('use', 'rob'))
    assert cff_from(built) is not None and 'skipped (bot)' in built


@pytest.mark.parametrize('typed', ['GitHub Copilot', 'Claude Code | 0000-0002-1825-0097',
                                   'chatgpt'])
def test_an_ai_tool_cannot_be_typed_in_as_an_author(site, typed):
    _, state = site.step_two('o/ai')
    page = site.build(state, ('use', 'rob'), extra=typed)
    assert 'is an AI tool' in page and cff_from(page) is None


def test_a_person_whose_name_starts_like_a_tools_is_accepted(site):
    _, state = site.step_two('o/ai')
    assert cff_from(site.build(state, ('use', 'rob'), extra='Claudia Lee')) is not None


# ---- updating an existing file -----------------------------------------------

def test_update_sets_the_version_and_keeps_everything_else(site):
    page = site.update(content=OLD, version='2.0', released='2026-12-01')
    text = box_of(page)
    assert '# keep me' in text and yaml.safe_load(text)['version'] == '2.0'
    assert ('Set version = 2.0, date-released = 2026-12-01 in the text from the box. Nothing '
            'else in it was touched, and the result is valid CFF 1.2.0.') in page
    # Updating again starts from the result
    text = box_of(site.update(content=text, doi='10.5281/zenodo.9'))
    assert yaml.safe_load(text)['version'] == '2.0' and '10.5281/zenodo.9' in text


def test_update_reads_the_file_from_the_repository(site):
    page = site.update(repo='o/full', version='7.0')
    text = box_of(page)
    assert yaml.safe_load(text)['version'] == '7.0' and '# keep me' in text
    assert 'Set version = 7.0 in the file read from o/full.' in page
    assert site.file_requests == [(f'{dis_cff.RAW}/o/full/HEAD/CITATION.cff', None)]
    # With nothing to set, the repository's file is checked and shown as it is
    page = site.update(repo='o/full')
    assert box_of(page) == OLD and 'callout-success' in page
    assert ('The file read from o/full is valid CFF 1.2.0. No version, date or DOI was given, '
            'so nothing was changed: it is shown exactly as it is in the repository.') in page


def test_update_with_nothing_to_set_checks_the_file_and_returns_it(site):
    page = site.update(content=OLD)
    assert 'Nothing to update' not in page and box_of(page) == OLD
    assert ('The text from the box is valid CFF 1.2.0. No version, date or DOI was given, so '
            'nothing was changed.') in page
    assert 'read from' not in page


def test_update_keeps_hand_edits(site):
    page = site.update(content=EDITED)
    assert box_of(page) == EDITED
    assert 'is valid CFF 1.2.0' in page and 'Nothing else in it was touched' not in page
    # ... and applies a new version on top of them
    text = box_of(site.update(content=EDITED, version='4.0'))
    assert 'Extra Person' in text and yaml.safe_load(text)['version'] == '4.0'


def test_an_invalid_file_is_reported_with_the_text_kept(site):
    page = site.update(content='title: t\n')
    assert 'This CITATION.cff is not valid' in page and 'Missing required field' in page
    assert 'title: t' in page and "id='cff_form'" in page
    page = site.update(content=OLD + 'author: x\n')
    assert 'Unknown field' in page and 'did you mean' in page and 'author: x' in page


def test_a_failed_update_lists_each_problem(site):
    page = site.update(content=OLD + 'author: x\nextra: 1\n', version='9')
    assert "class='callout callout-error' role='alert'" in page
    assert 'nothing was changed. 2 problems to fix' in page
    assert page.count('<li>Unknown field') == 2
    assert page.index('callout-error') < page.index(FORM)


def test_a_mistyped_orcid_is_a_warning_not_a_refusal(site):
    page = site.update(content=MISTYPED_ORCID)
    assert 'is valid CFF 1.2.0' in page and 'fails its check digit' in page
    assert 'authors[0].orcid' in page
    assert 'Warning: The file is valid, with 1 thing to check' in page
    page = site.update(content=MISTYPED_ORCID, version='9')
    assert "class='callout callout-warning' role='status'" in page
    assert 'Warning: The file was updated, with 1 thing to check' in page
    assert 'callout-error' not in page


def test_a_one_line_error_is_a_callout_with_no_list(site):
    page = site.post('/cff')
    assert 'callout-error' in page
    assert "<span class='callout-label'>Error:</span> Enter a GitHub repository" in page
    assert '<ul>' not in page.split('callout-body')[1].split('</div>')[0]


def test_update_with_nothing_to_work_on_is_reported(site):
    # No box and no repository: there is nowhere for a file to come from
    page = site.update(version='1')
    assert 'Enter the repository whose CITATION.cff should be updated' in page
    assert box_of(page) is None
    page = site.update(repo='o/none', version='1')
    assert 'No CITATION.cff was found' in page and box_of(page) is None


def test_a_repository_file_that_fails_the_check_is_put_in_the_box(site):
    # o/has holds a file that is not valid CFF. It could not be seen before; now it
    # can be put right in its box and checked again.
    page = site.update(repo='o/has', version='1')
    assert 'not be valid' in page and 'Missing required' in page
    assert box_of(page) == 'cff-version: 1.2.0\n' and "id='cfftext'" not in page
    page = site.update(repo='o/has')
    assert 'This CITATION.cff is not valid' in page
    assert box_of(page) == 'cff-version: 1.2.0\n'


def test_update_refuses_files_that_would_be_costly_to_read(site):
    assert 'too large' in site.update(content='x' * 300000, version='1')
    assert 'aliases' in site.update(content='a: &x [1]\nb: *x\n', version='1')
    # A "billion laughs" file is refused without being expanded
    bomb = 'a: &a [x,x,x,x,x,x,x,x,x]\n' + ''.join(
        f"{chr(98 + i)}: &{chr(98 + i)} [{','.join(['*' + chr(97 + i)] * 9)}]\n"
        for i in range(8))
    assert 'aliases' in site.update(content=bomb, version='1')


def test_text_from_the_box_arrives_as_a_browser_posts_it(site):
    # A browser posts a text box with CRLF line ends. The tests above post LF, as no
    # browser does, so none of them saw what CRLF did: entries offered with no indent,
    # an updated file with both kinds of line end, a size limit met early.
    def as_posted(text):
        return text.replace('\n', '\r\n')
    page = site.update(content=as_posted(OLD), version='2.0')
    assert '\r' not in page and box_of(page) == OLD.replace("'1.0'", "'2.0'")
    assert box_of(site.update(content=as_posted(EDITED))) == EDITED
    # Entries for new contributors are indented like the file's own, and paste into it
    page = site.whonew(repo='o/team', content=as_posted(TEAM))
    snippet = html.unescape(re.search(r"<pre id='cffnew'[^>]*>(.*?)</pre>", page, re.S).group(1))
    assert snippet.startswith('  - family-names: Scarlett\n')
    assert dis_cff.problems(box_of(page) + snippet) == []
    # A file within the size limit as it is in the repository is within it when it
    # comes back from the box
    large = OLD + '# pad\n' * ((dis_cff.MAX_CFF_BYTES - len(OLD) - 600) // 6)
    assert len(large) < dis_cff.MAX_CFF_BYTES < len(as_posted(large))
    page = site.update(content=as_posted(large))
    assert 'too large' not in page and 'is valid CFF 1.2.0' in page
    # A file in the repository that was written with CRLF is read the same way
    site.files['o/team'] = as_posted(TEAM)
    page = site.whonew(repo='o/team')
    assert box_of(page) == TEAM and "'>  - family-names: Scarlett\n" in page


def test_update_output_is_escaped(site):
    page = site.update(content=OLD, version='<script>alert(1)</script>')
    assert '<script>alert(1)' not in page


@pytest.mark.parametrize('url', ['/cff_update', '/cff_update?fetch=1&repo=o/full',
                                 '/cff_token_status', '/cff_token_keep',
                                 '/cff_token_forget'])
def test_what_can_carry_a_token_is_post_only(site, url):
    assert site.client.get(url).status_code == 405


# ---- Reload from GitHub ------------------------------------------------------

def test_load_fills_the_box_and_changes_nothing(site):
    page = site.update(repo='o/full', fetch='1', version='7.0', released='2026-12-01',
                       content='text edited beyond repair')
    assert ('Loaded the CITATION.cff from o/full. Fill in any of the version, release date '
            'and DOI, or edit the text in the box, then click Update. This replaced the '
            'text that was in the box.') in page
    assert 'callout-success' in page
    assert box_of(page) == OLD
    assert "value='7.0'" in page and "value='2026-12-01'" in page    # what was typed stays
    assert 'Nothing else in it was touched' not in page       # nothing was set
    # Load then Update
    text = box_of(site.update(repo='o/full', content=box_of(page), version='7.0'))
    assert yaml.safe_load(text)['version'] == '7.0' and '# keep me' in text


def test_load_says_it_replaced_the_text_only_when_it_did(site):
    # It used to say so whenever the box held text, which on a file's page is always:
    # after an untouched box it read as if edits had been lost.
    lost = 'This replaced the text that was in the box.'
    first = site.update(repo='o/full', fetch='1')              # from the first page: no box yet
    assert 'Loaded the CITATION.cff from o/full' in first and lost not in first
    as_posted = box_of(first).replace('\n', '\r\n')            # the box, as a browser sends it
    assert lost not in site.update(repo='o/full', fetch='1', content=as_posted)
    # A check that only closed the file with a line end changed nothing worth a warning
    assert lost not in site.update(repo='o/full', fetch='1', content=OLD + '\n')
    assert lost in site.update(repo='o/full', fetch='1', content=as_posted + 'extra: 1\r\n')
    assert lost in site.update(repo='o/full', fetch='1', content=EDITED)


def test_enter_does_nothing_until_the_page_is_about_an_existing_file(site):
    # A form's first submit button is what Enter in a text box presses
    def first_button(page):
        found = re.search(r"<button type='submit'([^>]*)>([^<]*)</button>",
                          page[page.index(FORM):])
        return found.group(1), found.group(2)
    # The first page has a card for a new file and one for an existing file, and Enter
    # cannot know which is meant: it used to build a new file, at two GitHub requests
    # per contributor. A first button that is disabled makes Enter do nothing.
    for home in (site.get('/cff'), site.post('/cff', {'repo': 'o/missing'}),
                 site.update(repo='o/none')):
        attributes, label = first_button(home)
        assert label == '' and ' disabled ' in attributes and ' hidden ' in attributes
        assert 'formaction' not in attributes and 'name=' not in attributes
    # On an existing file's page, Enter updates it. It never reloads it.
    for page in (site.update(repo='o/full'), site.whonew(repo='o/team'),
                 site.update(repo='o/full', fetch='1', content=EDITED)):
        attributes, label = first_button(page)
        assert label == 'Update CITATION.cff' and "action='/cff_update'" in page
        assert "name='fetch'" not in attributes and "name='whonew'" not in attributes


def test_load_problems_are_reported_with_the_entries_kept(site):
    page = site.update(repo='', fetch='1', content=EDITED)
    assert 'Enter a repository to load' in page and box_of(page) == EDITED
    page = site.update(repo='o/none', fetch='1', version='9')
    assert 'No CITATION.cff was found in o/none' in page and "value='9'" in page
    assert 'is not a GitHub repository' in site.update(repo='not a repo', fetch='1')
    assert '<script>alert(1)' not in site.update(repo='<script>alert(1)</script>', fetch='1')


def test_load_accepts_a_pasted_browser_address(site):
    page = site.update(repo='https://github.com/o/full/tree/main?x=1', fetch='1')
    assert 'Loaded the CITATION.cff from o/full' in page


# ---- where messages appear ---------------------------------------------------

@pytest.mark.parametrize('form, notice', [
    ({'repo': 'o/none', 'fetch': '1'}, 'No CITATION.cff was found in o/none'),
    ({'repo': '', 'fetch': '1'}, 'Enter a repository to load'),
    ({'repo': 'not a repo', 'fetch': '1'}, 'is not a GitHub repository'),
    ({'repo': 'o/full', 'fetch': '1'}, 'Loaded the CITATION.cff from o/full'),
    ({'content': 'title: t\n'}, 'This CITATION.cff is not valid'),
    ({'version': '1'}, 'Enter the repository whose CITATION.cff should be updated'),
    ({'repo': 'o/team', 'whonew': '1', 'content': TEAM}, 'are not among the file&#x27;s authors'),
])
def test_an_update_message_sits_above_the_form(site, form, notice):
    # The page keeps its menu, and the message is where it is seen
    page = site.update(**form)
    assert page.index('[nav:Tools]') < page.index(notice) < page.index(FORM)
    # With no file to show, the page is the first one, introduction and all; with
    # one, it is about that file
    assert ('Builds a CITATION.cff from a GitHub' in page) == (box_of(page) is None)


def test_an_unreadable_file_stays_in_its_box(site):
    page = site.update(content='x: [', version='1')
    assert FORM in page and box_of(page) == 'x: [' and 'callout-error' in page


def test_the_first_page_never_has_a_box(site):
    # Building a new file takes no file: whatever is sent with the form is ignored
    page = site.post('/cff', {'repo': 'o/missing', 'content': EDITED})
    assert 'does not exist, or it is private' in page and box_of(page) is None
    assert 'Extra Person' not in page


@pytest.mark.parametrize('form, said', [
    ({'repo': ''}, 'Enter a GitHub repository'),
    ({'repo': 'not a repo'}, 'is not a GitHub repository'),
    ({'repo': 'o/missing'}, 'does not exist, or it is private'),
    ({'repo': 'o/r', 'token': 'bad token!'}, 'does not look like a GitHub token'),
    ({'repo': 'o/r', 'doi': 'junk'}, 'is not a DOI'),
])
def test_a_build_message_sits_above_the_forms(site, form, said):
    page = site.post('/cff', form)
    assert page.index(said) < page.index("id='cff_form'")


def test_a_warning_sits_above_the_author_list(site):
    page = site.post('/cff', {'repo': 'o/r', 'doi': '10.5281/zenodo.9'})
    assert page.index('not registered (yet)') < page.index("id='cff_select_form'")


def test_a_rate_limit_message_sits_above_the_forms(site):
    site.rate_limited = True
    page = site.post('/cff', {'repo': 'o/r'})
    assert page.lower().index('rate limit') < page.index("id='cff_form'")


# ---- the token line ----------------------------------------------------------

def token_status(site, **form):
    return site.client.post('/cff_token_status', data=form)


def test_token_status_reports_expiry_and_requests_left(site):
    resp = token_status(site, token='ghp_' + 'b' * 30)
    body = resp.get_json()
    assert body['valid'] is True and body['expires']['date'] == '2099-01-01'
    assert body['remaining'] == 4000
    assert resp.headers.get('Cache-Control') == 'no-store'


def test_token_status_refuses_a_malformed_token_before_anything_is_asked(site):
    body = token_status(site, token='bad token!', repo='o/priv').get_json()
    assert body == {'valid': False, 'message': body['message']}
    assert 'does not look like' in body['message']


def test_token_status_says_whether_the_token_can_read_the_repository(site):
    def access(token, repo):
        return token_status(site, token=token, repo=repo).get_json()
    body = access(USER_TOKEN, 'https://github.com/o/priv/tree/main?x=1')
    assert body['valid'] is True
    assert body['repo'] == {'name': 'o/priv', 'readable': True, 'private': True, 'note': ''}
    # A valid token that was not given the repository: GitHub will not show it
    assert access(OTHER_TOKEN, 'o/priv')['repo'] == {
        'name': 'o/priv', 'readable': False, 'private': False, 'note': ''}
    # One that sees the repository but lacks the Contents permission
    lacking = access(NOPERM_TOKEN, 'o/priv')['repo']
    assert lacking['readable'] is False and 'Contents (read)' in lacking['note']
    # Any valid token reads a public repository
    assert access(OTHER_TOKEN, 'o/r')['repo'] == {
        'name': 'o/r', 'readable': True, 'private': False, 'note': ''}
    assert access(USER_TOKEN, 'not a repo')['repo'] is None
    assert access(USER_TOKEN, '')['repo'] is None


def test_token_status_never_checks_a_repository_as_the_servers_token(site, monkeypatch):
    monkeypatch.setenv('GITHUB_TOKEN', SERVER_TOKEN)
    assert token_status(site, repo='o/priv').get_json().get('repo') is None


def test_token_status_ignores_a_hostile_repository_value(site):
    resp = token_status(site, token=USER_TOKEN, repo='<script>alert(1)</script>')
    assert resp.get_json()['repo'] is None
    assert resp.headers.get('Cache-Control') == 'no-store'


def test_the_one_token_field_has_its_two_lines_on_every_page_with_the_form(site):
    for page in (site.get('/cff'), site.update(repo='o/full', version='2.0'),
                 site.whonew(repo='o/team'), site.post('/cff', {'repo': 'o/missing'})):
        assert page.count("id='cff_token'") == 1
        assert page.count("id='cff_token_status'") == 1
        assert page.count("id='cff_token_repo'") == 1
        assert "repo: document.getElementById('repo')" not in page     # it is passed as a variable
        assert page.count('window.disCffTokenLine({tok: tok, repo: repo,') == 1
        assert page.count('window.disCffTokenLine = window.disCffTokenLine ||') == 1
        assert 'sent.repo = where' in page       # the repository goes with the token check


def test_nothing_is_redrawn_while_a_button_is_being_pressed(site):
    # Leaving the repository field to press Build used to start a check that moved
    # the button between mouse-down and mouse-up, and the browser dropped the click.
    home = site.get('/cff')
    assert "o.repo.addEventListener('change'" not in home
    assert "o.repo.addEventListener('input'" in home       # asked when typing pauses
    assert 'window.addEventListener(kind, release)' in home
    # Not only a button: after a token was typed, the first click on a checkbox or a
    # link below it was lost in the same way. A press anywhere holds the redraw, and
    # the lines take their height while the token is still being typed.
    for page in (home, site.update(repo='o/full')):
        assert 'document.addEventListener(kind, hold, true);' in page
        assert "button.addEventListener('pointerdown', hold)" not in page
        assert ("o.tok.addEventListener('input', function () {\n"
                "    if (o.tok.value.trim()) { reserve(true); }\n"
                "    else if (o.kept()) { check(false); }\n"
                "    else { clear(); }") in page


# ---- the token is a secret, but not a sign-in password -----------------------

def test_no_page_has_a_password_field(site):
    # A password-type field makes the browser's password manager take the form for
    # the DIS sign-in, whose user name is an ORCID iD, and fill that into the text
    # box above the token; it may also offer to save the token as the DIS password.
    pages = [site.get('/cff'), site.post('/cff', {'repo': 'o/r'}),
             site.post('/cff', {'repo': 'o/missing'}),
             site.update(content=OLD, version='2.0'), site.update(repo='o/full', fetch='1'),
             site.update(content='title: t\n')]
    for page in pages:
        assert "type='password'" not in page and 'type="password"' not in page


@pytest.mark.parametrize('form', [None, {'repo': 'o/full', 'version': '2.0'},
                                  {'repo': 'o/team', 'whonew': '1'}])
def test_the_token_field_is_hidden_text_that_nothing_keeps(site, form):
    page = site.get('/cff') if form is None else site.update(token=USER_TOKEN, **form)
    tag = re.search(r"<input[^>]*id='cff_token'[^>]*>", page).group(0)
    assert "type='text'" in tag and "name='token'" in tag
    assert '-webkit-text-security:disc' in tag
    assert "autocomplete='off'" in tag and "spellcheck='false'" in tag
    assert 'value=' not in tag          # the server never writes a token into a page
    assert 'data-1p-ignore' in tag and "data-lpignore='true'" in tag
    assert "data-bwignore='true'" in tag
    assert USER_TOKEN not in page


def test_a_browser_that_cannot_hide_the_text_gets_a_password_field(site):
    home = site.get('/cff')
    assert "CSS.supports('-webkit-text-security', 'disc')" in home
    assert "o.tok.type = 'password'" in home


def test_a_page_says_when_the_token_it_was_given_is_gone(site):
    # A token typed without Remember is not on the page that comes back, where the
    # buttons would go on without it: for a private repository they failed, and
    # nothing said why.
    gone = 'The token you entered was used once and was not kept.'
    for page in (site.update(repo='o/priv', token=USER_TOKEN),
                 site.update(repo='o/full', fetch='1', token=USER_TOKEN),
                 site.whonew(repo='o/team', token=USER_TOKEN),
                 site.update(repo='o/none', token=USER_TOKEN),         # the first page again
                 site.post('/cff', {'repo': 'o/missing', 'token': USER_TOKEN})):
        line = re.search(r"<div id='cff_token_status'[^>]*>([^<]*)</div>", page)
        assert line.group(1).startswith(gone) and 'color:goldenrod' in line.group(0)
        assert 'tick Remember' in line.group(1) and USER_TOKEN not in page
        # A token typed again is checked, and its check replaces the line
        assert '} else if (kept || tok.value) { line.check(false); }' in page
    for page in (site.get('/cff'), site.get('/cff?token=' + USER_TOKEN),
                 site.update(repo='o/full'), site.post('/cff', {'repo': 'o/missing'})):
        line = re.search(r"<div id='cff_token_status'[^>]*>([^<]*)</div>", page)
        assert line.group(1) == '' and 'goldenrod' not in line.group(0)


def test_no_page_keeps_a_token_in_the_browsers_storage(site):
    # A remembered token used to sit in the browser's storage just as it was typed:
    # any script on the site could read it, and it was filled in for whoever signed in
    # on that browser next. The page put it back in the field from there.
    for page in (site.get('/cff'), site.update(repo='o/full', token=USER_TOKEN)):
        script = page.split("id='cff_token'")[1]
        assert 'localStorage.setItem' not in page and 'sessionStorage' not in page
        assert 'tok.value = saved' not in script
        # One an earlier page left there is handed over to be remembered as tokens now
        # are (tests/test_cff_token_kept.py), and taken out
        assert "var OLD = 'dis_cff_github_token'" in script
        assert "post('/cff_token_keep', {token: legacy})" in script
        assert 'dropOld();     // remembered the new way' in script
        assert 'localStorage.removeItem(OLD)' in script


# ---- private repositories ----------------------------------------------------

def test_a_private_repository_needs_a_token_of_the_users_own(site):
    page = site.post('/cff', {'repo': 'o/priv'})
    assert ASK_OWN in page and "name='state'" not in page
    # No server token is configured, so none is mentioned
    assert 'server&#x27;s own token' not in page


def test_the_servers_token_does_not_open_a_private_repository(site, monkeypatch):
    # It can read the repository, but the person asking has not shown that they can
    monkeypatch.setenv('GITHUB_TOKEN', SERVER_TOKEN)
    page = site.post('/cff', {'repo': 'o/priv'})
    assert ASK_OWN in page and "name='state'" not in page and 'secret thing' not in page
    assert 'this server&#x27;s own token is never used for private repositories' in page
    assert not site.file_requests           # and its file was never asked for
    # Word for word what is said of a repository that does not exist, so the
    # refusal does not confirm that the private one does
    assert callouts(page) == callouts(site.post('/cff', {'repo': 'o/missing'}))


def test_a_public_repository_still_works_on_the_servers_token(site, monkeypatch):
    monkeypatch.setenv('GITHUB_TOKEN', SERVER_TOKEN)
    page = site.post('/cff', {'repo': 'o/r'})
    assert "name='state'" in page and 'the server&#x27;s token' in page
    # The existing-file check is anonymous: the server's token is not sent for it
    assert site.file_requests and all(auth is None for _, auth in site.file_requests)
    assert not site.sent_to(dis_cff.API)


def test_the_users_own_token_opens_a_private_repository(site, monkeypatch):
    monkeypatch.setenv('GITHUB_TOKEN', SERVER_TOKEN)     # configured, and not what is used
    page, state = site.step_two('o/priv', token=USER_TOKEN)
    assert state is not None and state['name'] == 'priv'
    assert any('This repository is private' in warning for warning in state['warnings'])
    assert any('already has a CITATION.cff' in warning for warning in state['warnings'])
    # The file is read as the user's token on api.github.com only
    assert site.sent_to(dis_cff.API) == [f'Bearer {USER_TOKEN}']
    assert site.sent_to(dis_cff.RAW) == []
    assert USER_TOKEN not in page and SERVER_TOKEN not in page and 'your token' in page
    built = site.build(state, ('use', 'rob'))
    assert 'repository-code: https://github.com/o/priv' in cff_from(built)
    assert 'This repository is private' in built


def test_a_token_that_cannot_read_a_private_repository_is_told_what_it_needs(site):
    page = site.post('/cff', {'repo': 'o/priv', 'token': OTHER_TOKEN})
    assert 'your token cannot read it' in page and 'Contents (read)' in page
    assert "name='state'" not in page
    # A fine-grained token that reaches the repository but lacks Contents
    page = site.post('/cff', {'repo': 'o/priv', 'token': NOPERM_TOKEN})
    assert 'needs the Contents (read) permission' in page and "name='state'" not in page


def test_load_reads_a_private_file_with_the_users_token(site):
    page = site.update(repo='o/priv', fetch='1', token=USER_TOKEN)
    assert 'Loaded the CITATION.cff from o/priv' in page and box_of(page) == PRIVATE_CFF
    # The token is not written back into the page, and goes to api.github.com only
    assert USER_TOKEN not in page
    assert re.search(r"<input[^>]*id='cff_token'[^>]*value=", page) is None
    assert site.sent_to(dis_cff.API) == [f'Bearer {USER_TOKEN}']
    assert site.sent_to(dis_cff.RAW) == []


def test_load_never_uses_the_servers_token(site, monkeypatch):
    page = site.update(repo='o/priv', fetch='1')
    assert 'No CITATION.cff was found in o/priv' in page
    assert 'enter a GitHub token of your own' in page
    monkeypatch.setenv('GITHUB_TOKEN', SERVER_TOKEN)
    site.file_requests.clear()
    page = site.update(repo='o/priv', fetch='1')
    assert 'No CITATION.cff was found in o/priv' in page
    assert all(auth is None for _, auth in site.file_requests)


@pytest.mark.parametrize('token, said, unsaid', [
    (OTHER_TOKEN, 'the token must be able to read it', None),
    (DEAD_TOKEN, 'GitHub rejected the token', 'No CITATION.cff'),
    (NOPERM_TOKEN, 'needs the Contents (read) permission', None),
    ('bad token!', 'does not look like a GitHub token', 'bad token!'),
])
def test_load_says_what_is_wrong_with_a_token(site, token, said, unsaid):
    page = site.update(repo='o/priv', fetch='1', token=token)
    assert said in page
    assert unsaid is None or unsaid not in page


def test_a_file_read_without_a_token_may_be_minutes_old_and_the_page_says_so(site):
    # raw.githubusercontent.com answers from a cache (Cache-Control: max-age=300): a
    # reload soon after a commit used to show the file as it was before, with no word.
    said = 'GitHub served this file from a cache that can be up to five minutes behind'
    for form in ({'fetch': '1'}, {}, {'version': '2.0'}, {'whonew': '1'}):
        site.file_requests.clear()
        page = site.update(repo='o/team', **form)
        assert box_of(page) is not None and said in page
        assert page.index('callout-body') < page.index(said) < page.index(FORM)
        assert site.file_requests == [(f'{dis_cff.RAW}/o/team/HEAD/CITATION.cff', None)]
    # With the user's token the file is read through the API, as it is at that moment.
    # The token goes to api.github.com and nowhere else.
    for form in ({'fetch': '1'}, {}, {'version': '2.0'}, {'whonew': '1'}):
        site.file_requests.clear()
        page = site.update(repo='o/team', token=USER_TOKEN, **form)
        assert box_of(page) is not None and said not in page
        assert site.file_requests == [(f'{dis_cff.API}/repos/o/team/contents/CITATION.cff',
                                       f'Bearer {USER_TOKEN}')]
    # A page whose text came from the box read nothing, so it says nothing of a cache
    assert said not in site.update(repo='o/team', content=TEAM)
    assert said not in site.update(repo='o/none')


def test_a_token_github_refuses_does_not_hide_a_public_file(site):
    # The API turns the token away; the file is public, so it is read without it
    page = site.update(repo='o/full', fetch='1', token=DEAD_TOKEN)
    assert 'Loaded the CITATION.cff from o/full' in page and box_of(page) == OLD
    assert 'served this file from a cache' in page
    assert site.sent_to(dis_cff.RAW) == [None]


@pytest.mark.parametrize('trouble', ['down', 503, 429])
def test_a_github_that_cannot_be_asked_is_not_a_repository_without_a_file(site, trouble):
    # "No CITATION.cff was found" sends someone to build a new file, whose result would
    # replace the one that is there after all.
    site.file_trouble = trouble
    for form in ({}, {'fetch': '1'}, {'whonew': '1'}, {'token': USER_TOKEN}):
        page = site.update(repo='o/full', **form)
        assert 'No CITATION.cff was found' not in page and box_of(page) is None
        assert ('GitHub could not be asked for the CITATION.cff of o/full just now: it did '
                'not answer, or answered with an error. Whether the repository has one is '
                'not known') in page
        assert 'callout-error' in page and USER_TOKEN not in page
    # A box that holds text is kept
    page = site.update(repo='o/full', fetch='1', content=EDITED)
    assert 'could not be asked' in page and box_of(page) == EDITED


def test_a_file_too_large_or_empty_is_said_to_be_that(site):
    site.files['o/full'] = 'x' * (dis_cff.MAX_CFF_BYTES + 1)
    page = site.update(repo='o/full')
    assert 'The CITATION.cff in o/full is larger than this page reads (200 KB)' in page
    assert 'No CITATION.cff was found' not in page and box_of(page) is None
    site.files['o/full'] = ' \n'
    page = site.update(repo='o/full', fetch='1')
    assert 'The CITATION.cff in o/full is empty' in page and box_of(page) is None
    # A repository with no file is still said to have none, with what to do if it is private
    page = site.update(repo='o/none')
    assert 'No CITATION.cff was found in o/none (on its default branch)' in page
    assert 'enter a GitHub token of your own' in page


def test_update_reads_a_private_file_with_the_users_token(site):
    page = site.update(repo='o/priv', version='2.0', token=USER_TOKEN)
    text = box_of(page)
    assert yaml.safe_load(text)['version'] == '2.0' and '# private note' in text
    assert USER_TOKEN not in page
    # ... and never with the server's
    assert 'No CITATION.cff was found in o/priv' in site.update(repo='o/priv', version='2.0')


def test_update_of_the_text_in_the_box_asks_github_for_nothing(site):
    page = site.update(repo='o/priv', content=PRIVATE_CFF, version='3.0', token=USER_TOKEN)
    assert yaml.safe_load(box_of(page))['version'] == '3.0'
    assert not site.file_requests


# ---- the DOI Zenodo holds for the repository ---------------------------------

def test_step_two_offers_the_doi_zenodo_holds(site):
    page, state = site.step_two('o/zen')
    # Zenodo is asked by the repository's numeric id, and the answer is carried
    assert site.zenodo_requests == [4242] and state['found_doi'] == ZENODO_FOUND
    box = re.search(r"<input[^>]*id='cff_found_doi'[^>]*>", page).group(0)
    assert "name='use_found_doi'" in box and "value='1'" in box and ' checked' in box
    assert "href='https://doi.org/10.5281/zenodo.1000'" in page
    assert 'it covers every version' in page
    assert 'the latest archived version is v1.2.3&lt;b&gt;' in page and 'v1.2.3<b>' not in page


def test_the_found_doi_is_written_only_while_its_box_is_checked(site):
    _, state = site.step_two('o/zen')
    checked = cff_from(site.build(state, ('use', 'rob'), use_found_doi='1'))
    assert yaml.safe_load(checked)['doi'] == '10.5281/zenodo.1000'
    assert 'doi' not in yaml.safe_load(cff_from(site.build(state, ('use', 'rob'))))


def test_a_typed_doi_means_zenodo_is_not_asked(site):
    page, state = site.step_two('o/zen', doi='10.5281/zenodo.9')
    assert not site.zenodo_requests and "id='cff_found_doi'" not in page
    built = cff_from(site.build(state, ('use', 'rob'), use_found_doi='1'))
    assert yaml.safe_load(built)['doi'] == '10.5281/zenodo.9'


def test_a_private_repository_is_never_looked_up_on_zenodo(site):
    page, state = site.step_two('o/priv', token=USER_TOKEN)
    assert state is not None and not site.zenodo_requests
    assert "id='cff_found_doi'" not in page


def test_nothing_is_offered_when_zenodo_holds_nothing(site):
    page, state = site.step_two('o/r')
    assert site.zenodo_requests == [None]       # o/r carries no id; nothing is found
    assert "id='cff_found_doi'" not in page and state['found_doi'] is None


def test_a_doi_for_one_version_only_is_described_as_that(site):
    site.zenodo[4242] = dict(ZENODO_FOUND, doi='10.5281/zenodo.1001', all_versions=False)
    assert 'it is the DOI of one version' in site.step_two('o/zen')[0]


@pytest.mark.parametrize('found', [
    {'doi': '10.1234/x"><script>alert(1)</script>'}, {'doi': 'javascript:alert(1)'},
    '10.5281/zenodo.5', ['10.5281/zenodo.5'], {'all_versions': True}])
def test_a_tampered_found_doi_is_not_written(site, found):
    _, state = site.step_two('o/zen')
    built = site.build(dict(state, found_doi=found), ('use', 'rob'), use_found_doi='1')
    assert 'doi' not in yaml.safe_load(cff_from(built)) and '<script>alert(1)' not in built


def test_a_state_from_before_these_fields_still_builds(site):
    _, state = site.step_two('o/zen')
    older = {key: val for key, val in state.items()
             if key not in ('found_doi', 'branch', 'has_cff')}
    built = site.build(older, ('use', 'rob'), use_found_doi='1')
    assert 'doi' not in yaml.safe_load(cff_from(built))
    # With no branch known there is nowhere to send the file: Copy and Download only
    assert github_button(built) is None and 'Copy' in built and 'Download' in built


# ---- the button that takes the file to GitHub --------------------------------

def test_a_new_file_gets_a_create_on_github_button(site):
    _, state = site.step_two('o/zen')
    built = site.build(state, ('use', 'rob'))
    label, href, tag = github_button(built)
    assert label == 'Create on GitHub'
    assert href.startswith('https://github.com/o/zen/new/main?filename=CITATION.cff&value=')
    assert unquote(href.split('&value=')[1]) == cff_from(built)     # exactly the file's text
    assert "target='_blank'" in tag and "rel='noopener noreferrer'" in tag
    # It copies the text as well, so pasting works whatever GitHub does with the link
    assert 'navigator.clipboard.writeText' in tag
    assert "<b>Create on GitHub</b> opens GitHub's new-file page" in built   # what it does


def test_an_existing_file_gets_an_edit_on_github_button(site):
    _, state = site.step_two('o/haz')
    assert state['has_cff'] is True and state['branch'] == 'dev/x y'
    label, href, tag = github_button(site.build(state, ('use', 'rob')))
    assert label == 'Edit on GitHub'
    assert href == 'https://github.com/o/haz/edit/dev/x%20y/CITATION.cff'  # branch encoded
    assert 'value=' not in tag.split('onclick')[0]    # GitHub cannot fill an existing file


def test_a_file_too_long_for_a_link_is_left_to_be_pasted(site):
    _, state = site.step_two('o/zen')
    built = site.build(dict(state, description='word ' * 2000), ('use', 'rob'))
    assert github_button(built)[1] == 'https://github.com/o/zen/new/main?filename=CITATION.cff'
    assert 'too long to send in a link' in built


def test_a_tampered_branch_is_encoded_not_injected(site):
    _, state = site.step_two('o/zen')
    built = site.build(dict(state, branch="\"'><script>alert(1)</script>"), ('use', 'rob'))
    assert '<script>alert(1)' not in built and github_button(built) is not None
    # With no branch, where a new file goes is not known
    assert github_button(site.build(dict(state, branch=''), ('use', 'rob'))) is None


def test_an_update_result_opens_the_file_on_github(site):
    label, href, _ = github_button(site.update(repo='o/full', version='5.0'))
    assert label == 'Open on GitHub'
    assert href == 'https://github.com/o/full/blob/HEAD/CITATION.cff'
    # Text with no repository beside it, or a value that is not one: no button
    page = site.update(content=OLD, version='5.0')
    assert box_of(page) is not None and github_button(page) is None
    page = site.update(content=OLD, version='5.0', repo='<script>alert(1)</script>')
    assert '<script>alert(1)' not in page and github_button(page) is None


# ---- contributors who are not among the file's authors -----------------------

def test_new_contributors_are_listed_against_the_file(site):
    page = site.whonew(repo='o/team', content=TEAM, version='3.0')
    # Counted against the people GitHub lists: the bot and the AI tool are left out
    assert 'callout-warning' in page
    assert ('3 of the 4 contributors GitHub lists for o/team are not among the file&#x27;s '
            'authors') in page
    # Rob Svirskas is in the file, so Robert Svirskas is not reported
    assert 'Robert Svirskas' not in page.split("id='cffnew'")[0].split('callout-warning')[1]
    assert '<li>mono, 5 commits: no name on GitHub, so no entry is offered</li>' in page
    assert 'Virginia Scarlett (vee), 2 commits' in page
    assert 'former Janelia employee: add their current affiliation, if any' in page
    assert '<script>alert`' not in page
    assert f'{EVIL_ESCAPED} (evil), 1 commit: not in DIS</li>' in page
    assert 'Copy entries' in page and 'GitHub requests left this hour' in page
    # Nothing is changed: the box and the fields stay as they were
    assert box_of(page) == TEAM and "value='3.0'" in page and "id='cfftext'" not in page


def test_new_contributors_come_with_entries_ready_to_paste(site):
    page = site.whonew(repo='o/team', content=TEAM)
    snippet = html.unescape(re.search(r"<pre id='cffnew'[^>]*>(.*?)</pre>", page, re.S).group(1))
    # Only the new people who have a name, indented like the file's own entries
    assert snippet.startswith('  - family-names: Scarlett\n    given-names: Virginia\n')
    assert 'Svirskas' not in snippet and 'mono' not in snippet
    # The roster's ORCID iD is carried; a former employee gets no affiliation
    assert '0000-0003-3333-4444' in snippet
    assert 'affiliation' not in snippet.split('- family-names: Evil')[0]
    # What a contributor controls is escaped in the entries too
    assert '<script>alert`' not in page and 'onerror=alert(2)' not in page.replace(
        '&lt;img src=x onerror=alert(2)&gt;', '')
    # Pasted at the end of the authors list, they make a valid file
    assert dis_cff.problems(TEAM + snippet) == []
    assert len(yaml.safe_load(TEAM + snippet)['authors']) == 3


def test_new_contributors_says_so_when_everyone_is_in_the_file(site):
    # By login, by an initial and by a full name
    everyone = TEAM + ('  - alias: mono\n    name: Mono Group\n'
                       '  - family-names: Scarlett\n    given-names: V.\n'
                       '  - family-names: Evil\n    given-names: "<script>alert`1`</script>"\n')
    page = site.whonew(repo='o/team', content=everyone)
    assert 'callout-success' in page and "id='cffnew'" not in page
    assert '<script>alert`' not in page          # the box shows the file, escaped
    assert ('GitHub lists 4 contributors for o/team, and all of them are already among the '
            'file&#x27;s authors') in page


def test_new_contributors_matches_an_author_by_orcid(site):
    renamed = TEAM.replace('given-names: Rob', 'given-names: Robert\n'
                           '    orcid: https://orcid.org/0000-0002-1111-2222')
    assert '3 of the 4 contributors' in site.whonew(repo='o/team', content=renamed)


def test_new_contributors_reads_the_file_from_the_repository(site):
    # From the first page there is no box: the file is read, and the box appears
    page = site.whonew(repo='o/team')
    assert 'Loaded the CITATION.cff from o/team. 3 of the 4 contributors' in page
    assert box_of(page) == TEAM
    # A box that was emptied is filled from the repository in the same way
    assert box_of(site.whonew(repo='o/team', content='  \n')) == TEAM
    # ... and says so when the repository has none
    page = site.whonew(repo='o/zen')
    assert 'No CITATION.cff was found in o/zen' in page and 'callout-error' in page


def test_new_contributors_reads_naturally_for_one_contributor(site):
    page = site.whonew(repo='o/zen', content='cff-version: 1.2.0\nmessage: m\ntitle: t\n'
                                             'authors:\n- name: Someone Else\n')
    assert ('The only contributor GitHub lists for o/zen is not among the file&#x27;s authors'
            in page)
    assert '<li>Robert Svirskas (rob), 9 commits' in page


def test_new_contributors_reports_what_it_cannot_work_with(site):
    page = site.whonew(content=TEAM)
    assert 'Enter the repository whose contributors should be compared with the file' in page
    assert box_of(page) == TEAM
    assert ('cannot be read, so its authors cannot be compared'
            in site.whonew(repo='o/team', content='authors: ['))
    assert 'does not exist, or it is private' in site.whonew(repo='o/missing', content=TEAM)
    assert 'too large' in site.whonew(repo='o/team', content='x' * 300000)
    page = site.whonew(repo='o/team', content=TEAM, token='bad token!')
    assert 'does not look like a GitHub token' in page and 'bad token!' not in page
    # A file with no authors list is readable: everyone with commits is new
    page = site.whonew(repo='o/team', content='cff-version: 1.2.0\nmessage: m\ntitle: t\n')
    assert '4 of the 4 contributors' in page


def test_new_contributors_keeps_the_box_when_github_is_rate_limited(site):
    site.rate_limited = True
    page = site.whonew(repo='o/team', content=TEAM)
    assert 'rate limit' in page.lower() and box_of(page) == TEAM
    # The file itself is not read through the API, so it is in the box even so
    page = site.whonew(repo='o/team')
    assert 'rate limit' in page.lower() and box_of(page) == TEAM


def test_new_contributors_keeps_the_servers_token_out_of_a_private_repository(site, monkeypatch):
    page = site.whonew(repo='o/priv', content=TEAM)
    assert ASK_OWN in page and "id='cffnew'" not in page
    monkeypatch.setenv('GITHUB_TOKEN', SERVER_TOKEN)
    page = site.whonew(repo='o/priv', content=TEAM)
    assert ASK_OWN in page and "id='cffnew'" not in page
    assert callouts(page) == callouts(site.whonew(repo='o/missing', content=TEAM))


def test_new_contributors_reads_a_private_repository_as_the_user(site):
    page = site.whonew(repo='o/priv', content=TEAM, token=USER_TOKEN)
    assert 'GitHub lists 1 contributor for o/priv, and all of them are already' in page
    assert USER_TOKEN not in page and 'your token' in page
