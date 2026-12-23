''' GitHub accounts: finding them (sync/bin/sync_github_accounts.py) and showing
    them under "Also on" on a person page (api/dis_responder.py).

    What these hold in place is mostly restraint. An account is put on a
    person's page only when the person linked it, or the evidence names exactly
    one person; a private repository is never read; nothing stored is removed
    because a service was down; and a login is checked before it becomes a link.

    The sync program is compiled from source into a fresh module for every
    test, as conftest.py does for update_dois. The page functions are extracted
    with ast, because importing dis_responder needs a database.
'''

import ast
import collections
import functools
import html
import re
import types
from pathlib import Path
from types import SimpleNamespace

import pytest

# pylint: disable=too-many-lines

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / 'sync' / 'bin' / 'sync_github_accounts.py'
PAGE = ROOT / 'api' / 'dis_responder.py'
PAGE_FUNCTIONS = {'_platform_logo_img', 'deposit_logos', 'github_login', 'github_repository',
                  'github_repository_named', 'person_profile', 'person_platform_logos',
                  '_creator_orcids', 'zenodo_orcid_search'}
PAGE_NAMES = {'PERSON_PLATFORMS', 'PLATFORM_LOGO_PX', 'PLATFORM_TIP_SEP', 'PLATFORM_LINK',
              'GITHUB_LOGIN', 'GITHUB_REPOSITORY', 'GITHUB_NOT_ACCOUNTS', 'PROFILE_SITES',
              'ORCID_RE', 'ORCID_IN_TEXT', 'ZENODO_ORCID_SEARCH'}


class QuietLogger:
    ''' Keeps what was logged instead of printing it. '''

    def __init__(self):
        self.messages = []

    def __getattr__(self, level):
        return lambda msg, *args: self.messages.append((level, str(msg)))


class FakeResponse:
    ''' As much of a requests response as github_get reads. '''

    def __init__(self, status=200, payload=None, headers=None, text=''):
        self.status_code = status
        self.payload = payload
        self.headers = headers or {}
        self.text = text

    def json(self):
        if isinstance(self.payload, Exception):
            raise self.payload
        return self.payload


class FakeSession:
    ''' Answers by path, for the API or for the website. A list is used up one
        answer per request, its last answer repeating; anything not listed is
        a 404.
    '''

    def __init__(self, answers=None):
        self.answers = answers or {}
        self.calls = []

    def get(self, url, params=None, timeout=None):                # pylint: disable=W0613
        path = re.sub(r'^https://(api\.)?github\.com', '', url)
        self.calls.append(path)
        answer = self.answers.get(path, FakeResponse(404))
        if isinstance(answer, list):
            answer = answer.pop(0) if len(answer) > 1 else answer[0]
        if isinstance(answer, Exception):
            raise answer
        return answer


class FakeRoster:
    ''' The orcid collection, as far as the program writes to it. '''

    def __init__(self, docs=None):
        self.docs = docs or []
        self.updates = []

    def find(self, _query, _proj=None):
        return [dict(doc) for doc in self.docs]

    def update_one(self, query, update):
        self.updates.append((query, update))


class FakeDois:
    ''' The dois collection: find by credited author, or every work that names
        a GitHub repository. A pattern for the DOI is honored too; any other
        condition is left to the code under test, which looks again at what
        it is given. Every query is kept.
    '''

    def __init__(self, docs, broken=False):
        self.docs = docs
        self.broken = broken
        self.queries = []

    def find(self, query, _proj=None):
        self.queries.append(query)
        if self.broken:
            raise RuntimeError("no database")
        eid = query.get('jrc_author')
        doi = (query.get('doi') or {}).get('$regex')
        return [doc for doc in self.docs
                if (not isinstance(eid, str) or eid in (doc.get('jrc_author') or []))
                and (not doi or re.search(doi, doc.get('doi') or ''))]


@pytest.fixture(name='gh')
def fixture_gh():
    ''' sync_github_accounts compiled fresh, with a quiet logger, sleeps
        recorded instead of waited out, and a GitHub that knows nothing.
    '''
    module = types.ModuleType('sync_github_accounts')
    module.__file__ = str(SCRIPT)
    exec(compile(SCRIPT.read_text(encoding='utf-8'), str(SCRIPT), 'exec'),  # pylint: disable=W0122
         module.__dict__)
    module.LOGGER = QuietLogger()
    module.sleeps = []
    module.time = SimpleNamespace(sleep=module.sleeps.append)     # pylint: disable=no-member
    module.GITHUB['session'] = FakeSession()                      # pylint: disable=no-member
    module.GITHUB['pages'] = FakeSession()                        # pylint: disable=no-member
    module.PAGE_PAUSE = 0                    # the wait between pages has a test of its own
    module.ARG = SimpleNamespace(WRITE=False, TEST=False, MANIFOLD='prod')
    module.CONFIG = {'orcid': {'base': 'https://pub.orcid.org/v3.0/'}}
    return module


@functools.lru_cache(maxsize=1)
def _page_segments():
    ''' The source of the page functions and constants under test. Parsed once:
        dis_responder.py is thirty thousand lines.
    '''
    source = PAGE.read_text(encoding='utf-8')
    segments = []
    for node in ast.parse(source).body:
        targets = [t.id for t in getattr(node, 'targets', []) if isinstance(t, ast.Name)]
        if getattr(node, 'name', None) in PAGE_FUNCTIONS or (targets and targets[0] in PAGE_NAMES):
            segments.append(ast.get_source_segment(source, node))
    return tuple(segments)


def _page(works=None, deposits=None, figshare=None, broken=False):
    ''' The page functions, wired to a fake collection.
        Keyword arguments:
          works: dois documents
          deposits: {employeeId: {platform: count}}, what platform_deposit_counts gives
          figshare: (by_email, by_orcid), what the figshare account list gives
          broken: the dois collection raises
    '''
    ns = {'re': re, 'escape': html.escape, 'ORCID': 'https://orcid.org/',
          'DB': {'dis': SimpleNamespace(dois=FakeDois(works or [], broken))},
          'platform_deposit_counts': lambda eids: {eid: (deposits or {}).get(eid, {})
                                                   for eid in eids},
          '_figshare_account_index': lambda: figshare or ({}, {})}
    for segment in _page_segments():
        exec(segment, ns)                                         # pylint: disable=W0122
    return ns


def _work(eids, *identifiers):
    return {'jrc_author': list(eids),
            'relatedIdentifiers': [{'relatedIdentifier': ident} for ident in identifiers]}


def _person(key, given, family, orcids=()):
    return {'key': key, 'given': list(given), 'family': list(family), 'orcids': list(orcids)}


# -----------------------------------------------------------------------------
# What an ORCID record links

@pytest.mark.parametrize('url, login', [
    ('https://github.com/octocat', 'octocat'),
    ('http://www.github.com/Octo-Cat/', 'Octo-Cat'),
    ('github.com/octocat', 'octocat'),
    ('https://github.com/octocat?tab=repositories', 'octocat'),
    ('  https://GitHub.com/octocat  ', 'octocat'),
])
def test_a_link_to_an_account_page_gives_its_login(gh, url, login):
    assert gh.profile_login(url) == login


@pytest.mark.parametrize('url', [
    'https://github.com/octocat/hello-world',          # a repository
    'https://octocat.github.io/',                      # a site, often the lab's
    'https://gist.github.com/octocat',
    'https://github.com/orgs/JaneliaSciComp',          # a page of the site
    'https://github.com/features',
    'https://github.com/',
    'https://notgithub.com/octocat',
    'https://github.com.example.org/octocat',
    'https://example.org/?next=https://github.com/octocat',
    'https://github.com/-octocat',
    '', None,
])
def test_other_links_give_no_login(gh, url):
    assert gh.profile_login(url) is None


def test_logins_are_read_from_websites_and_other_identifiers(gh):
    person = {
        'researcher-urls': {'researcher-url': [
            {'url-name': 'Lab', 'url': {'value': 'https://example.org/lab'}},
            {'url-name': 'GitHub', 'url': {'value': 'https://github.com/Octocat'}},
            {'url-name': 'again', 'url': {'value': 'https://github.com/octocat/'}},
            {'url-name': 'code', 'url': {'value': 'https://github.com/octocat/hello'}}]},
        'external-identifiers': {'external-identifier': [
            {'external-id-type': 'Scopus Author ID', 'external-id-value': '7004212771',
             'external-id-url': {'value': 'https://www.scopus.com/authid/x'}},
            {'external-id-type': 'GitHub', 'external-id-value': 'monalisa',
             'external-id-url': None}]}}
    assert gh.github_logins(person) == ['monalisa', 'Octocat']


@pytest.mark.parametrize('person', [None, {}, {'researcher-urls': None},
                                    {'researcher-urls': {'researcher-url': None}},
                                    {'external-identifiers': {'external-identifier': [None]}}])
def test_a_record_with_no_links_gives_no_logins(gh, person):
    assert gh.github_logins(person) == []


def test_an_identifier_that_is_not_githubs_is_not_read_as_a_login(gh):
    person = {'external-identifiers': {'external-identifier': [
        {'external-id-type': 'Loop profile', 'external-id-value': 'octocat'}]}}
    assert gh.github_logins(person) == []


# -----------------------------------------------------------------------------
# What a work names

@pytest.mark.parametrize('identifier, repo', [
    ('https://github.com/JaneliaSciComp/dis-utilities/tree/v1.0.2', 'JaneliaSciComp/dis-utilities'),
    ('https://github.com/saalfeldlab/paintera', 'saalfeldlab/paintera'),
    ('http://www.github.com/owner/repo.git', 'owner/repo'),
    ('git@github.com:owner/repo.git', 'owner/repo'),
    ('See https://github.com/owner/repo.', 'owner/repo'),
    ('https://github.com/owner/repo.js/releases', 'owner/repo.js'),
])
def test_a_related_identifier_names_a_repository(gh, identifier, repo):
    assert gh.repository_of(identifier) == repo


@pytest.mark.parametrize('identifier', [
    'https://gist.github.com/owner/0123abcd',
    'https://notgithub.com/owner/repo',
    'https://github.com/owner',
    'https://github.com/orgs/owner/repositories',
    'https://doi.org/10.5281/zenodo.1', '', None,
])
def test_other_identifiers_name_no_repository(gh, identifier):
    assert gh.repository_of(identifier) is None


def test_the_page_and_the_program_agree_on_what_a_repository_is(gh):
    ''' What a person page takes for a repository and what the program searches are
        worked out by two copies of one rule, in modules deployed apart.
    '''
    page = _page()
    assert page['GITHUB_REPOSITORY'].pattern == gh.REPOSITORY_URL.pattern
    assert page['GITHUB_REPOSITORY'].flags == gh.REPOSITORY_URL.flags
    assert page['GITHUB_NOT_ACCOUNTS'] == gh.NOT_ACCOUNTS
    for identifier in ('https://github.com/Owner/Repo/tree/v1', 'git@github.com:owner/repo.git',
                       'https://gist.github.com/owner/abc', 'https://github.com/orgs/x/y',
                       'https://github.com/owner/repo.', 'nothing'):
        ours = gh.repository_of(identifier)
        assert page['github_repository'](identifier) == (ours.lower() if ours else None)


# -----------------------------------------------------------------------------
# Who a contributor is

def test_an_orcid_id_is_read_from_a_github_profile(gh):
    accounts = [{'provider': 'twitter', 'url': 'https://twitter.com/octocat'},
                {'provider': 'orcid', 'url': 'https://orcid.org/0000-0002-1825-009x'}]
    assert gh.orcid_of(accounts) == '0000-0002-1825-009X'
    assert gh.orcid_of([{'provider': 'generic', 'url': 'https://orcid.org/0000-0002-1825-0097'}]) \
        == '0000-0002-1825-0097'
    assert gh.orcid_of([{'provider': 'generic', 'url': 'https://example.org/0000'}]) is None
    assert gh.orcid_of(None) is None
    assert gh.orcid_of(['not a dict']) is None


def _own_link(url, order='rel'):
    ''' One of a profile page's own links, as GitHub writes them. '''
    attrs = ['rel="nofollow me"', 'class="Link--primary wb-break-all"', f'href="{url}"']
    if order == 'href':
        attrs.reverse()
    return (f'<li itemprop="social" class="vcard-detail pt-1 "><svg class="octicon"></svg> '
            f'<a {" ".join(attrs)}>{url}</a></li>')


def _profile_page(*own, readme=''):
    return ('<html><body><ul class="vcard-details">' + ''.join(own) + '</ul>'
            f'<article class="markdown-body">{readme}</article></body></html>')


README_LINK = ('<p>Lab member: '
               '<a href="https://orcid.org/0000-0002-0000-0001" rel="nofollow">A</a></p>')
LINKEDIN = _own_link('https://www.linkedin.com/in/jdoe/')


def test_the_connected_orcid_id_is_read_from_the_profile_page(gh):
    ''' "Display your ORCID iD" in the GitHub profile settings. No API returns
        it; the page shows it among the profile's own links.
    '''
    page = _profile_page(_own_link('https://orcid.org/0000-0001-2345-678x'), LINKEDIN)
    assert gh.orcid_on_page(page) == '0000-0001-2345-678X'
    page = _profile_page(LINKEDIN, _own_link('https://orcid.org/0000-0001-2345-6789', 'href'))
    assert gh.orcid_on_page(page) == '0000-0001-2345-6789'


def test_an_orcid_id_in_the_profile_readme_is_not_the_account_holders(gh):
    assert gh.orcid_on_page(_profile_page(LINKEDIN, readme=README_LINK)) is None
    page = _profile_page(_own_link('https://orcid.org/0000-0001-2345-6789'), readme=README_LINK)
    assert gh.orcid_on_page(page) == '0000-0001-2345-6789'


def test_the_same_id_shown_twice_is_one_id_and_two_different_ids_are_none(gh):
    same = _profile_page(_own_link('https://orcid.org/0000-0001-2345-6789'),
                         _own_link('http://orcid.org/0000-0001-2345-6789/'))
    assert gh.orcid_on_page(same) == '0000-0001-2345-6789'
    two = _profile_page(_own_link('https://orcid.org/0000-0001-2345-6789'),
                        _own_link('https://orcid.org/0000-0002-0000-0001'))
    assert gh.orcid_on_page(two) is None


@pytest.mark.parametrize('page', [
    None, '', '<html></html>',
    _profile_page(_own_link('https://orcid.org/signin')),
    _profile_page(_own_link('https://example.org/orcid.org/0000-0001-2345-6789')),
    _profile_page(_own_link('https://notorcid.org/0000-0001-2345-6789')),
])
def test_a_page_that_shows_no_orcid_id(gh, page):
    assert gh.orcid_on_page(page) is None


def test_the_page_is_read_only_for_what_the_api_does_not_have(gh):
    gh.GITHUB['session'] = FakeSession({
        '/users/jdoe': FakeResponse(200, {'login': 'JDoe', 'name': 'Jane Doe'}),
        '/users/roe': FakeResponse(200, {'login': 'roe', 'name': None}),
        '/users/roe/social_accounts': FakeResponse(200, [
            {'provider': 'generic', 'url': 'https://orcid.org/0000-0000-0000-0002'}])})
    gh.GITHUB['pages'] = FakeSession({'/JDoe': FakeResponse(200, text=_profile_page(
        _own_link('https://orcid.org/0000-0001-2345-6789')))})
    profiles = {}
    names = gh.name_keys(['Jane'], ['Doe'])
    assert gh.contributor_profile('jdoe', profiles, names) == \
        {'login': 'JDoe', 'name': 'Jane Doe', 'orcid': '0000-0001-2345-6789'}
    assert gh.contributor_profile('roe', profiles, names)['orcid'] == '0000-0000-0000-0002'
    # Asked once each, and the page only for the account the API had no iD for.
    gh.contributor_profile('JDOE', profiles, names)
    assert gh.GITHUB['pages'].calls == ['/JDoe']
    assert gh.COUNT['profile_orcids'] == 2 and gh.COUNT['page_requests'] == 1


def test_the_page_is_read_only_for_a_name_that_is_somebodys_on_the_roster(gh):
    ''' The website serves an anonymous client a few pages at a time. Several
        hundred contributors, most of them strangers, are not worth one each.
    '''
    gh.GITHUB['session'] = FakeSession({
        '/users/jdoe': FakeResponse(200, {'login': 'jdoe', 'name': 'Jane Q. Doe'}),
        '/users/other': FakeResponse(200, {'login': 'other', 'name': 'Sam Other'}),
        '/users/nick': FakeResponse(200, {'login': 'nick', 'name': 'jd'}),
        '/users/blank': FakeResponse(200, {'login': 'blank', 'name': None})})
    names = gh.name_keys(['Jane', 'Janie'], ['Doe']) | gh.name_keys(['John'], ['Roe'])
    profiles = {}
    for login in ('jdoe', 'other', 'nick', 'blank', 'ghost'):
        assert gh.contributor_profile(login, profiles, names)['orcid'] is None
    assert gh.GITHUB['pages'].calls == ['/jdoe']
    # Her account has no page that says otherwise, which is an answer.
    assert gh.GITHUB['pages_down'] is None


def test_pages_are_asked_for_slowly(gh):
    gh.PAGE_PAUSE = 2.5
    gh.GITHUB['pages'] = FakeSession({'/a': FakeResponse(200, text='<p>')})
    assert gh.github_page('a') == '<p>'
    assert gh.github_page('nobody') is None
    assert gh.sleeps == [2.5, 2.5]


def test_pages_that_stop_coming_are_not_asked_for_again(gh):
    ''' The website promises no rate. A refusal that will not lift soon ends
        the reading of pages; the API goes on being read.
    '''
    gh.GITHUB['pages'] = FakeSession({'/a': FakeResponse(429, headers={'Retry-After': '3600'})})
    assert gh.github_page('a') is None
    assert gh.github_page('b') is None
    assert gh.GITHUB['pages'].calls == ['/a']
    assert gh.GITHUB['pages_down'] and gh.GITHUB['down'] is None
    assert not gh.sleeps


def test_a_refusal_that_names_no_wait_is_waited_out_twice(gh):
    gh.GITHUB['pages'] = FakeSession({'/a': FakeResponse(429)})
    assert gh.github_page('a') is None
    assert gh.sleeps == [gh.PAGE_BACKOFF, gh.PAGE_BACKOFF * 2]
    assert len(gh.GITHUB['pages'].calls) == gh.GITHUB_MAX_RETRIES and gh.GITHUB['pages_down']


def test_a_page_that_is_slow_to_come_is_waited_for(gh):
    gh.GITHUB['pages'] = FakeSession({'/a': [FakeResponse(429, headers={'Retry-After': '2'}),
                                             FakeResponse(503), FakeResponse(200, text='<p>')]})
    assert gh.github_page('a') == '<p>'
    assert gh.sleeps == [2, gh.GITHUB_BACKOFF * 2]
    assert gh.GITHUB['pages_down'] is None


def test_a_page_the_website_refuses_ends_the_reading_of_pages(gh):
    gh.GITHUB['pages'] = FakeSession({'/a': FakeResponse(403)})
    assert gh.github_page('a') is None
    assert gh.GITHUB['pages'].calls == ['/a'] and gh.GITHUB['pages_down']


@pytest.mark.parametrize('profile, givens, families', [
    ('Jane Doe', ['Jane'], ['Doe']),
    ('jane doe', ['Jane'], ['Doe']),
    ('Jane Q. Doe', ['Jane'], ['Doe']),
    ('Doe, Jane', ['Jane'], ['Doe']),
    ('José García', ['Jose'], ['Garcia']),
    ('Jean-Luc van der Berg', ['Jean-Luc'], ['van der Berg']),
    ('Janie Doe', ['Jane', 'Janie'], ['Doe']),           # a variant on file
    ('Jane Smith', ['Jane'], ['Doe', 'Smith']),
    ('Jane Marie Doe', ['Jane Marie'], ['Doe']),
])
def test_a_profile_name_that_is_the_persons(gh, profile, givens, families):
    assert gh.name_matches(profile, givens, families)


@pytest.mark.parametrize('profile, givens, families', [
    ('J. Doe', ['Jane'], ['Doe']),                        # an initial is not a name
    ('J Doe', ['J', 'Jane'], ['Doe']),                    # nor is one on file
    ('John Doe', ['Jane'], ['Doe']),
    ('Jane Doering', ['Jane'], ['Doe']),
    ('Jane Doe-Smith', ['Jane'], ['Doe']),
    ('Doe', ['Jane'], ['Doe']),
    ('janedoe', ['Jane'], ['Doe']),
    ('Doe Jane', ['Jane'], ['Doe']),
    ('', ['Jane'], ['Doe']), (None, ['Jane'], ['Doe']),
    ('Jane Doe', [], ['Doe']), ('Jane Doe', ['Jane'], []),
])
def test_a_profile_name_that_is_not(gh, profile, givens, families):
    assert not gh.name_matches(profile, givens, families)


def test_an_orcid_id_on_the_profile_beats_the_name(gh):
    ''' The iD is the person's own statement; it also reaches somebody the
        repository's works do not credit.
    '''
    credited = [_person('eid:1', ['Jane'], ['Doe'], ['0000-0000-0000-0001'])]
    by_orcid = {'0000-0000-0000-0001': 'eid:1', '0000-0000-0000-0002': 'eid:2'}
    profile = {'login': 'jd', 'name': 'Jane Doe', 'orcid': '0000-0000-0000-0002'}
    assert gh.match_contributor(profile, credited, by_orcid) == ('profile', 'eid:2')


def test_a_name_ties_a_contributor_to_one_credited_person(gh):
    credited = [_person('eid:1', ['Jane'], ['Doe']), _person('eid:2', ['John'], ['Roe'])]
    profile = {'login': 'jd', 'name': 'Jane Doe', 'orcid': None}
    assert gh.match_contributor(profile, credited, {}) == ('repository', 'eid:1')


def test_a_name_two_credited_people_share_ties_to_neither(gh):
    credited = [_person('eid:1', ['Jane'], ['Doe']), _person('eid:2', ['Jane'], ['Doe'])]
    profile = {'login': 'jd', 'name': 'Jane Doe', 'orcid': None}
    assert gh.match_contributor(profile, credited, {}) is None


def test_a_name_is_not_looked_for_outside_the_credited_people(gh):
    profile = {'login': 'jd', 'name': 'Jane Doe', 'orcid': None}
    assert gh.match_contributor(profile, [], {}) is None
    assert gh.match_contributor({'login': 'x', 'name': None, 'orcid': None},
                                [_person('eid:1', ['Jane'], ['Doe'])], {}) is None


def test_a_profile_with_somebody_elses_orcid_id_is_not_matched_by_name(gh):
    ''' The profile carries an iD the roster does not hold. A credited person
        whose iD we do hold is then somebody else of the same name; one whose
        iD we do not hold may still be the same person.
    '''
    profile = {'login': 'jd', 'name': 'Jane Doe', 'orcid': '0000-0000-0000-0009'}
    known = [_person('eid:1', ['Jane'], ['Doe'], ['0000-0000-0000-0001'])]
    assert gh.match_contributor(profile, known, {'0000-0000-0000-0001': 'eid:1'}) is None
    unknown = [_person('eid:1', ['Jane'], ['Doe'])]
    assert gh.match_contributor(profile, unknown, {}) == ('repository', 'eid:1')


# -----------------------------------------------------------------------------
# Which account is stored

def test_the_strongest_source_wins(gh):
    found = [('repository', 'guess', 'o/r'), ('orcid', 'own', None), ('profile', 'iD', 'o/r')]
    assert gh.choose(found) == (('orcid', 'own', None), [])
    assert gh.choose(found[::2]) == (('profile', 'iD', 'o/r'), [])
    assert gh.choose([]) == (None, [])


def test_two_accounts_from_the_strongest_source_are_left_undecided(gh):
    found = [('repository', 'one', 'o/r'), ('repository', 'Two', 'o/s'),
             ('repository', 'one', 'o/t')]
    assert gh.choose(found) == (None, ['one', 'Two'])
    # A stronger source that names one account settles it.
    assert gh.choose(found + [('orcid', 'Two', None)]) == (('orcid', 'Two', None), [])


def test_the_same_account_seen_twice_is_one_account(gh):
    found = [('repository', 'jd', 'z/late'), ('repository', 'JD', 'a/early')]
    assert gh.choose(found) == (('repository', 'JD', 'a/early'), [])


def test_an_account_two_people_would_get_goes_to_the_stronger_claim(gh):
    winners = {'eid:1': ('orcid', 'shared', None), 'eid:2': ('repository', 'Shared', 'o/r'),
               'eid:3': ('repository', 'other', 'o/r')}
    kept, shared = gh.settle(winners)
    assert kept == {'eid:1': ('orcid', 'shared', None), 'eid:3': ('repository', 'other', 'o/r')}
    assert shared == {'shared': ['eid:1', 'eid:2']}


def test_an_account_two_equal_claims_share_goes_to_nobody(gh):
    winners = {'eid:1': ('repository', 'shared', 'o/r'), 'eid:2': ('repository', 'shared', 'o/s')}
    kept, shared = gh.settle(winners)
    assert not kept
    assert shared == {'shared': ['eid:1', 'eid:2']}


EVERY = {'orcid', 'profile', 'repository'}


def test_a_new_account_is_set_with_the_day_it_was_found(gh):
    assert gh.plan(None, ('orcid', 'jd', None), EVERY, '2026-12-10') == \
        ('set', {'login': 'jd', 'source': 'orcid', 'found': '2026-12-10'})
    assert gh.plan({}, ('repository', 'jd', 'o/r'), EVERY, '2026-12-10') == \
        ('set', {'login': 'jd', 'source': 'repository', 'repository': 'o/r',
                 'found': '2026-12-10'})


def test_an_account_already_stored_is_left_alone(gh):
    stored = {'login': 'jd', 'source': 'repository', 'repository': 'o/r', 'found': '2026-01-01'}
    assert gh.plan(stored, ('repository', 'jd', 'o/r'), EVERY, '2026-12-10') == (None, None)


def test_a_better_source_for_the_same_account_keeps_its_found_date(gh):
    stored = {'login': 'jd', 'source': 'repository', 'repository': 'o/r', 'found': '2026-01-01'}
    assert gh.plan(stored, ('orcid', 'JD', None), EVERY, '2026-12-10') == \
        ('set', {'login': 'JD', 'source': 'orcid', 'found': '2026-01-01'})


def test_a_different_account_is_found_today(gh):
    stored = {'login': 'old', 'source': 'orcid', 'found': '2026-01-01'}
    assert gh.plan(stored, ('orcid', 'new', None), EVERY, '2026-12-10') == \
        ('set', {'login': 'new', 'source': 'orcid', 'found': '2026-12-10'})


@pytest.mark.parametrize('stored', [{'login': 'pinned', 'source': 'manual'},
                                    {'login': '', 'source': 'manual'}])
@pytest.mark.parametrize('winner', [None, ('orcid', 'other', None)])
def test_an_account_set_by_hand_is_never_touched(gh, stored, winner):
    assert gh.plan(stored, winner, EVERY, '2026-12-10') == (None, None)


def test_an_account_no_longer_found_is_removed_only_if_its_route_finished(gh):
    by_orcid = {'login': 'jd', 'source': 'orcid', 'found': '2026-01-01'}
    by_name = {'login': 'jd', 'source': 'repository', 'repository': 'o/r', 'found': '2026-01-01'}
    assert gh.plan(by_orcid, None, {'orcid'}, 'now') == ('unset', None)
    assert gh.plan(by_orcid, None, {'profile', 'repository'}, 'now') == (None, None)
    assert gh.plan(by_name, None, {'profile', 'repository'}, 'now') == ('unset', None)
    assert gh.plan(by_name, None, {'orcid'}, 'now') == (None, None)
    assert gh.plan(None, None, EVERY, 'now') == (None, None)


def test_a_weaker_answer_does_not_replace_a_stronger_one_that_could_not_be_asked(gh):
    ''' ORCID was down, and a repository shows a different account by name. '''
    stored = {'login': 'own', 'source': 'orcid', 'found': '2026-01-01'}
    winner = ('repository', 'guess', 'o/r')
    assert gh.plan(stored, winner, {'profile', 'repository'}, 'now') == (None, None)
    # ORCID answered, and no longer links an account: the name is what is left.
    assert gh.plan(stored, winner, EVERY, 'now')[0] == 'set'


def test_a_source_this_program_does_not_know_is_not_removed(gh):
    stored = {'login': 'jd', 'source': 'imported'}
    assert gh.plan(stored, None, EVERY, 'now') == (None, None)


def test_two_records_of_one_person_are_one_person(gh):
    assert gh.person_key({'_id': 'a', 'employeeId': 'J0001'}) == \
        gh.person_key({'_id': 'b', 'employeeId': 'J0001'})
    assert gh.person_key({'_id': 'a'}) != gh.person_key({'_id': 'b'})


# -----------------------------------------------------------------------------
# Asking GitHub

def test_github_has_nothing_at_a_path(gh):
    assert gh.github_get('/users/nobody') is None
    assert gh.GITHUB['down'] is None


def test_github_answers(gh):
    gh.GITHUB['session'] = FakeSession({'/users/jd': FakeResponse(200, {'login': 'jd'})})
    assert gh.github_get('/users/jd') == {'login': 'jd'}


def test_an_empty_repository_has_no_contributors(gh):
    gh.GITHUB['session'] = FakeSession({'/repos/o/r/contributors': FakeResponse(204)})
    assert gh.github_get('/repos/o/r/contributors') is None


def test_a_rate_limit_stops_the_asking(gh):
    limited = FakeResponse(403, headers={'X-RateLimit-Remaining': '0'})
    gh.GITHUB['session'] = FakeSession({'/users/a': limited})
    with pytest.raises(gh.GitHubDown):
        gh.github_get('/users/a')
    # Not one more request: the next answer is already known.
    with pytest.raises(gh.GitHubDown):
        gh.github_get('/users/b')
    assert gh.GITHUB['session'].calls == ['/users/a']
    assert not gh.sleeps


def test_a_refused_token_stops_the_asking(gh):
    gh.GITHUB['session'] = FakeSession({'/users/a': FakeResponse(401)})
    with pytest.raises(gh.GitHubDown):
        gh.github_get('/users/a')
    assert gh.GITHUB['down']


def test_a_short_slow_down_is_waited_out(gh):
    slow = FakeResponse(429, headers={'Retry-After': '3', 'X-RateLimit-Remaining': '40'})
    gh.GITHUB['session'] = FakeSession({'/users/a': [slow, FakeResponse(200, {'login': 'a'})]})
    assert gh.github_get('/users/a') == {'login': 'a'}
    assert gh.sleeps == [3]


def test_a_long_slow_down_is_not_waited_out(gh):
    slow = FakeResponse(403, headers={'Retry-After': '3600', 'X-RateLimit-Remaining': '40'})
    gh.GITHUB['session'] = FakeSession({'/users/a': slow})
    with pytest.raises(gh.GitHubDown):
        gh.github_get('/users/a')
    assert not gh.sleeps


def test_a_server_error_is_retried_and_then_given_up_on(gh):
    gh.GITHUB['session'] = FakeSession({'/users/a': [FakeResponse(502), FakeResponse(200, {})],
                                        '/users/b': FakeResponse(503)})
    assert gh.github_get('/users/a') == {}
    with pytest.raises(gh.GitHubDown):
        gh.github_get('/users/b')
    assert gh.GITHUB['session'].calls.count('/users/b') == gh.GITHUB_MAX_RETRIES


def test_a_refusal_about_one_item_is_nothing_there(gh):
    ''' A blocked repository, or a contributor list too long to serve: the same
        answer tomorrow, and no reason to stop the run.
    '''
    gh.GITHUB['session'] = FakeSession({
        '/repos/o/r/contributors': FakeResponse(403, text='too large')})
    assert gh.github_get('/repos/o/r/contributors') is None
    assert gh.GITHUB['down'] is None
    assert gh.COUNT['github_refused'] == 1


def test_the_token_is_never_logged(gh, monkeypatch):
    monkeypatch.setenv('GITHUB_TOKEN', 'ghp_secretsecretsecret')
    gh.JRC = SimpleNamespace(
        get_config=lambda name: SimpleNamespace(dis=SimpleNamespace(prod=SimpleNamespace(
            read=SimpleNamespace(name='dis', host='h', user='reader'),
            write=SimpleNamespace(name='dis', host='h', user='writer')))),
        connect_database=lambda dbo: dbo)
    gh.initialize_program()
    assert gh.GITHUB['session'].headers['Authorization'] == 'Bearer ghp_secretsecretsecret'
    assert not any('ghp_' in msg for _, msg in gh.LOGGER.messages)
    # The token is for the API. The website's public pages are read without it.
    assert 'Authorization' not in gh.GITHUB['pages'].headers


# -----------------------------------------------------------------------------
# The two routes

def _roster(gh, *records):
    gh.DB['dis'] = SimpleNamespace(orcid=FakeRoster(list(records)), dois=FakeDois([]))
    return gh.load_roster()


def test_an_account_linked_from_an_orcid_record_is_a_candidate(gh):
    people = _roster(gh, {'_id': 1, 'given': ['Jane'], 'family': ['Doe'], 'employeeId': 'J1',
                          'orcid': '0000-0000-0000-0001'})
    gh.orcid_get = lambda url: {'researcher-urls': {'researcher-url': [
        {'url': {'value': 'https://github.com/janedoe'}},
        {'url': {'value': 'https://github.com/doelab'}},
        {'url': {'value': 'https://github.com/gone'}}]}}
    gh.GITHUB['session'] = FakeSession({
        '/users/janedoe': FakeResponse(200, {'login': 'JaneDoe', 'type': 'User'}),
        '/users/doelab': FakeResponse(200, {'login': 'doelab', 'type': 'Organization'})})
    candidates = collections.defaultdict(list)
    conclusive = {key: {'orcid'} for key in people}
    gh.orcid_route(people, candidates, conclusive)
    # The lab's organization and the account that no longer exists are not theirs.
    assert dict(candidates) == {'eid:J1': [('orcid', 'JaneDoe', None)]}
    assert conclusive == {'eid:J1': {'orcid'}}
    assert gh.COUNT['orcid_link_not_person'] == 1 and gh.COUNT['orcid_link_gone'] == 1


def test_an_orcid_record_that_cannot_be_read_settles_nothing(gh):
    people = _roster(gh, {'_id': 1, 'given': ['Jane'], 'family': ['Doe'], 'employeeId': 'J1',
                          'orcid': '0000-0000-0000-0001'})
    gh.orcid_get = lambda url: None
    candidates = collections.defaultdict(list)
    conclusive = {key: {'orcid'} for key in people}
    gh.orcid_route(people, candidates, conclusive)
    assert not candidates and conclusive == {'eid:J1': set()}


def test_a_link_github_cannot_confirm_settles_nothing(gh):
    people = _roster(gh, {'_id': 1, 'given': ['Jane'], 'family': ['Doe'], 'employeeId': 'J1',
                          'orcid': '0000-0000-0000-0001'})
    gh.orcid_get = lambda url: {'researcher-urls': {'researcher-url': [
        {'url': {'value': 'https://github.com/janedoe'}}]}}
    gh.GITHUB['down'] = 'rate limit reached'
    candidates = collections.defaultdict(list)
    conclusive = {key: {'orcid'} for key in people}
    gh.orcid_route(people, candidates, conclusive)
    assert not candidates and conclusive == {'eid:J1': set()}


def _repository_setup(gh, private=False):
    people = _roster(gh,
                     {'_id': 1, 'given': ['Jane'], 'family': ['Doe'], 'employeeId': 'J1'},
                     {'_id': 2, 'given': ['John'], 'family': ['Roe'], 'employeeId': 'J2',
                      'orcid': '0000-0000-0000-0002'})
    gh.DB['dis'].dois = FakeDois([
        _work(['J1'], 'https://github.com/Lab/Tool/tree/v1.0', 'https://doi.org/10.1/x'),
        _work(['J1'], 'https://github.com/lab/tool/tree/v1.1')])
    gh.GITHUB['session'] = FakeSession({
        '/repos/Lab/Tool': FakeResponse(200, {'full_name': 'lab/tool', 'private': private}),
        '/repos/lab/tool/contributors': FakeResponse(200, [
            {'login': 'jdoe', 'type': 'User'}, {'login': 'roe', 'type': 'User'},
            {'login': 'stranger', 'type': 'User'}, {'login': 'dependabot[bot]', 'type': 'Bot'}]),
        '/users/jdoe': FakeResponse(200, {'login': 'jdoe', 'name': 'Jane Doe'}),
        '/users/roe': FakeResponse(200, {'login': 'roe', 'name': None}),
        '/users/roe/social_accounts': FakeResponse(200, [
            {'provider': 'orcid', 'url': 'https://orcid.org/0000-0000-0000-0002'}]),
        '/users/stranger': FakeResponse(200, {'login': 'stranger', 'name': 'John Roe'})})
    return people


def test_releases_of_one_repository_are_one_repository(gh):
    _repository_setup(gh)
    repos = gh.works_by_repository()
    assert list(repos) == ['lab/tool']
    assert repos['lab/tool']['eids'] == {'J1'} and repos['lab/tool']['works'] == 2


def test_contributors_are_tied_to_people(gh):
    people = _repository_setup(gh)
    candidates = collections.defaultdict(list)
    assert gh.repository_route(people, candidates) is True
    # Jane by name, among the people the works credit. John by the iD on his
    # profile, though no work credits him. The stranger called John Roe is not
    # John: the works do not credit a John Roe.
    assert dict(candidates) == {'eid:J1': [('repository', 'jdoe', 'lab/tool')],
                                'eid:J2': [('profile', 'roe', 'lab/tool')]}
    assert '/users/dependabot[bot]' not in gh.GITHUB['session'].calls


def test_a_private_repository_is_not_read(gh):
    people = _repository_setup(gh, private=True)
    candidates = collections.defaultdict(list)
    assert gh.repository_route(people, candidates) is True
    assert not candidates
    assert gh.GITHUB['session'].calls == ['/repos/Lab/Tool']
    assert not gh.GITHUB['pages'].calls
    assert gh.COUNT['repositories_private'] == 1


def test_a_repository_whose_visibility_is_not_stated_is_not_read(gh):
    people = _repository_setup(gh)
    gh.GITHUB['session'].answers['/repos/Lab/Tool'] = FakeResponse(200, {'full_name': 'lab/tool'})
    assert gh.repository_route(people, collections.defaultdict(list)) is True
    assert gh.GITHUB['session'].calls == ['/repos/Lab/Tool']


def test_a_run_github_cut_short_is_not_complete(gh):
    people = _repository_setup(gh)
    gh.GITHUB['session'].answers['/users/roe'] = FakeResponse(
        403, headers={'X-RateLimit-Remaining': '0'})
    candidates = collections.defaultdict(list)
    assert gh.repository_route(people, candidates) is False
    # What was found before the limit still stands.
    assert dict(candidates) == {'eid:J1': [('repository', 'jdoe', 'lab/tool')]}


def test_a_connected_orcid_id_makes_a_name_match_a_certainty(gh):
    ''' The case that prompted reading the page: an account found by its name
        whose holder had connected their ORCID iD to it all along.
    '''
    people = _repository_setup(gh)
    people['eid:J1']['orcids'].append('0000-0000-0000-0001')
    gh.GITHUB['pages'] = FakeSession({'/jdoe': FakeResponse(200, text=_profile_page(
        _own_link('https://orcid.org/0000-0000-0000-0001'), LINKEDIN))})
    candidates = collections.defaultdict(list)
    assert gh.repository_route(people, candidates) is True
    assert candidates['eid:J1'] == [('profile', 'jdoe', 'lab/tool')]
    # John's iD came from the API, so his page was not asked for. The stranger
    # has John's name, so theirs was.
    assert gh.GITHUB['pages'].calls == ['/jdoe', '/stranger']


def test_a_connected_orcid_id_ties_somebody_no_work_credits(gh):
    ''' No work credits John, so his name alone ties him to nothing. The iD on
        the page of the account that bears his name does.
    '''
    people = _repository_setup(gh)
    del gh.GITHUB['session'].answers['/users/roe/social_accounts']
    gh.GITHUB['pages'] = FakeSession({'/stranger': FakeResponse(200, text=_profile_page(
        _own_link('https://orcid.org/0000-0000-0000-0002')))})
    candidates = collections.defaultdict(list)
    assert gh.repository_route(people, candidates) is True
    assert candidates['eid:J2'] == [('profile', 'stranger', 'lab/tool')]


def test_a_connected_orcid_id_that_is_somebody_elses_stops_a_name_match(gh):
    ''' The stranger is called Jane Doe too, but shows an iD that is not hers. '''
    people = _repository_setup(gh)
    people['eid:J1']['orcids'].append('0000-0000-0000-0001')
    gh.GITHUB['pages'] = FakeSession({'/jdoe': FakeResponse(200, text=_profile_page(
        _own_link('https://orcid.org/0000-0000-0000-0009')))})
    candidates = collections.defaultdict(list)
    gh.repository_route(people, candidates)
    assert 'eid:J1' not in candidates


def test_a_run_whose_pages_stopped_coming_is_not_complete(gh):
    ''' An unread page may have shown an iD. The accounts found stand, by name
        where that is all there is, and nothing is removed on such a run.
    '''
    people = _repository_setup(gh)
    gh.GITHUB['pages'] = FakeSession({'/jdoe': FakeResponse(429, headers={'Retry-After': '900'})})
    candidates = collections.defaultdict(list)
    assert gh.repository_route(people, candidates) is False
    assert dict(candidates) == {'eid:J1': [('repository', 'jdoe', 'lab/tool')],
                                'eid:J2': [('profile', 'roe', 'lab/tool')]}
    assert gh.GITHUB['pages'].calls == ['/jdoe']
    # An account stored from an iD on the profile is not downgraded to a name
    # match by a run that could not read the page.
    stored = {'login': 'jdoe', 'source': 'profile', 'repository': 'lab/tool',
              'found': '2026-12-10'}
    assert gh.plan(stored, ('repository', 'jdoe', 'lab/tool'), {'orcid'}, 'now') == (None, None)


# -----------------------------------------------------------------------------
# From findings to writes

def test_both_records_of_one_person_get_the_account(gh):
    people = _roster(gh,
                     {'_id': 1, 'given': ['Jane'], 'family': ['Doe'], 'employeeId': 'J1',
                      'orcid': '0000-0000-0000-0001'},
                     {'_id': 2, 'given': ['Jane'], 'family': ['Doe'], 'employeeId': 'J1',
                      'orcid': '0000-0000-0000-0003'})
    todo = gh.decide(people, {'eid:J1': [('orcid', 'jdoe', None)]}, {'eid:J1': set(EVERY)})
    assert [(rec['_id'], action, doc['login']) for rec, action, doc in todo] == \
        [(1, 'set', 'jdoe'), (2, 'set', 'jdoe')]
    assert gh.COUNT['added'] == 2 and gh.COUNT['found'] == 1


def test_a_person_the_evidence_disagrees_about_keeps_what_is_stored(gh):
    people = _roster(gh, {'_id': 1, 'given': ['Jane'], 'family': ['Doe'], 'employeeId': 'J1',
                          'github': {'login': 'jdoe', 'source': 'repository',
                                     'repository': 'o/r', 'found': '2026-01-01'}})
    found = {'eid:J1': [('repository', 'jdoe', 'o/r'), ('repository', 'jane-d', 'o/s')]}
    assert gh.decide(people, found, {'eid:J1': set(EVERY)}) == []
    assert gh.RIVALS == [{'name': 'Jane Doe', 'userId': None, 'logins': ['jane-d', 'jdoe']}]


def test_pinning_one_of_two_accounts_settles_the_person(gh):
    ''' Otherwise every run reports somebody a person has already decided. '''
    pin = {'login': 'jane-d', 'source': 'manual', 'found': '2026-12-11'}
    people = _roster(gh, {'_id': 1, 'given': ['Jane'], 'family': ['Doe'], 'employeeId': 'J1',
                          'github': dict(pin)})
    found = {'eid:J1': [('repository', 'jdoe', 'o/r'), ('repository', 'jane-d', 'o/s')]}
    assert gh.decide(people, found, {'eid:J1': set(EVERY)}) == []
    assert not gh.RIVALS and not gh.CHANGES
    assert gh.COUNT['manual'] == 1 and gh.COUNT['found'] == 0
    assert people['eid:J1']['records'][0]['github'] == pin


def test_an_account_kept_off_a_page_by_hand_is_not_found_again(gh):
    people = _roster(gh, {'_id': 1, 'given': ['Jane'], 'family': ['Doe'], 'employeeId': 'J1',
                          'github': {'login': '', 'source': 'manual'}})
    found = {'eid:J1': [('orcid', 'jdoe', None)]}
    assert gh.decide(people, found, {'eid:J1': set(EVERY)}) == []
    assert gh.COUNT['manual'] == 1 and gh.COUNT['found'] == 0


def test_an_account_claimed_for_two_people_is_given_to_neither(gh):
    people = _roster(gh, {'_id': 1, 'given': ['Jane'], 'family': ['Doe'], 'employeeId': 'J1'},
                     {'_id': 2, 'given': ['Jane'], 'family': ['Doe'], 'employeeId': 'J2'})
    found = {'eid:J1': [('repository', 'jdoe', 'o/r')], 'eid:J2': [('repository', 'jdoe', 'o/s')]}
    assert gh.decide(people, found, {key: set(EVERY) for key in people}) == []
    assert gh.SHARED == [{'login': 'jdoe', 'names': ['Jane Doe', 'Jane Doe'], 'kept': None}]
    assert gh.COUNT['found'] == 0


def test_an_account_that_is_gone_is_removed_when_the_run_was_complete(gh):
    people = _roster(gh, {'_id': 1, 'given': ['Jane'], 'family': ['Doe'], 'employeeId': 'J1',
                          'github': {'login': 'jdoe', 'source': 'repository',
                                     'repository': 'o/r', 'found': '2026-01-01'}})
    assert gh.decide(people, {}, {'eid:J1': {'orcid'}}) == []
    todo = gh.decide(people, {}, {'eid:J1': set(EVERY)})
    assert [(rec['_id'], action, doc) for rec, action, doc in todo] == [(1, 'unset', None)]
    assert gh.CHANGES[-1]['change'] == 'removed' and gh.CHANGES[-1]['was'] == 'jdoe'


def _reported(gh, capsys, winner):
    ''' The report line for Jane, whose record holds jdoe by a name match. '''
    people = _roster(gh, {'_id': 1, 'given': ['Jane'], 'family': ['Doe'], 'employeeId': 'J1',
                          'github': {'login': 'jdoe', 'source': 'repository',
                                     'repository': 'o/r', 'found': '2026-01-01'}})
    todo = gh.decide(people, {'eid:J1': [winner]}, {'eid:J1': set(EVERY)})
    gh.ARG = SimpleNamespace(WRITE=False, TEST=False, MANIFOLD='prod')
    gh.postprocessing(True)
    line = [row for row in capsys.readouterr().out.splitlines() if 'Jane Doe' in row]
    return todo, line[0]


def test_a_better_source_for_the_same_account_says_what_it_was(gh, capsys):
    ''' "jdoe (was jdoe)" reads as no change at all. '''
    todo, line = _reported(gh, capsys, ('profile', 'jdoe', 'o/r'))
    assert todo[0][2] == {'login': 'jdoe', 'source': 'profile', 'repository': 'o/r',
                          'found': '2026-01-01'}
    assert line == ('changed  Jane Doe: jdoe - their ORCID iD is on the GitHub profile (o/r); '
                    'was: name matches a contributor (o/r)')


def test_a_different_account_names_the_one_it_replaces(gh, capsys):
    _, line = _reported(gh, capsys, ('profile', 'jane-d', 'o/s'))
    assert line == ('changed  Jane Doe: jane-d (was jdoe) - '
                    'their ORCID iD is on the GitHub profile (o/s)')


def test_changes_are_written_as_one_field(gh):
    roster = FakeRoster()
    gh.DB['dis'] = SimpleNamespace(orcid=roster)
    doc = {'login': 'jdoe', 'source': 'orcid', 'found': '2026-12-10'}
    gh.write_changes([({'_id': 1}, 'set', doc), ({'_id': 2}, 'unset', None)])
    assert roster.updates == [({'_id': 1}, {'$set': {'github': doc}}),
                              ({'_id': 2}, {'$unset': {'github': ''}})]


def _run(gh, write):
    ''' A whole run with one person and one account to add. '''
    roster = FakeRoster([{'_id': 1, 'given': ['Jane'], 'family': ['Doe'], 'employeeId': 'J1',
                          'orcid': '0000-0000-0000-0001'}])
    gh.DB['dis'] = SimpleNamespace(orcid=roster, dois=FakeDois([]))
    gh.ARG = SimpleNamespace(WRITE=write, TEST=False, MANIFOLD='prod')
    gh.orcid_get = lambda url: {'researcher-urls': {'researcher-url': [
        {'url': {'value': 'https://github.com/jdoe'}}]}}
    gh.GITHUB['session'] = FakeSession({
        '/users/jdoe': FakeResponse(200, {'login': 'jdoe', 'type': 'User'})})
    sent = []
    gh.generate_email = sent.append
    gh.sync_github_accounts()
    return roster, sent


def test_a_dry_run_writes_nothing_and_sends_nothing(gh, capsys):
    roster, sent = _run(gh, write=False)
    assert not roster.updates and not sent
    out = capsys.readouterr().out
    assert 'added    Jane Doe: jdoe' in out and 'Dry run: nothing was written' in out


def test_a_write_run_writes_and_reports(gh, capsys):
    roster, sent = _run(gh, write=True)
    assert [update for _, update in roster.updates] == \
        [{'$set': {'github': {'login': 'jdoe', 'source': 'orcid',
                              'found': roster.updates[0][1]['$set']['github']['found']}}}]
    assert re.fullmatch(r'\d{4}-\d{2}-\d{2}', roster.updates[0][1]['$set']['github']['found'])
    assert len(sent) == 1
    assert 'Dry run' not in capsys.readouterr().out


@pytest.mark.parametrize('write, account', [(False, 'reader'), (True, 'writer')])
def test_a_dry_run_connects_with_the_read_only_account(gh, monkeypatch, write, account):
    monkeypatch.setenv('GITHUB_TOKEN', 'ghp_test')
    gh.ARG = SimpleNamespace(WRITE=write, TEST=False, MANIFOLD='prod')
    gh.JRC = SimpleNamespace(
        get_config=lambda name: SimpleNamespace(dis=SimpleNamespace(prod=SimpleNamespace(
            read=SimpleNamespace(name='dis', host='h', user='reader'),
            write=SimpleNamespace(name='dis', host='h', user='writer')))),
        connect_database=lambda dbo: dbo)
    gh.initialize_program()
    assert gh.DB['dis'].user == account


def test_a_run_without_a_token_stops_before_anything_is_read(gh, monkeypatch):
    monkeypatch.delenv('GITHUB_TOKEN', raising=False)
    gh.JRC = SimpleNamespace(get_config=lambda name: pytest.fail("read the configuration"))
    with pytest.raises(SystemExit):
        gh.initialize_program()


# -----------------------------------------------------------------------------
# The person page

@pytest.mark.parametrize('record, expected', [
    ({'github': {'login': 'jdoe', 'source': 'orcid'}}, ('jdoe', 'orcid')),
    ({'github': {'login': ' Jane-Doe ', 'source': 'manual'}}, ('Jane-Doe', 'manual')),
    ({'github': {'login': '', 'source': 'manual'}}, (None, None)),      # show no account
    ({'github': {'login': "x' onclick='alert(1)", 'source': 'orcid'}}, (None, None)),
    ({'github': {'login': 'owner/repo', 'source': 'orcid'}}, (None, None)),
    ({'github': {'login': 'a' * 40, 'source': 'orcid'}}, (None, None)),
    ({'github': {'source': 'orcid'}}, (None, None)),
    ({'github': 'jdoe'}, (None, None)),
    ({'github': None}, (None, None)),
    ({}, (None, None)),
])
def test_only_something_shaped_like_a_login_is_shown(record, expected):
    assert _page()['github_login'](record) == expected


def test_a_work_that_names_a_repository_is_a_yes():
    works = [{'jrc_author': ['J1'], 'relatedIdentifiers': ['not a dict', {}]},
             _work(['J1'], 'https://doi.org/10.1/x', 'https://github.com/lab/tool/tree/v1.0'),
             _work(['J2'], 'https://gist.github.com/lab/0123abcd', 'https://github.com/lab'),
             _work(['J3'], 'https://doi.org/10.1/y')]
    page = _page(works)
    assert page['github_repository_named']('J1') is True
    # A gist and an account's page are on GitHub, but neither is a repository.
    assert page['github_repository_named']('J2') is False
    assert page['github_repository_named']('J3') is False
    assert page['github_repository_named']('J9') is False
    assert page['github_repository_named'](None) is False


def test_a_collection_that_cannot_be_read_is_a_no():
    page = _page([_work(['J1'], 'https://github.com/lab/tool')], broken=True)
    assert page['github_repository_named']('J1') is False


def _github_part(markup):
    ''' The GitHub logo and what wraps it, from an "Also on" row. '''
    match = re.search(r"(?:<a href='([^']*)' target='_blank'>)?"
                      r"<img src='/static/images/github\.svg' alt='GitHub' title='([^']*)'",
                      markup)
    return (match.group(1), html.unescape(match.group(2))) if match else None


def test_an_account_on_the_roster_is_linked():
    works = [_work(['J1'], 'https://github.com/lab/tool/tree/v1'),
             _work(['J1'], 'https://github.com/lab/other')]
    page = _page(works)
    row = page['person_platform_logos']({'employeeId': 'J1',
                                         'github': {'login': 'jdoe', 'source': 'orcid'}})
    assert row.startswith("<tr><td>Also on:</td>")
    assert _github_part(row) == ('https://github.com/jdoe', 'GitHub: account')


def test_an_account_with_no_repositories_on_file_is_still_shown():
    row = _page()['person_platform_logos']({'employeeId': 'J1',
                                            'github': {'login': 'jdoe', 'source': 'profile'}})
    assert _github_part(row) == ('https://github.com/jdoe', 'GitHub: account')


def test_an_account_holder_is_not_looked_up_in_the_collection():
    ''' The account is the answer. With the collection broken, a lookup would
        still come back as a no - so make it fail loudly instead.
    '''
    page = _page()
    page['github_repository_named'] = lambda eid: pytest.fail("asked the collection")
    row = page['person_platform_logos']({'employeeId': 'J1',
                                         'github': {'login': 'jdoe', 'source': 'orcid'}})
    assert _github_part(row) == ('https://github.com/jdoe', 'GitHub: account')


def test_an_account_matched_by_name_says_so():
    page = _page([_work(['J1'], 'https://github.com/lab/tool')])
    row = page['person_platform_logos']({'employeeId': 'J1', 'github': {
        'login': 'jdoe', 'source': 'repository', 'repository': 'lab/tool'}})
    assert _github_part(row) == ('https://github.com/jdoe', 'GitHub: account, matched by name')


def test_code_with_no_account_is_a_logo_without_a_link():
    page = _page([_work(['J1'], 'https://github.com/lab/tool')])
    row = page['person_platform_logos']({'employeeId': 'J1'})
    assert _github_part(row) == (None, 'GitHub: repository named by their works')
    assert '<a ' not in row


def test_an_account_kept_off_the_page_by_hand_is_not_linked():
    page = _page([_work(['J1'], 'https://github.com/lab/tool')])
    row = page['person_platform_logos']({'employeeId': 'J1',
                                         'github': {'login': '', 'source': 'manual'}})
    assert _github_part(row) == (None, 'GitHub: repository named by their works')


@pytest.mark.parametrize('record', [
    {'employeeId': 'J1'},
    {'employeeId': 'J1', 'github': {'login': 'jdoe', 'source': 'orcid'}},
    {'employeeId': 'J1', 'github': {'login': 'jdoe', 'source': 'repository'}},
])
def test_github_is_never_given_a_number(record):
    ''' However many releases and repositories the works name. A count of them
        was shown once and read as a wildly wrong count of a person's
        repositories.
    '''
    works = [_work(['J1'], f'https://github.com/lab/tool{num}/tree/v{num}') for num in range(12)]
    row = _page(works)['person_platform_logos'](record)
    assert not re.search(r'\d', _github_part(row)[1])


def test_a_login_that_is_not_one_never_reaches_the_page():
    row = _page()['person_platform_logos']({
        'employeeId': 'J1', 'orcid': '0000-0000-0000-0001',
        'github': {'login': "x'><script>alert(1)</script>", 'source': 'orcid'}})
    assert 'script' not in row and 'github' not in row.lower()


def test_nobody_on_github_gets_no_github_logo():
    page = _page(deposits={'J1': {'Zenodo': 4}})
    row = page['person_platform_logos']({'employeeId': 'J1', 'orcid': '0000-0000-0000-0001'})
    assert _github_part(row) is None
    assert page['person_platform_logos']({'employeeId': 'J9'}) == ''


def test_the_other_logos_read_as_they_did():
    page = _page(deposits={'J1': {'figshare': 3, 'Zenodo': 1}},
                 figshare=({'jdoe@example.org': {'user_id': 77}}, {}))
    row = page['person_platform_logos']({'employeeId': 'J1', 'userIdO365': 'JDoe@example.org',
                                         'orcid': '0000-0000-0000-0001'})
    tips = [html.unescape(tip) for tip in re.findall(r"title='([^']*)'", row)]
    # ORCID is the organization and an ORCiD is what it issues, so the tip says
    # that the person holds one there, as "figshare: account" does for figshare.
    assert tips == ['ORCID: ORCiD', 'figshare: account · 3 deposits', 'Zenodo: 1 deposit']
    assert "href='https://orcid.org/0000-0000-0000-0001'" in row
    assert "href='https://janelia.figshare.com/authors/_/77'" in row


def test_github_comes_last_after_the_deposit_platforms():
    page = _page([_work(['J1'], 'https://github.com/lab/tool')],
                 deposits={'J1': {'Zenodo': 1}})
    row = page['person_platform_logos']({'employeeId': 'J1', 'orcid': '0000-0000-0000-0001'})
    assert re.findall(r"alt='([^']*)'", row) == ['ORCID', 'Zenodo', 'GitHub']


def test_the_deposit_logos_of_the_reports_do_not_gain_github():
    ''' /labs and the platform reports show deposits. GitHub holds none. '''
    page = _page()
    logos = page['deposit_logos']({'Zenodo': 2, 'GitHub': 5}, orcid='0000-0000-0000-0001')
    assert re.findall(r"alt='([^']*)'", logos) == ['ORCID', 'Zenodo']


def test_every_platform_logo_is_a_file_that_exists():
    for name, logo, _ in _page()['PERSON_PLATFORMS']:
        assert (ROOT / 'api' / 'static' / 'images' / logo).is_file(), name
