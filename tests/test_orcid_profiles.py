''' Profiles from ORCID records: copying them to the roster
    (sync/bin/sync_orcid_profiles.py) and showing them under "Also on" on a
    person page (api/dis_responder.py).

    Google Scholar, ResearchGate and Scopus are shown because the person lists
    the profile on their own ORCID record, and for no other reason. What these
    tests hold in place: only a link that is a profile is taken; only its
    identifier is kept, never the link as typed; the three sites themselves
    are never asked anything; an ORCID outage removes nothing; and an
    identifier is checked again before the page makes a link of it.

    The sync program is compiled from source into a fresh module for every
    test, as conftest.py does for update_dois. The page functions come from
    the helper in test_github_accounts.py, which extracts them with ast; the
    stand-in logger and roster collection come from there too.
'''

import html
import re
import types
from pathlib import Path
from types import SimpleNamespace

import pytest

from test_github_accounts import FakeRoster, QuietLogger, _page

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / 'sync' / 'bin' / 'sync_orcid_profiles.py'
BASE = 'https://pub.orcid.org/v3.0/'
SCHOLAR = 'https://scholar.google.com/citations?user=abcDEF123_-x&hl=en'
GATE = 'https://www.researchgate.net/profile/Jane-Doe-3'


def _record(*urls, scopus=(), other_ids=()):
    ''' The /person part of an ORCID record with these website links and
        Scopus Author IDs. '''
    ids = [{'external-id-type': 'Scopus Author ID', 'external-id-value': value,
            'external-id-url': {'value': f'http://www.scopus.com/inward/authorDetails.url'
                                         f'?authorID={value}&partnerID=MN8TOARS'}}
           for value in scopus]
    ids += [{'external-id-type': kind, 'external-id-value': value} for kind, value in other_ids]
    return {'researcher-urls': {'researcher-url': [{'url-name': 'a link', 'url': {'value': url}}
                                                   for url in urls]},
            'external-identifiers': {'external-identifier': ids}}


def _person(num, **fields):
    return {'_id': num, 'orcid': f'0000-0000-0000-000{num}', 'given': ['Jane'],
            'family': [f'Doe{num}'], **fields}


@pytest.fixture(name='sync')
def fixture_sync():
    ''' sync_orcid_profiles compiled fresh, with a quiet logger, sleeps
        recorded instead of waited out, and an ORCID that has no records.
    '''
    module = types.ModuleType('sync_orcid_profiles')
    module.__file__ = str(SCRIPT)
    exec(compile(SCRIPT.read_text(encoding='utf-8'), str(SCRIPT), 'exec'),  # pylint: disable=W0122
         module.__dict__)
    module.LOGGER = QuietLogger()
    module.sleeps = []
    module.time = SimpleNamespace(sleep=module.sleeps.append)     # pylint: disable=no-member
    module.tqdm = lambda rows, **_: rows
    module.ARG = SimpleNamespace(WRITE=False, TEST=False, MANIFOLD='prod')
    module.CONFIG = {'orcid': {'base': BASE}}
    module.orcid_get = lambda url: None
    return module


def _orcid(sync, records):
    ''' Make ORCID answer with these /person records, keyed by iD. '''
    sync.orcid_get = lambda url: records.get(url[len(BASE):].split('/')[0])


# -----------------------------------------------------------------------------
# What a link on an ORCID record is

@pytest.mark.parametrize('url', [
    SCHOLAR,
    'https://scholar.google.com/citations?user=abcDEF123_-x',
    'http://scholar.google.com/citations?hl=en&user=abcDEF123_-x&view_op=list_works&sortby=pubdate',
    'https://scholar.google.ca/citations?user=abcDEF123_-x&hl=en&oi=ao',
    'https://scholar.google.co.uk/citations?user=abcDEF123_-x',
    'https://scholar.google.com.br/citations?user=abcDEF123_-x',
    'scholar.google.com/citations?user=abcDEF123_-x',
    '  https://www.scholar.google.com/citations/?user=abcDEF123_-x  ',
])
def test_a_link_to_a_scholar_profile_gives_its_user(sync, url):
    assert sync.website_profile(url) == ('google_scholar', 'abcDEF123_-x')


@pytest.mark.parametrize('url', [
    'https://scholar.google.com/scholar?q=jane+doe',              # a search
    'https://scholar.google.com/citations?view_op=search_authors',
    'https://scholar.google.com/citations?user=short',
    'https://scholar.google.com/citations?user=abcDEF123_-x%27%3E',
    'https://scholar.google.com/',
])
def test_a_scholar_link_that_is_not_a_profile_is_named_but_not_taken(sync, url):
    assert sync.website_profile(url) == ('google_scholar', None)


@pytest.mark.parametrize('url, name', [
    (GATE, 'Jane-Doe-3'),
    ('https://www.researchgate.net/profile/Jane_Doe2', 'Jane_Doe2'),
    ('http://researchgate.net/profile/Jane-Doe-3/', 'Jane-Doe-3'),
    ('https://www.researchgate.net/profile/Jane-Doe-3/research', 'Jane-Doe-3'),
    ('https://www.researchgate.net/profile/Jane-Doe-3?ev=hdr_xprf', 'Jane-Doe-3'),
    ('www.researchgate.net/Profile/Jane-Doe-3', 'Jane-Doe-3'),
])
def test_a_link_to_a_researchgate_profile_gives_its_name(sync, url, name):
    assert sync.website_profile(url) == ('researchgate', name)


@pytest.mark.parametrize('url', [
    'https://www.researchgate.net/lab/Jane-Doe-Lab',
    'https://www.researchgate.net/publication/123456_A_paper',
    'https://www.researchgate.net/scientific-contributions/Jane-Doe-2000000000',
    'https://www.researchgate.net/profile/',
    'https://www.researchgate.net/profile/Jane%20Doe',
    'https://www.researchgate.net/',
])
def test_a_researchgate_link_that_is_not_a_profile_is_named_but_not_taken(sync, url):
    assert sync.website_profile(url) == ('researchgate', None)


@pytest.mark.parametrize('url', [
    'https://www.janelia.org/lab/doe-lab',
    'https://github.com/jdoe',
    'https://scholar.google.com.evil.example/citations?user=abcDEF123_-x',
    'https://notscholar.google.com/citations?user=abcDEF123_-x',
    'https://researchgate.net.example.org/profile/Jane-Doe-3',
    'https://notresearchgate.net/profile/Jane-Doe-3',
    'https://example.org/?next=https://www.researchgate.net/profile/Jane-Doe-3',
    'https://[not a link', 'not a link', '', None,
])
def test_a_link_to_somewhere_else_is_neither(sync, url):
    assert sync.website_profile(url) == (None, None)


@pytest.mark.parametrize('item, expected', [
    ({'external-id-type': 'Scopus Author ID', 'external-id-value': '2000000002'},
     (True, '2000000002')),
    ({'external-id-type': ' scopus author id ', 'external-id-value': ' 10000000001 '},
     (True, '10000000001')),
    ({'external-id-type': 'Scopus Author ID', 'external-id-value': "7'><script>"}, (True, None)),
    ({'external-id-type': 'Scopus Author ID', 'external-id-value': '12'}, (True, None)),
    ({'external-id-type': 'Scopus Author ID'}, (True, None)),
    ({'external-id-type': 'ResearcherID', 'external-id-value': 'A-1234-2010'}, (False, None)),
    ({'external-id-type': 'Loop profile', 'external-id-value': '2000000002'}, (False, None)),
    ('Scopus Author ID', (False, None)),
    (None, (False, None)),
])
def test_only_a_scopus_entry_with_a_numeric_id_is_an_author_id(sync, item, expected):
    assert sync.scopus_id(item) == expected


def test_a_record_gives_its_profiles_site_by_site(sync):
    record = _record('https://www.janelia.org/lab/doe-lab', GATE, SCHOLAR,
                     scopus=['2000000002'], other_ids=[('ResearcherID', 'A-1234-2010')])
    profiles, skipped = sync.profiles_of(record)
    assert profiles == {'scopus': ['2000000002'], 'google_scholar': ['abcDEF123_-x'],
                        'researchgate': ['Jane-Doe-3']}
    assert list(profiles) == list(sync.SITES), 'in the order the sites are reported'
    assert skipped == []


def test_two_scopus_ids_are_both_kept_in_the_order_given(sync):
    ''' Scopus splits one author across two IDs often enough. '''
    profiles, _ = sync.profiles_of(_record(scopus=['10000000001', '2000000002', '10000000001']))
    assert profiles == {'scopus': ['10000000001', '2000000002']}


def test_an_entry_that_names_a_site_without_being_a_profile_is_counted_apart(sync):
    record = _record('https://scholar.google.com/scholar?q=jane+doe',
                     'https://www.researchgate.net/lab/Jane-Doe-Lab', GATE, scopus=['x1'])
    profiles, skipped = sync.profiles_of(record)
    assert profiles == {'researchgate': ['Jane-Doe-3']}
    assert sorted(skipped) == ['google_scholar', 'researchgate', 'scopus']


@pytest.mark.parametrize('record', [
    {}, None, 'not a record',
    {'researcher-urls': None, 'external-identifiers': None},
    {'researcher-urls': {'researcher-url': None}, 'external-identifiers': {}},
    {'researcher-urls': {'researcher-url': ['text', {'url': None}, {}]},
     'external-identifiers': {'external-identifier': ['text', {}]}},
    _record('https://www.janelia.org/lab/doe-lab'),
])
def test_a_record_with_nothing_usable_gives_no_profiles(sync, record):
    assert sync.profiles_of(record) == ({}, [])


def test_a_single_entry_that_is_not_in_a_list_is_still_read(sync):
    record = {'researcher-urls': {'researcher-url': {'url': {'value': SCHOLAR}}},
              'external-identifiers': {'external-identifier': {
                  'external-id-type': 'Scopus Author ID', 'external-id-value': '2000000002'}}}
    assert sync.profiles_of(record)[0] == {'scopus': ['2000000002'],
                                           'google_scholar': ['abcDEF123_-x']}


# -----------------------------------------------------------------------------
# What to do to a roster record

FOUND = {'scopus': ['2000000002'], 'google_scholar': ['abcDEF123_-x']}


@pytest.mark.parametrize('stored, found, expected', [
    (None, FOUND, ('set', FOUND)),
    ({}, FOUND, ('set', FOUND)),
    ({'scopus': ['2000000002']}, FOUND, ('set', FOUND)),
    ({'scopus': ['1234567']}, {'scopus': ['2000000002']}, ('set', {'scopus': ['2000000002']})),
    (FOUND, {'scopus': ['2000000002']}, ('set', {'scopus': ['2000000002']})),
    (FOUND, {}, ('unset', None)),
    (dict(FOUND), dict(FOUND), (None, None)),
    (None, {}, (None, None)),
    ({}, {}, (None, None)),
    ('not profiles', {}, (None, None)),
    ({'scopus': []}, {}, (None, None)),
])
def test_a_record_is_written_only_when_its_profiles_differ(sync, stored, found, expected):
    assert sync.plan(stored, found) == expected


def test_a_reordering_on_the_orcid_record_is_not_a_change(sync):
    ''' Otherwise somebody with two Scopus IDs is rewritten whenever ORCID
        lists them the other way round. '''
    stored = {'scopus': ['10000000001', '2000000002'], 'google_scholar': ['abcDEF123_-x']}
    found = {'google_scholar': ['abcDEF123_-x'], 'scopus': ['2000000002', '10000000001']}
    assert sync.plan(stored, found) == (None, None)


def test_a_key_the_program_does_not_know_goes_and_is_said(sync):
    stored = {'scopus': ['2000000002'], 'linkedin': ['jane-doe']}
    found = {'scopus': ['2000000002']}
    assert sync.plan(stored, found) == ('set', found)
    assert sync.describe(stored, found) == 'linkedin removed'


@pytest.mark.parametrize('stored, found, words', [
    (None, FOUND, 'Scopus added; Google Scholar added'),
    (FOUND, {}, 'Scopus removed; Google Scholar removed'),
    (FOUND, {'scopus': ['2000000002'], 'researchgate': ['Jane-Doe-3']},
     'Google Scholar removed; ResearchGate added'),
    ({'scopus': ['1234567']}, {'scopus': ['2000000002']}, 'Scopus changed'),
    ({'scopus': ['1234567']}, {'scopus': ['1234567', '2000000002']}, 'Scopus changed'),
])
def test_a_change_is_described_site_by_site(sync, stored, found, words):
    assert sync.describe(stored, found) == words


# -----------------------------------------------------------------------------
# A run

def test_each_record_is_decided_from_its_own_orcid_record(sync):
    records = [_person(1), _person(2, profiles={'scopus': ['2000000002']}),
               _person(3, profiles=dict(FOUND)), _person(4, profiles=dict(FOUND))]
    _orcid(sync, {'0000-0000-0000-0001': _record(SCHOLAR, scopus=['2000000002']),
                  '0000-0000-0000-0002': _record('https://www.janelia.org/'),
                  '0000-0000-0000-0003': _record(SCHOLAR, scopus=['2000000002'])})
    todo = sync.decide(records)
    assert [(rec['_id'], action, doc) for rec, action, doc in todo] == \
        [(1, 'set', FOUND), (2, 'unset', None)]
    assert [(entry['name'], entry['change'], entry['what']) for entry in sync.CHANGES] == \
        [('Jane Doe1', 'added', 'Scopus added; Google Scholar added'),
         ('Jane Doe2', 'removed', 'Scopus removed')]
    assert sync.COUNT['orcid_read'] == 3 and sync.COUNT['orcid_unavailable'] == 1
    assert sync.COUNT['found'] == 2
    assert sync.COUNT['found_scopus'] == 2 and sync.COUNT['found_google_scholar'] == 2
    assert sync.COUNT['found_researchgate'] == 0


def test_a_record_orcid_cannot_be_asked_about_is_left_as_it_is(sync):
    ''' Unknown is not none: an outage at ORCID must not empty the roster. '''
    records = [_person(1, profiles=dict(FOUND)), _person(2, profiles={'scopus': ['1234567']})]
    assert sync.decide(records) == []
    assert not sync.CHANGES
    assert sync.COUNT['orcid_unavailable'] == 2 and sync.COUNT['orcid_read'] == 0


def test_only_orcid_is_asked_and_never_the_three_sites(sync):
    ''' Neither Google Scholar nor ResearchGate allows it, and nothing here
        needs it: the link is taken on the person's word. '''
    asked = []

    def get(url, **_):
        asked.append(url)
        return SimpleNamespace(status_code=200,
                               json=lambda: _record(SCHOLAR, GATE, scopus=['2000000002']))

    module = types.ModuleType('fresh')
    exec(compile(SCRIPT.read_text(encoding='utf-8'), str(SCRIPT), 'exec'),  # pylint: disable=W0122
         module.__dict__)
    module.LOGGER = QuietLogger()
    module.tqdm = lambda rows, **_: rows
    module.CONFIG = {'orcid': {'base': BASE}}
    module.requests = SimpleNamespace(get=get, exceptions=sync.requests.exceptions)
    todo = module.decide([_person(1)])                            # pylint: disable=no-member
    assert len(todo) == 1
    assert asked == [f'{BASE}0000-0000-0000-0001/person']


def test_changes_are_written_as_one_field(sync):
    roster = FakeRoster()
    sync.DB['dis'] = SimpleNamespace(orcid=roster)
    sync.write_changes([({'_id': 1}, 'set', FOUND), ({'_id': 2}, 'unset', None)])
    assert roster.updates == [({'_id': 1}, {'$set': {'profiles': FOUND}}),
                              ({'_id': 2}, {'$unset': {'profiles': ''}})]
    assert sync.COUNT['written'] == 2


def _run(sync, write):
    ''' A whole run with one person who lists two profiles. '''
    roster = FakeRoster([_person(1)])
    sync.DB['dis'] = SimpleNamespace(orcid=roster)
    sync.ARG = SimpleNamespace(WRITE=write, TEST=False, MANIFOLD='prod')
    _orcid(sync, {'0000-0000-0000-0001': _record(SCHOLAR, scopus=['2000000002'])})
    sent = []
    sync.generate_email = lambda: sent.append(True)
    sync.sync_orcid_profiles()
    return roster, sent


def test_a_dry_run_writes_nothing_and_sends_nothing(sync, capsys):
    roster, sent = _run(sync, write=False)
    assert not roster.updates and not sent
    out = capsys.readouterr().out
    assert 'added    Jane Doe1: Scopus added; Google Scholar added' in out
    assert 'Dry run: nothing was written' in out


def test_a_write_run_writes_and_reports(sync, capsys):
    roster, sent = _run(sync, write=True)
    assert roster.updates == [({'_id': 1}, {'$set': {'profiles': FOUND}})]
    assert len(sent) == 1
    assert 'Dry run' not in capsys.readouterr().out


def test_a_write_run_with_nothing_to_change_sends_nothing(sync):
    roster = FakeRoster([_person(1, profiles=dict(FOUND))])
    sync.DB['dis'] = SimpleNamespace(orcid=roster)
    sync.ARG = SimpleNamespace(WRITE=True, TEST=False, MANIFOLD='prod')
    _orcid(sync, {'0000-0000-0000-0001': _record(SCHOLAR, scopus=['2000000002'])})
    sync.generate_email = lambda: pytest.fail("sent an email")
    sync.sync_orcid_profiles()
    assert not roster.updates


@pytest.mark.parametrize('write, account', [(False, 'reader'), (True, 'writer')])
def test_a_dry_run_connects_with_the_read_only_account(sync, write, account):
    sync.ARG = SimpleNamespace(WRITE=write, TEST=False, MANIFOLD='prod')
    sync.JRC = SimpleNamespace(
        get_config=lambda name: SimpleNamespace(dis=SimpleNamespace(prod=SimpleNamespace(
            read=SimpleNamespace(name='dis', host='h', user='reader'),
            write=SimpleNamespace(name='dis', host='h', user='writer')))),
        connect_database=lambda dbo: dbo)
    sync.initialize_program()
    assert sync.DB['dis'].user == account


def test_the_email_links_each_profile_and_escapes_what_it_shows(sync):
    markup = sync.html_profiles({'scopus': ['2000000002', '10000000001'],
                                 'researchgate': ['Jane-Doe-3']})
    assert markup.count('<a ') == 3
    assert "href='https://www.scopus.com/authid/detail.uri?authorId=2000000002'" in markup
    assert "href='https://www.researchgate.net/profile/Jane-Doe-3'" in markup
    assert sync.html_profiles({}) == '&mdash;' and sync.html_profiles(None) == '&mdash;'
    assert "'><script>" not in sync.html_profiles({'scopus': ["1'><script>"]})


# -----------------------------------------------------------------------------
# The person page

LISTED = {'scopus': ['2000000002'], 'google_scholar': ['abcDEF123_-x'],
          'researchgate': ['Jane-Doe-3']}


def _logos(markup):
    ''' (name, link, tooltip) for each logo in an "Also on" row. '''
    found = re.findall(r"(?:<a href='([^']*)' target='_blank'>)?"
                       r"<img src='/static/images/[\w.-]+' alt='([^']*)' title='([^']*)'", markup)
    return [(name, link or None, html.unescape(tip)) for link, name, tip in found]


def test_a_profile_on_the_roster_is_a_linked_logo():
    row = _page()['person_platform_logos']({'employeeId': 'J1', 'profiles': LISTED})
    assert row.startswith("<tr><td>Also on:</td>")
    assert _logos(row) == [
        ('Google Scholar', 'https://scholar.google.com/citations?user=abcDEF123_-x',
         'Google Scholar: profile'),
        ('ResearchGate', 'https://www.researchgate.net/profile/Jane-Doe-3',
         'ResearchGate: profile'),
        ('Scopus', 'https://www.scopus.com/authid/detail.uri?authorId=2000000002',
         'Scopus: profile')]


def test_one_profile_shows_one_logo():
    row = _page()['person_platform_logos']({'employeeId': 'J1',
                                            'profiles': {'google_scholar': ['abcDEF123_-x']}})
    assert [name for name, _, _ in _logos(row)] == ['Google Scholar']


def test_the_profile_logos_come_after_the_others():
    page = _page(deposits={'J1': {'Zenodo': 1}})
    row = page['person_platform_logos']({
        'employeeId': 'J1', 'orcid': '0000-0000-0000-0001', 'profiles': LISTED,
        'github': {'login': 'jdoe', 'source': 'orcid'}})
    assert [name for name, _, _ in _logos(row)] == \
        ['ORCID', 'Zenodo', 'GitHub', 'Google Scholar', 'ResearchGate', 'Scopus']


def test_the_first_of_two_scopus_ids_is_the_one_linked():
    row = _page()['person_platform_logos']({
        'employeeId': 'J1', 'profiles': {'scopus': ['10000000001', '2000000002']}})
    assert _logos(row) == [('Scopus', 'https://www.scopus.com/authid/detail.uri'
                            '?authorId=10000000001', 'Scopus: profile')]


@pytest.mark.parametrize('profiles, name, expected', [
    (LISTED, 'Scopus', '2000000002'),
    ({'scopus': '2000000002'}, 'Scopus', '2000000002'),            # not in a list
    ({'scopus': [' 2000000002 ']}, 'Scopus', '2000000002'),
    ({'scopus': ["7'><script>", '2000000002']}, 'Scopus', '2000000002'),
    ({'scopus': ["7'><script>"]}, 'Scopus', None),
    ({'scopus': ['12']}, 'Scopus', None),
    ({'scopus': []}, 'Scopus', None),
    ({'scopus': None}, 'Scopus', None),
    ({'google_scholar': ['short']}, 'Google Scholar', None),
    ({'google_scholar': ['abcDEF123_-x&x=1']}, 'Google Scholar', None),
    ({'researchgate': ['Jane Doe']}, 'ResearchGate', None),
    ({'researchgate': ['../login']}, 'ResearchGate', None),
    ({'researchgate': ['Jane-Doe-3']}, 'Scopus', None),            # another site's
    ('2000000002', 'Scopus', None),
    (None, 'Scopus', None),
])
def test_only_something_shaped_like_an_identifier_is_shown(profiles, name, expected):
    assert _page()['person_profile']({'profiles': profiles}, name) == expected


def test_an_identifier_that_is_not_one_never_reaches_the_page():
    row = _page()['person_platform_logos']({
        'employeeId': 'J1', 'orcid': '0000-0000-0000-0001',
        'profiles': {'scopus': ["1'><script>alert(1)</script>"],
                     'researchgate': ["x' onclick='alert(1)"]}})
    assert 'script' not in row and 'onclick' not in row
    assert [name for name, _, _ in _logos(row)] == ['ORCID']


def test_nobody_with_no_profiles_gets_these_logos():
    page = _page(deposits={'J1': {'Zenodo': 4}})
    row = page['person_platform_logos']({'employeeId': 'J1', 'orcid': '0000-0000-0000-0001'})
    assert [name for name, _, _ in _logos(row)] == ['ORCID', 'Zenodo']
    assert page['person_platform_logos']({'employeeId': 'J9'}) == ''


def test_the_deposit_logos_of_the_reports_do_not_gain_these():
    ''' /labs and the platform reports show deposits. A profile is not one. '''
    logos = _page()['deposit_logos']({'Zenodo': 2, 'Scopus': 1, 'Google Scholar': 1,
                                      'ResearchGate': 1}, orcid='0000-0000-0000-0001')
    assert re.findall(r"alt='([^']*)'", logos) == ['ORCID', 'Zenodo']


def test_the_page_and_the_program_agree_on_what_an_identifier_is(sync):
    ''' They are deployed apart, so each holds its own copy of the shapes and
        the addresses. A profile the program stores and the page refuses is a
        logo that never appears, with nothing to say why.
    '''
    sites = _page()['PROFILE_SITES']
    assert {name: key for name, (key, _, _) in sites.items()} == \
        {name: key for key, name in sync.SITES.items()}
    for key, shape, address in sites.values():
        assert shape.pattern == sync.SHAPE[key].pattern, key
        assert address == sync.PROFILE_URL[key], key


def test_every_profile_site_has_a_logo_and_a_link():
    page = _page()
    logos = {name: logo for name, logo, _ in page['PERSON_PLATFORMS']}
    for name in page['PROFILE_SITES']:
        assert (ROOT / 'api' / 'static' / 'images' / logos[name]).is_file(), name
        assert page['PLATFORM_LINK'][name](profile='x') .endswith('x'), name
        assert page['PLATFORM_LINK'][name]() is None, name
