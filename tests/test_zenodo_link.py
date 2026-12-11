''' The link on the Zenodo logo under "Also on" on a person page
    (api/dis_responder.py).

    Zenodo has no author page, so the logo links to Zenodo's search for the
    person's ORCID iD. That search finds only the deposits whose depositor
    entered the iD, which most did not. What these tests hold in place: the
    link is made only when a Zenodo deposit the person is credited on carries
    their iD, so that it never leads to an empty search; the iD is checked
    before it goes into an address; and a collection that cannot be read
    costs the link and nothing else.

    The page functions come from the helper in test_github_accounts.py, which
    extracts them with ast. The iD used throughout is the made-up one in
    ORCID's own documentation.
'''

import html
import re

import pytest

from test_github_accounts import _page

IDENT = '0000-0002-1825-0097'
OTHER = '0000-0000-0000-0002'
# The address as Zenodo's search page was opened with it when this was written.
SEARCH = ('https://zenodo.org/search?q=metadata.creators.person_or_org.identifiers.identifier'
          '%3A%220000-0002-1825-0097%22')
LINK_TIP = 'link searches Zenodo for their ORCID iD'
ASKS_ABOUT_IDS = 'creators.nameIdentifiers.nameIdentifier'


def _deposit(eids, *idents, doi='10.5281/zenodo.100'):
    ''' A DataCite record credited to these people, with one creator for each
        name identifier given; None is a creator who has none. '''
    return {'doi': doi, 'jrc_author': list(eids),
            'creators': [{'name': f'Creator {num}',
                          'nameIdentifiers': [{'nameIdentifier': ident,
                                               'nameIdentifierScheme': 'ORCID'}] if ident else []}
                         for num, ident in enumerate(idents)]}


def _zenodo(markup):
    ''' (link, tooltip) of the Zenodo logo in an "Also on" row. '''
    match = re.search(r"(?:<a href='([^']*)' target='_blank'>)?"
                      r"<img src='/static/images/zenodo\.png' alt='Zenodo' title='([^']*)'",
                      markup)
    return (match.group(1), html.unescape(match.group(2))) if match else None


def _id_queries(page):
    ''' The queries that asked the collection about creators' identifiers. '''
    return [query for query in page['DB']['dis'].dois.queries if ASKS_ABOUT_IDS in query]


# -----------------------------------------------------------------------------
# When the logo is a link

def test_a_deposit_that_carries_the_id_makes_the_logo_a_link():
    page = _page([_deposit(['J1'], f'https://orcid.org/{IDENT}')],
                 deposits={'J1': {'Zenodo': 1}})
    row = page['person_platform_logos']({'employeeId': 'J1', 'orcid': IDENT})
    assert _zenodo(row) == (SEARCH, f'Zenodo: 1 deposit · {LINK_TIP}')


def test_one_deposit_of_many_is_enough():
    works = [_deposit(['J1'], None, doi='10.5281/zenodo.1'),
             _deposit(['J1'], OTHER, doi='10.5281/zenodo.2'),
             _deposit(['J1', 'J2'], OTHER, IDENT, doi='10.5281/zenodo.3')]
    page = _page(works, deposits={'J1': {'Zenodo': 1234}})
    row = page['person_platform_logos']({'employeeId': 'J1', 'orcid': IDENT})
    assert _zenodo(row) == (SEARCH, f'Zenodo: 1,234 deposits · {LINK_TIP}')


@pytest.mark.parametrize('held', [
    IDENT,
    f'https://orcid.org/{IDENT}',
    f'http://orcid.org/{IDENT}',
    f'  orcid.org/{IDENT}  ',
])
def test_the_id_is_found_however_the_record_writes_it(held):
    page = _page([_deposit(['J1'], held)])
    assert page['zenodo_orcid_search']('J1', IDENT) == IDENT


def test_a_final_x_is_the_same_id_in_either_case():
    page = _page([_deposit(['J1'], 'https://orcid.org/0000-0000-0000-001x')])
    assert page['zenodo_orcid_search']('J1', '0000-0000-0000-001X') == '0000-0000-0000-001X'
    assert page['zenodo_orcid_search']('J1', ' 0000-0000-0000-001x ') == '0000-0000-0000-001X'


def test_the_link_is_for_the_id_on_the_roster():
    ''' Not for whichever iD the deposit happens to list first. '''
    page = _page([_deposit(['J1', 'J2'], OTHER, IDENT)], deposits={'J1': {'Zenodo': 1}})
    row = page['person_platform_logos']({'employeeId': 'J1', 'orcid': IDENT})
    assert _zenodo(row)[0] == SEARCH
    assert OTHER not in row


def test_the_collection_is_asked_for_this_persons_zenodo_deposits_naming_the_id():
    page = _page([_deposit(['J1'], IDENT)])
    page['zenodo_orcid_search']('J1', IDENT)
    zenodo = dict((name, query) for name, _, query in page['PERSON_PLATFORMS'])['Zenodo']
    assert _id_queries(page) == [{**zenodo, 'jrc_author': 'J1',
                                  ASKS_ABOUT_IDS: {'$regex': IDENT, '$options': 'i'}}]


# -----------------------------------------------------------------------------
# When it is not

def test_deposits_that_do_not_carry_the_id_leave_the_logo_unlinked():
    works = [_deposit(['J1'], None, doi='10.5281/zenodo.1'),
             _deposit(['J1'], OTHER, doi='10.5281/zenodo.2')]
    page = _page(works, deposits={'J1': {'Zenodo': 2}})
    row = page['person_platform_logos']({'employeeId': 'J1', 'orcid': IDENT})
    assert _zenodo(row) == (None, 'Zenodo: 2 deposits')
    assert 'zenodo.org' not in row


def test_the_id_on_a_deposit_somewhere_else_does_not_count():
    ''' Zenodo's search finds what is on Zenodo. '''
    works = [_deposit(['J1'], IDENT, doi='10.25378/janelia.1'),
             _deposit(['J1'], None, doi='10.5281/zenodo.1')]
    page = _page(works, deposits={'J1': {'Zenodo': 1, 'figshare': 1}})
    row = page['person_platform_logos']({'employeeId': 'J1', 'orcid': IDENT})
    assert _zenodo(row) == (None, 'Zenodo: 1 deposit')


def test_the_id_on_a_deposit_they_are_not_credited_on_does_not_count():
    page = _page([_deposit(['J2'], IDENT)], deposits={'J1': {'Zenodo': 1}})
    row = page['person_platform_logos']({'employeeId': 'J1', 'orcid': IDENT})
    assert _zenodo(row) == (None, 'Zenodo: 1 deposit')


@pytest.mark.parametrize('held', [
    '10000-0002-1825-0097',
    '0000-0002-1825-00971',
    '0000-0002-1825-0097X',
    '0000-0002-1825-0096',
    '0000 0002 1825 0097',
    'https://isni.org/isni/0000000218250097',
])
def test_only_the_whole_id_counts(held):
    page = _page([_deposit(['J1'], held)])
    assert page['zenodo_orcid_search']('J1', IDENT) is None


def test_with_no_id_on_the_roster_there_is_nothing_to_search_for():
    page = _page([_deposit(['J1'], IDENT)], deposits={'J1': {'Zenodo': 2}})
    row = page['person_platform_logos']({'employeeId': 'J1'})
    assert _zenodo(row) == (None, 'Zenodo: 2 deposits')
    assert not _id_queries(page)


def test_somebody_with_no_zenodo_deposit_is_not_looked_up():
    page = _page([_deposit(['J1'], IDENT)], deposits={'J1': {'figshare': 2}})
    row = page['person_platform_logos']({'employeeId': 'J1', 'orcid': IDENT})
    assert _zenodo(row) is None
    assert not _id_queries(page)


@pytest.mark.parametrize('orcid', [
    None, '', 'x', '0000-0002-1825-009', '0000-0002-1825-00977',
    "0000-0002-1825-0097'><script>alert(1)</script>",
    '0000-0002-1825-0097" OR *',
    '0000-0002-1825-0097\n',
])
def test_an_id_that_is_not_one_never_reaches_the_collection_or_a_link(orcid):
    page = _page([_deposit(['J1'], IDENT)])
    found = page['zenodo_orcid_search']('J1', orcid)
    # Surrounding space is dropped, as it is when the roster record is read;
    # anything else that is not an iD is refused.
    assert found == (IDENT if (orcid or '').strip() == IDENT else None)
    if found is None:
        assert not _id_queries(page)


def test_nobody_is_looked_up_without_an_employee_id():
    page = _page([_deposit([], IDENT)])
    assert page['zenodo_orcid_search'](None, IDENT) is None
    assert page['zenodo_orcid_search']('', IDENT) is None
    assert not _id_queries(page)


def test_a_collection_that_cannot_be_read_costs_the_link_and_nothing_else():
    page = _page([_deposit(['J1'], IDENT)], deposits={'J1': {'Zenodo': 3}}, broken=True)
    row = page['person_platform_logos']({'employeeId': 'J1', 'orcid': IDENT})
    assert _zenodo(row) == (None, 'Zenodo: 3 deposits')
    assert f"href='https://orcid.org/{IDENT}'" in row


@pytest.mark.parametrize('creators', [
    None, 'a string', 7, {}, [], [None], ['a string'], [{}],
    [{'nameIdentifiers': None}], [{'nameIdentifiers': 'a string'}],
    [{'nameIdentifiers': [None, 'a string', {}, {'nameIdentifier': None},
                          {'nameIdentifier': 7}]}],
])
def test_a_record_shaped_some_other_way_is_passed_over(creators):
    works = [{'doi': '10.5281/zenodo.1', 'jrc_author': ['J1'], 'creators': creators},
             {'doi': '10.5281/zenodo.2', 'jrc_author': ['J1']}]
    assert _page(works)['zenodo_orcid_search']('J1', IDENT) is None
    # And it does not hide a deposit after it that does carry the iD.
    works.append(_deposit(['J1'], IDENT, doi='10.5281/zenodo.3'))
    assert _page(works)['zenodo_orcid_search']('J1', IDENT) == IDENT


# -----------------------------------------------------------------------------
# What stays as it was

def test_the_other_logos_keep_their_own_links_beside_it():
    page = _page([_deposit(['J1'], IDENT)],
                 deposits={'J1': {'figshare': 3, 'Zenodo': 1}},
                 figshare=({'jdoe@example.org': {'user_id': 77}}, {}))
    row = page['person_platform_logos']({'employeeId': 'J1', 'userIdO365': 'jdoe@example.org',
                                         'orcid': IDENT, 'profiles': {'scopus': ['2000000002']}})
    assert re.findall(r"<a href='([^']*)' target='_blank'><img [^>]*alt='([^']*)'", row) == [
        (f'https://orcid.org/{IDENT}', 'ORCID'),
        ('https://janelia.figshare.com/authors/_/77', 'figshare'),
        (SEARCH, 'Zenodo'),
        ('https://www.scopus.com/authid/detail.uri?authorId=2000000002', 'Scopus')]


def test_the_deposit_logos_of_the_reports_gain_no_zenodo_link():
    ''' /labs and the platform reports show a count beside a small logo, for
        many people at once. Nothing is looked up for them. '''
    page = _page([_deposit(['J1'], IDENT)])
    logos = page['deposit_logos']({'Zenodo': 2}, orcid=IDENT)
    assert 'zenodo.org' not in logos
    assert not page['DB']['dis'].dois.queries
