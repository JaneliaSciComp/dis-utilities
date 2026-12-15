''' "Include non-Janelia research" on My bibliography (/bibliography).

    With the box ticked the page adds the works on the signed-in person's public
    ORCID record that are not among the works on file for them, and asks Crossref
    and then DataCite for the record of each DOI DIS does not hold. What these
    tests hold in place: nothing leaves DIS until the box is ticked; only what is
    not on file is asked for, a bundle at a time and no faster than Crossref allows;
    a record that comes back is chosen, sorted and formatted as a work on file is;
    what could not be added is said and not passed over in silence; trouble at
    ORCID or at a registrar costs the added works and never the list; and nothing
    a registrar or an ORCID record sends reaches the page as markup.

    The page, the roster, ORCID, the registrars and the clock are those of
    tests/test_bibliography_pages.py: nothing here goes out to the network or
    waits. Every DOI and name is made up.
'''

import html
import re
from urllib.parse import unquote

import pytest

from test_bibliography_pages import (ASKING_AS, DATASET, LIBRARY, ME, PAPER_2020, PAPER_2024,
                                     PREPRINT, Answer, _article, entries, fixture_site,
                                     saved_text)

# The fixture named site: pytest finds it in this module by this name
__all__ = ('fixture_site',)

CROSSREF, DATACITE = 'Crossref', 'DataCite'
ON_FILE = [PAPER_2024['doi'], PREPRINT['doi'], PAPER_2020['doi']]


def _theirs(doi, when, title, **more):
    ''' A work as Crossref answers for it: its DOI in the publisher's capitals, a
        reference list and a count nobody here has a use for '''
    parts = [int(part) for part in when.split('-')]
    return dict({'DOI': doi, 'type': 'journal-article', 'title': [title],
                 'author': [{'given': 'Ada', 'family': 'Quill'},
                            {'given': 'Bo', 'family': 'Reyes'}],
                 'container-title': ['Annals of Examples'], 'volume': '7', 'page': '10-20',
                 'issued': {'date-parts': [parts]},
                 'created': {'date-parts': [[2005, 3, 4]]},
                 'reference': [{'key': 'ref1', 'unstructured': 'Somebody (1990)'}],
                 'is-referenced-by-count': 12}, **more)


# From graduate school: a year and nothing more, under a DOI registered years later
OLD_DOI = '10.1016/s0000-0000(99)00001-2'
OLD = _theirs('10.1016/S0000-0000(99)00001-2', '1999', 'Work from graduate school')
POSTDOC_DOI = '10.1111/postdoc.2012'
POSTDOC = _theirs(POSTDOC_DOI, '2012-09-10', 'Work from a postdoc elsewhere')
THEIR_PREPRINT_DOI = '10.1101/2011.03.04.111111'
THEIR_PREPRINT = {'DOI': THEIR_PREPRINT_DOI, 'type': 'posted-content', 'subtype': 'preprint',
                  'title': ['A preprint from elsewhere'],
                  'author': [{'given': 'Ada', 'family': 'Quill'}],
                  'institution': [{'name': 'bioRxiv'}], 'publisher': 'openRxiv',
                  'posted': {'date-parts': [[2011, 3, 5]]}}
THEIR_VERSION_DOI = '10.12688/example.1.2'
THEIR_VERSION = _theirs(THEIR_VERSION_DOI, '2013-02-02', 'The second version of something',
                        relation={'is-version-of': [{'id': '10.12688/example.1'}]})
DATA_DOI = '10.5061/dryad.abc12'
DATA = {'doi': DATA_DOI, 'titles': [{'title': 'Data from elsewhere'}],
        'creators': [{'givenName': 'Ada', 'familyName': 'Quill'}],
        'publisher': 'Dryad', 'publicationYear': 2010,
        'types': {'resourceTypeGeneral': 'Dataset'},
        'dates': [{'date': '2010-06-07', 'dateType': 'Issued'}],
        'descriptions': [{'description': 'Long, and of no use to a citation'}]}
NOWHERE = '10.9999/nowhere'
LOOKS_NO_MORE = 'Your public ORCID record lists no works beyond those on file here.'


def _orcid(*works, normal=True):
    ''' An ORCID record. Each work is the DOIs its entries give: text for the work's
        own DOI, (text, relationship) for another kind; a work with none has no DOI. '''
    groups = []
    for work in works:
        idents = []
        for ident in work:
            value, kind = ident if isinstance(ident, tuple) else (ident, 'self')
            idents.append({'external-id-type': 'doi', 'external-id-value': value,
                           'external-id-relationship': kind})
            if normal:
                idents[-1]['external-id-normalized'] = {'value': value.lower(),
                                                        'transient': True}
        groups.append({'external-ids': {'external-id': idents},
                       'work-summary': [{'title': {'title': {'value': 'As ORCID has it'}}}]})
    return {'activities-summary': {'works': {'group': groups}}}


@pytest.fixture(name='away')
def fixture_away(site):
    ''' The site, for someone whose ORCID record lists a work on file and three that
        are not: two of Crossref's and one of DataCite's '''
    site.orcid_record = _orcid([PAPER_2024['doi']], [POSTDOC_DOI], [OLD_DOI], [DATA_DOI])
    site.crossref = {POSTDOC_DOI: POSTDOC, OLD_DOI: OLD}
    site.datacite = {DATA_DOI: DATA}
    return site


def listed(page):
    ''' The DOI of each work a page lists, in order, from the link beside it '''
    return [unquote(html.unescape(doi)) for doi in
            re.findall(r"<a class='bib-doi' href='(?:/doiui/|https://doi\.org/)([^']+)'", page)]


def marked(page):
    ''' The DOIs listed with the ORCID mark: the works DIS does not hold '''
    return [unquote(html.unescape(doi)) for doi in
            re.findall(r"<a class='bib-doi' href='https://doi\.org/([^']+)'", page)]


def boxed(page):
    return bool(re.search(r"id='outside' name='outside' value='1' checked", page))


def requests_to(site, name):
    ''' The DOIs of each request a registrar was sent '''
    return [dois for registrar, dois, _, _ in site.asked if registrar == name]


# --- the box ---------------------------------------------------------------------

def test_the_box_is_on_the_form_and_starts_cleared(site):
    page = site.get('/bibliography')
    assert "id='outside' name='outside' value='1'><label" in page
    assert ">Include non-Janelia research</label>" in page
    assert 'A work with no DOI is not added' in page
    assert not boxed(page) and not site.orcid_reads and not site.asked


def test_the_box_comes_back_as_it_was_sent(away):
    assert boxed(away.show(outside='1'))
    assert not boxed(away.show())
    # Without the form's marker nothing is asked for, the works of the record included
    page = away.get('/bibliography?outside=1')
    assert not boxed(page) and 'bib_list' not in page


def test_nothing_leaves_dis_until_the_box_is_ticked(away):
    page = away.show(works='all', noversions=None)
    assert not away.orcid_reads and not away.asked and not away.held_reads
    assert not marked(page) and 'Of these' not in page and 'ORCID mark' not in page
    assert '6 works in APA (7th) style, newest first.' in page


# --- which works -------------------------------------------------------------------

def test_works_on_the_orcid_record_join_the_list_newest_first(away):
    page = away.show(outside='1')
    assert listed(page) == ON_FILE + [POSTDOC_DOI, OLD_DOI]
    assert '5 works in APA (7th) style, newest first. Of these, 2 are from your ORCID ' \
           'record. 4 more were found for you and left out by the choices above.' in page
    assert entries(page)[3] == ('Quill, A., & Reyes, B. (2012). Work from a postdoc elsewhere. '
                                'Annals of Examples, 7, 10–20. '
                                'https://doi.org/10.1111/postdoc.2012')
    assert entries(page)[4].startswith('Quill, A., & Reyes, B. (1999). Work from graduate school.')
    # What is saved is the whole list, the added works with it
    assert saved_text(page) == '\n\n'.join(entries(page)) + '\n'


def test_all_works_adds_what_is_not_an_article_among_them_too(away):
    page = away.show(outside='1', works='all')
    assert listed(page) == [PAPER_2024['doi'], DATASET['doi'], PREPRINT['doi'],
                            PAPER_2020['doi'], POSTDOC_DOI, DATA_DOI, OLD_DOI]
    assert 'Of these, 3 are from your ORCID record. 2 more were found for you' in page
    assert entries(page)[5] == ('Quill, A. (2010). Data from elsewhere [Data set]. Dryad. '
                                'https://doi.org/10.5061/dryad.abc12')


def test_only_what_is_not_on_file_is_asked_for(away):
    away.show(outside='1')
    assert away.orcid_reads == [(ME, 8)]
    assert away.held_reads == [{'doi': {'$in': [POSTDOC_DOI, OLD_DOI, DATA_DOI]}}]
    # Crossref first, in one request; DataCite for what Crossref does not have
    assert away.asked == [(CROSSREF, [POSTDOC_DOI, OLD_DOI, DATA_DOI], ASKING_AS, 8),
                          (DATACITE, [DATA_DOI], ASKING_AS, 8)]
    assert not away.slept


def test_a_work_on_file_under_another_of_its_dois_is_not_added(site):
    # ORCID puts the entries for one work together: this one has a DOI of its own on
    # one entry and the DOI on file on another
    site.orcid_record = _orcid(['10.9999/the.same.work', PAPER_2020['doi']])
    page = site.show(outside='1')
    assert listed(page) == ON_FILE and not site.asked and not site.held_reads
    assert LOOKS_NO_MORE in page and "class='callout callout-info'" in page


def test_a_work_listed_twice_on_the_record_is_asked_for_and_listed_once(away):
    away.orcid_record = _orcid([POSTDOC_DOI], [POSTDOC_DOI.upper()], [POSTDOC_DOI])
    page = away.show(outside='1')
    assert away.asked == [(CROSSREF, [POSTDOC_DOI], ASKING_AS, 8)]
    assert listed(page) == ON_FILE + [POSTDOC_DOI]


def test_a_work_dis_holds_without_tying_it_to_the_person_is_read_from_dis(site):
    held = _article('10.1234/held', '2016-01-01', 'Held and never tied to this person')
    site.held = [held]
    site.orcid_record = _orcid([held['doi']])
    page = site.show(outside='1')
    assert not site.asked
    assert listed(page) == ON_FILE + [held['doi']] and not marked(page)
    assert "href='/doiui/10.1234/held'" in page
    assert '4 works in APA (7th) style, newest first. Of these, 1 is from your ORCID ' \
           'record.' in page
    assert 'ORCID mark' not in page


def test_versions_and_preprints_among_them_follow_the_forms_choices(site):
    site.orcid_record = _orcid([THEIR_PREPRINT_DOI], [THEIR_VERSION_DOI])
    site.crossref = {THEIR_PREPRINT_DOI: THEIR_PREPRINT, THEIR_VERSION_DOI: THEIR_VERSION}
    page = site.show(outside='1', style='chicago')
    assert listed(page) == ON_FILE + [THEIR_PREPRINT_DOI]
    # Chicago writes a title in capitals of its own
    assert any('a preprint from elsewhere' in entry.lower() and 'Preprint, bioRxiv' in entry
               for entry in entries(page))
    cleared = site.show(outside='1', noversions=None)
    assert THEIR_VERSION_DOI in listed(cleared) and THEIR_PREPRINT_DOI in listed(cleared)


def test_an_added_work_is_sorted_by_the_date_its_entry_prints(away):
    # Registered in 2005, published in 1999: it belongs after a paper of 2003
    away.works['E11111'].append(_article('10.1234/paper.2003', '2003-05-05', 'In between'))
    undated = _theirs('10.1111/undated', '2001', 'With no date at all')
    del undated['issued'], undated['created']
    away.crossref['10.1111/undated'] = undated
    away.orcid_record = _orcid([OLD_DOI], [POSTDOC_DOI], ['10.1111/undated'])
    page = away.show(outside='1')
    assert listed(page) == ON_FILE + [POSTDOC_DOI, '10.1234/paper.2003', OLD_DOI,
                                      '10.1111/undated']


@pytest.mark.parametrize('style', ['apa', 'ama', 'nature', 'cell', 'chicago', 'jmla'])
def test_every_style_takes_a_registrars_record(away, style):
    away.orcid_record = _orcid([POSTDOC_DOI], [OLD_DOI], [DATA_DOI], [THEIR_PREPRINT_DOI])
    away.crossref[THEIR_PREPRINT_DOI] = THEIR_PREPRINT
    page = away.show(outside='1', works='all', style=style)
    assert len(marked(page)) == 4 and 'listed in a plain form' not in page
    assert sum('work from graduate school' in entry.lower() for entry in entries(page)) == 1


def test_one_added_work_and_one_left_out(site):
    site.works['E11111'] = [PAPER_2024]
    site.orcid_record = _orcid([POSTDOC_DOI], [DATA_DOI])
    site.crossref, site.datacite = {POSTDOC_DOI: POSTDOC}, {DATA_DOI: DATA}
    page = site.show(outside='1')
    assert '2 works in APA (7th) style, newest first. Of these, 1 is from your ORCID record. ' \
           '1 more was found for you and left out by the choices above.' in page


def test_someone_with_nothing_on_file_gets_the_works_of_their_record(away):
    away.works = {}
    page = away.show(outside='1')
    assert listed(page) == [POSTDOC_DOI, OLD_DOI] == marked(page)
    assert '2 works in APA (7th) style, newest first. Of these, 2 are from your ORCID ' \
           'record. 1 more was found' in page
    assert 'We have no works on file' not in page


def test_nothing_on_file_and_nothing_on_the_record(site):
    site.works = {}
    page = site.show(outside='1')
    assert 'We have no works on file for you yet.' in page and LIBRARY in page
    assert LOOKS_NO_MORE in page and 'bib_list' not in page


def test_works_found_and_none_that_fits(site):
    site.works = {}
    site.orcid_record, site.datacite = _orcid([DATA_DOI]), {DATA_DOI: DATA}
    page = site.show(outside='1')
    assert 'None of the 1 work found for you fits these choices.' in page
    assert 'bib_list' not in page and LOOKS_NO_MORE not in page


# --- the list ----------------------------------------------------------------------

def test_a_work_dis_does_not_hold_links_to_the_work_itself(away):
    page = away.show(outside='1')
    assert marked(page) == [POSTDOC_DOI, OLD_DOI]
    link = ("<a class='bib-doi' href='https://doi.org/10.1111/postdoc.2012' target='_blank' "
            "rel='noopener' title='From your ORCID record: this work at doi.org'>"
            "<img src='/static/images/ORCID-iD_icon_16x16.png' alt=''")
    assert link in page
    assert "href='https://doi.org/10.1016/s0000-0000%2899%2900001-2'" in page
    # The works on file keep the link to their own page
    assert page.count("class='bib-doi' href='/doiui/") == 3
    assert 'A work with the ORCID mark beside it is from your ORCID record and is not held ' \
           'by DIS: the mark opens it at doi.org.' in page
    # The mark is beside an entry and not in it: Copy takes the entry alone
    assert all('ORCID' not in entry for entry in entries(page))


def test_the_mark_is_explained_only_where_there_is_one(away):
    # The one work DIS does not hold is a data set, which this choice leaves out
    away.orcid_record = _orcid([DATA_DOI])
    page = away.show(outside='1')
    assert listed(page) == ON_FILE and 'ORCID mark' not in page


def test_a_long_list_keeps_the_box_from_page_to_page(away):
    away.space['BIB_MOST'] = 2
    page = away.show(outside='1')
    assert listed(page) == ON_FILE[:2]
    assert 'Works 1 to 2 of 5 in APA (7th) style, newest first. Of these, 2 are from' in page
    onward = ('/bibliography?go=1&amp;style=apa&amp;works=journal&amp;noversions=1'
              '&amp;outside=1&amp;from=3')
    assert f"<a href='{onward}'>Next 2 &rsaquo;</a>" in page
    rest = away.get(html.unescape(onward))
    assert listed(rest) == [PAPER_2020['doi'], POSTDOC_DOI] and boxed(rest)
    assert listed(away.get(html.unescape(onward).replace('from=3', 'from=5'))) == [OLD_DOI]


# --- what could not be added is said -------------------------------------------------

def test_works_with_no_doi_are_counted_and_not_listed(away):
    away.orcid_record = _orcid([], [POSTDOC_DOI], [])
    page = away.show(outside='1')
    assert listed(page) == ON_FILE + [POSTDOC_DOI]
    assert '2 works on your ORCID record have no DOI and are not listed: an entry is made ' \
           "from the record held for a work&#x27;s DOI." in page
    assert "class='callout callout-info'" in page and LOOKS_NO_MORE not in page
    away.orcid_record = _orcid([])
    one = away.show(outside='1')
    assert '1 work on your ORCID record has no DOI and is not listed' in one


def test_a_doi_no_registrar_knows_is_named(away):
    away.orcid_record = _orcid([NOWHERE], [POSTDOC_DOI], ['10.9999/a<b>c'])
    page = away.show(outside='1')
    assert listed(page) == ON_FILE + [POSTDOC_DOI]
    assert '2 DOIs on your ORCID record are not known to Crossref or DataCite, so those ' \
           'works are not listed' in page
    assert f'<li>{NOWHERE}</li>' in page and '<li>10.9999/a&lt;b&gt;c</li>' in page
    assert '<b>c' not in page and "class='callout callout-warning'" in page
    # Both were asked
    assert requests_to(away, DATACITE) == [[NOWHERE, '10.9999/a<b>c']]
    away.orcid_record = _orcid([NOWHERE])
    one = away.show(outside='1')
    assert '1 DOI on your ORCID record is not known to Crossref or DataCite, so that work ' \
           'is not listed' in one


def test_a_long_run_of_unknown_dois_is_named_in_part(site):
    site.space['BIB_NAMED_MOST'] = 2
    site.orcid_record = _orcid(*[[f'10.9999/nowhere.{number}'] for number in range(5)])
    page = site.show(outside='1')
    assert '5 DOIs on your ORCID record are not known' in page
    assert page.count('<li>10.9999/nowhere.') == 2 and '<li>and 3 more</li>' in page


def test_an_orcid_record_that_cannot_be_read_costs_only_the_added_works(away, capsys):
    away.orcid_record = ConnectionError(f'no route to https://pub.orcid.example/{ME}')
    page = away.show(outside='1')
    assert 'Your ORCID record could not be read just now, so only the works on file here ' \
           'are listed. Show the list again to try once more.' in page
    assert "class='callout callout-warning'" in page
    assert listed(page) == ON_FILE and not away.asked and boxed(page)
    assert 'no route' not in page and 'pub.orcid.example' not in page
    logged = capsys.readouterr().out
    assert 'My bibliography: the ORCID record was not read: ConnectionError' in logged
    assert ME not in logged and 'no route' not in logged


@pytest.mark.parametrize('answer', [
    Answer(500), Answer(403), ConnectionError('refused at api.example.org'),
    Answer(200), Answer(200, {'message': 'not a list of works'}), Answer(200, ['a', 'b']),
    Answer(200, {'message': {'items': None}})])
def test_trouble_at_crossref_costs_the_works_asked_for_and_is_said(away, answer, capsys):
    away.first[CROSSREF] = [answer]
    page = away.show(outside='1')
    assert listed(page) == ON_FILE
    assert '3 works on your ORCID record could not be looked up just now and are not ' \
           'listed. Show the list again to look them up.' in page
    assert 'api.example.org' not in page and 'refused' not in capsys.readouterr().out
    # What Crossref gave no answer about is not taken for something it does not have
    assert not requests_to(away, DATACITE) and not away.space['BIB_KEPT']
    # The next time it is asked again
    again = away.show(outside='1')
    assert listed(again) == ON_FILE + [POSTDOC_DOI, OLD_DOI]
    assert 'could not be looked up' not in again


def test_trouble_at_datacite_costs_only_what_it_was_asked_for(away):
    away.first[DATACITE] = [Answer(503)]
    page = away.show(outside='1', works='all')
    assert POSTDOC_DOI in listed(page) and DATA_DOI not in listed(page)
    assert '1 work on your ORCID record could not be looked up just now and is not listed. ' \
           'Show the list again to look it up.' in page
    assert DATA_DOI in listed(away.show(outside='1', works='all'))


@pytest.mark.parametrize('retry_after, waited', [
    ('1', 1.0), ('30', 3.0), ('0', 1.0), ('2.5', 2.5), ('soon', 1.5), (None, 1.5),
    ('nan', 1.0), ('-3', 1.0)])
def test_asked_to_slow_down_the_page_waits_and_asks_again(away, retry_after, waited):
    headers = {'Retry-After': retry_after} if retry_after is not None else {}
    away.first[CROSSREF] = [Answer(429, headers=headers)]
    page = away.show(outside='1')
    assert away.slept == [waited]
    assert requests_to(away, CROSSREF) == [[POSTDOC_DOI, OLD_DOI, DATA_DOI]] * 2
    assert listed(page) == ON_FILE + [POSTDOC_DOI, OLD_DOI]
    assert 'could not be looked up' not in page


def test_asked_to_slow_down_twice_the_page_asks_a_third_time(away):
    away.first[CROSSREF] = [Answer(429), Answer(429)]
    page = away.show(outside='1')
    assert len(requests_to(away, CROSSREF)) == 3 and away.slept == [1.5, 1.5]
    assert listed(page) == ON_FILE + [POSTDOC_DOI, OLD_DOI]


def test_asked_to_slow_down_three_times_the_page_gives_up_on_that_bundle(away, capsys):
    away.first[CROSSREF] = [Answer(429)] * 3
    page = away.show(outside='1')
    assert len(requests_to(away, CROSSREF)) == 3 and away.slept == [1.5, 1.5]
    assert listed(page) == ON_FILE and '3 works on your ORCID record could not' in page
    assert capsys.readouterr().out.count('My bibliography: Crossref answered 429') == 1


def test_the_wait_to_ask_again_ends_when_the_time_is_up(away):
    away.takes = 17.5
    away.first[CROSSREF] = [Answer(429, headers={'Retry-After': '3'})]
    page = away.show(outside='1')
    # Half a second was left of the eighteen, and nothing is asked with so little
    assert away.slept == [0.5] and len(away.asked) == 1
    assert '3 works on your ORCID record could not be looked up just now' in page


def test_datacite_is_asked_again_as_well(away):
    away.first[DATACITE] = [Answer(429, headers={'Retry-After': '2'})]
    page = away.show(outside='1', works='all')
    assert requests_to(away, DATACITE) == [[DATA_DOI]] * 2 and away.slept == [2.0]
    assert DATA_DOI in listed(page)


# --- how the registrars are asked ----------------------------------------------------

def _many(site, count):
    dois = [f'10.1111/elsewhere.{number:03d}' for number in range(count)]
    site.orcid_record = _orcid(*[[doi] for doi in dois])
    site.crossref = {doi: _theirs(doi, f'{1990 + number % 20}-01-01', f'Elsewhere {number}')
                     for number, doi in enumerate(dois)}
    return dois


def test_many_dois_go_a_bundle_at_a_time_a_second_apart(site):
    dois = _many(site, 120)
    page = site.show(outside='1')
    assert [len(asked) for asked in requests_to(site, CROSSREF)] == [50, 50, 20]
    assert sum(requests_to(site, CROSSREF), []) == dois
    # A second from each answer to the next request
    assert site.slept == [1.0, 1.0]
    assert not requests_to(site, DATACITE)
    assert len(listed(page)) == 123 and 'Of these, 120 are from your ORCID record.' in page


def test_nothing_is_waited_out_once_the_time_is_up(site):
    _many(site, 120)
    site.takes = 8.9
    site.show(outside='1')
    # After the second answer there is no time for a third request, and no wait for one
    assert len(site.asked) == 2 and site.slept == [1.0]


def test_the_second_is_kept_from_one_page_to_the_next(site):
    _many(site, 3)
    site.show(outside='1')
    assert not site.slept
    # Somebody else's list, straight afterwards, from the same worker process
    site.orcid_record, site.crossref = _orcid([POSTDOC_DOI]), {POSTDOC_DOI: POSTDOC}
    site.show(outside='1')
    assert site.slept == [1.0]


def test_long_dois_make_smaller_bundles(site):
    _many(site, 5)
    site.space['BIB_BUNDLE_CHARS'] = 50          # two of these DOIs, not three
    site.show(outside='1')
    assert [len(asked) for asked in requests_to(site, CROSSREF)] == [2, 2, 1]


def test_the_page_stops_asking_when_its_time_is_up(site):
    _many(site, 120)
    site.takes = 10
    page = site.show(outside='1')
    # Eighteen seconds in all: two requests of ten seconds, and no third
    assert [len(asked) for asked in requests_to(site, CROSSREF)] == [50, 50]
    assert [timeout for _, _, _, timeout in site.asked] == [8, 7]
    assert len(marked(page)) == 100
    assert '20 works on your ORCID record could not be looked up just now' in page
    # They are asked for the next time: the hundred are kept
    site.takes = 0.25
    again = site.show(outside='1')
    assert [len(asked) for asked in requests_to(site, CROSSREF)] == [50, 50, 20]
    assert len(marked(again)) == 120 and 'could not be looked up' not in again


def test_a_request_is_given_no_longer_than_the_time_left(site):
    _many(site, 120)
    site.takes = 6
    site.show(outside='1')
    # 18 seconds left, then 11, then 4: a request of six seconds and a second's wait
    assert [timeout for _, _, _, timeout in site.asked] == [8, 8, 4]


def test_no_more_than_so_many_dois_are_asked_for_one_page(site):
    dois = _many(site, 5)
    site.space['BIB_ASK_MOST'] = 3
    page = site.show(outside='1')
    assert requests_to(site, CROSSREF) == [dois[:3]]
    assert '2 works on your ORCID record could not be looked up just now' in page
    site.show(outside='1')
    assert requests_to(site, CROSSREF) == [dois[:3], dois[3:]]


def test_a_record_nobody_asked_for_is_not_listed(away):
    stranger = _theirs('10.1111/stranger', '2015-01-01', 'Not on this record')
    away.orcid_record = _orcid([POSTDOC_DOI], [OLD_DOI])
    away.first[CROSSREF] = [Answer(200, {'message': {'items': [
        POSTDOC, stranger, 'junk', None, {'DOI': None},
        dict(POSTDOC, title=['The same DOI a second time'])]}})]
    page = away.show(outside='1')
    assert listed(page) == ON_FILE + [POSTDOC_DOI]
    assert 'Not on this record' not in page and 'a second time' not in page
    # What Crossref left out of its answer is asked of DataCite, which has no such DOI
    assert requests_to(away, DATACITE) == [[OLD_DOI]]
    assert f'<li>{OLD_DOI}</li>' in page


# --- what is kept ---------------------------------------------------------------------

def test_a_record_is_kept_for_the_next_time_the_list_is_shown(away):
    away.show(outside='1')
    asked = len(away.asked)
    page = away.show(outside='1', style='nature')
    # The ORCID record is read again; the registrars are not asked again
    assert len(away.orcid_reads) == 2 and len(away.asked) == asked
    assert listed(page) == ON_FILE + [POSTDOC_DOI, OLD_DOI]
    away.now += away.space['BIB_KEEP'] + 1
    away.show(outside='1')
    assert len(away.asked) == 2 * asked


def test_a_doi_nobody_knew_is_asked_about_again_sooner(away):
    away.orcid_record = _orcid([NOWHERE])
    away.show(outside='1')
    assert len(away.asked) == 2
    assert f'<li>{NOWHERE}</li>' in away.show(outside='1') and len(away.asked) == 2
    away.now += away.space['BIB_KEEP_UNKNOWN'] + 1
    away.show(outside='1')
    assert len(away.asked) == 4


def test_what_is_kept_of_a_record_is_what_the_page_uses(away):
    away.show(outside='1')
    kept = away.space['BIB_KEPT']
    assert set(kept) == {POSTDOC_DOI, OLD_DOI, DATA_DOI}
    old = kept[OLD_DOI][0]
    assert 'reference' not in old and 'is-referenced-by-count' not in old
    # As the dois collection holds a Crossref record: both spellings of the DOI
    assert old['doi'] == OLD_DOI and old['DOI'] == '10.1016/S0000-0000(99)00001-2'
    assert old['jrc_publishing_date'] == '1999-00-00'
    data = kept[DATA_DOI][0]
    assert 'descriptions' not in data and 'DOI' not in data
    assert data['doi'] == DATA_DOI and data['jrc_publishing_date'] == '2010-06-07'


def test_the_store_of_kept_records_does_not_grow_without_end(site):
    site.space['BIB_KEPT_MOST'] = 4
    first = _many(site, 3)
    site.show(outside='1')
    site.now += 10
    site.orcid_record = _orcid([POSTDOC_DOI], [OLD_DOI], [DATA_DOI])
    site.crossref.update({POSTDOC_DOI: POSTDOC, OLD_DOI: OLD})
    site.datacite = {DATA_DOI: DATA}
    site.show(outside='1')
    kept = site.space['BIB_KEPT']
    assert len(kept) == 4 and {POSTDOC_DOI, OLD_DOI, DATA_DOI} <= set(kept)
    assert len(set(kept) & set(first)) == 1


# --- reading an ORCID record ------------------------------------------------------------

def test_a_doi_is_read_however_the_record_writes_it(site):
    site.orcid_record = _orcid(['https://doi.org/10.1111/ABC'], ['doi:10.1111/def'],
                               ['  10.1111/Ghi  '], ['http://dx.doi.org/10.1111/jkl'],
                               ['DOI: 10.1111/mno'], normal=False)
    site.show(outside='1')
    assert requests_to(site, CROSSREF) == [['10.1111/abc', '10.1111/def', '10.1111/ghi',
                                            '10.1111/jkl', '10.1111/mno']]


def test_text_that_is_not_a_doi_is_no_doi(site):
    # The last four would break a registrar's query if they went into it
    site.orcid_record = _orcid(['not a doi'], ['11.1111/abc'], ['10.1111/has space'],
                               ['10.1111/a,doi:10.1111/b'], ['10.1111/quo"te'],
                               ['10.1111/back\\slash'], normal=False)
    page = site.show(outside='1')
    assert not site.asked and not site.held_reads
    assert '6 works on your ORCID record have no DOI and are not listed' in page


def test_the_doi_of_what_a_work_is_part_of_is_not_the_works(site):
    site.orcid_record = _orcid([('10.1111/the.book', 'part-of')],
                               [('10.1111/funder', 'funded-by')],
                               [('10.1111/of.which.a.version', 'version-of')],
                               [('10.1111/parent', 'version-of'), ('10.1111/own', 'SELF')])
    page = site.show(outside='1')
    # A work's own DOI first; failing that, the DOI of the work it is a version of
    assert requests_to(site, CROSSREF) == [['10.1111/of.which.a.version', '10.1111/own']]
    assert '2 works on your ORCID record have no DOI and are not listed' in page


def test_identifiers_that_are_not_dois_are_passed_over(site):
    record = _orcid([POSTDOC_DOI])
    idents = record['activities-summary']['works']['group'][0]['external-ids']['external-id']
    idents.insert(0, {'external-id-type': 'pmid', 'external-id-value': '12345678',
                      'external-id-relationship': 'self'})
    idents.append({'external-id-type': 'DOI', 'external-id-value': '10.1111/also.its.own'})
    site.orcid_record, site.crossref = record, {POSTDOC_DOI: POSTDOC}
    assert listed(site.show(outside='1')) == ON_FILE + [POSTDOC_DOI]
    assert requests_to(site, CROSSREF) == [[POSTDOC_DOI]]


@pytest.mark.parametrize('record, without_doi', [
    (None, 0), ({}, 0), ([], 0), ('text', 0), ({'activities-summary': None}, 0),
    ({'activities-summary': {'works': None}}, 0),
    ({'activities-summary': {'works': {'group': 'text'}}}, 0),
    ({'activities-summary': {'works': {'group': [
        None, 3, {'external-ids': None}, {'external-ids': {'external-id': 'text'}},
        {'external-ids': {'external-id': [None, 5, {'external-id-type': None},
                                          {'external-id-type': 'doi'},
                                          {'external-id-type': 'doi',
                                           'external-id-normalized': 'text',
                                           'external-id-value': ['a', 'list']}]}}]}}}, 5)])
def test_an_orcid_record_of_any_shape_is_read_without_a_fuss(site, record, without_doi):
    site.orcid_record = record
    page = site.show(outside='1')
    assert listed(page) == ON_FILE and 'Unexpected error' not in page
    assert site.orcid_reads == [(ME, 8)] and not site.asked
    if without_doi:
        assert f'{without_doi} works on your ORCID record have no DOI' in page
    else:
        assert LOOKS_NO_MORE in page


@pytest.mark.parametrize('ident, sent', [('0000-0000-0000-001x', '0000-0000-0000-001X'),
                                         (' 0000-0000-0000-0002 ', '0000-0000-0000-0002'),
                                         ('0000-0000-0000-000', None), ('../admin', None),
                                         ('0000-0000-0000-0002/works', None)])
def test_only_an_orcid_id_is_sent_to_orcid(site, ident, sent):
    site.user['orcid'] = site.roster[0]['orcid'] = ident
    page = site.show(outside='1')
    assert site.orcid_reads == ([(sent, 8)] if sent else [])
    assert listed(page) == ON_FILE and LOOKS_NO_MORE in page


# --- whose works, and what reaches the page -----------------------------------------------

def test_the_record_read_is_the_signed_in_persons_whatever_the_request_names(away):
    other = '0000-0000-0000-0002'
    for extra in (f'&orcid={other}', f'&oid={other}', f'&user={other}'):
        away.get(f'/bibliography?go=1&noversions=1&outside=1{extra}')
    assert {oid for oid, _ in away.orcid_reads} == {ME}


def test_an_employee_id_is_never_sent_or_shown(away):
    page = away.show(outside='1', works='all', noversions=None)
    assert 'E11111' not in page
    assert 'E11111' not in repr(away.asked) + repr(away.orcid_reads) + repr(away.held_reads)


def test_a_database_error_reading_what_dis_holds_is_not_shown(away, capsys):
    away.held_trouble = RuntimeError("query {'doi': ...} failed at db.example.org")
    page = away.show(outside='1')
    assert 'Unexpected error; it has been logged. Please try again.' in page
    assert 'db.example.org' not in page and 'bib_list' not in page
    assert 'My bibliography failed: RuntimeError' in capsys.readouterr().out


@pytest.mark.parametrize('style', ['apa', 'ama', 'nature', 'cell', 'chicago', 'jmla'])
def test_text_from_a_registrar_is_escaped_everywhere_on_the_page(site, style):
    doi = "10.1111/a<b>'c?d#e"
    site.orcid_record = _orcid([doi])
    site.crossref = {doi: _theirs(
        doi.upper(), '2001-01-01',
        '&lt;script&gt;alert(2)&lt;/script&gt; where p &lt; 0.05 &amp; <b>q</b> > 1',
        author=[{'given': 'Eve', 'family': '<img src=x onerror=alert(1)>Mallory'}],
        **{'container-title': ['<svg onload=alert(3)>Annals']})}
    page = site.show(outside='1', style=style)
    assert marked(page) == [doi]
    for raw in ('<script>alert', '<img src=x', 'onerror=alert(1)>', '<b>q', '<svg', "a<b>'c"):
        assert raw not in page, raw
    assert '&lt;script&gt;alert(2)&lt;/script&gt;' in page
    assert "href='https://doi.org/10.1111/a%3Cb%3E%27c%3Fd%23e'" in page
    assert '<script>alert(2)</script>' in saved_text(page).lower()
