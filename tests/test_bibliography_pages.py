''' Page-level tests for My bibliography (/bibliography).

    tests/test_dis_bibliography.py covers the formatting in api/dis_bibliography.py.
    These drive the page itself through Flask's test client: what the form asks and
    what it starts with, which works each choice lists, that the list is only ever
    the signed-in person's, and that nothing from a record or from the database
    reaches the page as markup or as an error message.

    The page code is taken from dis_responder with ast rather than imported
    (importing it needs a config file and a database). Every top-level function
    named bib_* and constant named BIB_* is compiled as it stands, decorators
    included, with the few things of dis_responder's own that the page leans on
    (EXTRAS), and run against the real dis_bibliography, dis_html and doi_common.
    The roster and the works are faked: nothing is read from a database. So are
    ORCID, the two DOI registrars and the clock, for "Include non-Janelia research":
    nothing here goes out to the network or waits. The tests of that choice are in
    tests/test_bibliography_outside.py, which uses the Site of this file.
'''

import ast
import html
import re
import types
from pathlib import Path
from urllib.parse import quote

import pytest

# The page needs Flask to be driven and citeproc-py to format with. A checkout
# without them skips this file instead of failing to collect.
flask = pytest.importorskip('flask')
pytest.importorskip('citeproc')
DL = pytest.importorskip('doi_common.doi_common')
if not all(hasattr(DL, name) for name in ('is_version', 'is_preprint', 'tidy_name')):
    # tests/conftest.py stands in for a doi_common that is not installed, with less
    # than this page uses: which DOI is a version is doi_common's rule, not a fake's
    pytest.skip('needs the real doi_common', allow_module_level=True)

# pylint: disable=wrong-import-position
import dis_bibliography                              # noqa: E402
import dis_html                                      # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
RESPONDER_PATH = ROOT / 'api' / 'dis_responder.py'
# What the page uses of dis_responder's own, taken as it stands
EXTRAS = ('CITATION_STYLE_LABELS', 'CFF_HINT', 'ORCID_RE', 'journal_or_preprint',
          'merge_roster_records', 'is_version', 'is_zenodo_version')
LIBRARY = 'library@example.org'
# Who the page says is asking, when it asks a registrar (dis_responder's _SOURCE_UA)
ASKING_AS = {'User-Agent': 'the page under test'}
ME = '0000-0002-1825-0097'


def _top_level_name(node):
    if isinstance(node, ast.FunctionDef):
        return node.name
    if isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name):
        return node.targets[0].id
    return ''


def _page():
    ''' The page as dis_responder defines it: compiled code, and the tree it came from '''
    tree = ast.parse(RESPONDER_PATH.read_text(encoding='utf-8'))
    picked = [node for node in tree.body
              if _top_level_name(node).lower().startswith('bib_')
              or _top_level_name(node) in EXTRAS]
    code = compile(ast.Module(body=picked, type_ignores=[]), str(RESPONDER_PATH), 'exec')
    return code, {_top_level_name(node): node for node in picked}


PAGE, PAGE_NODES = _page()


def _article(doi, when, title, **more):
    return dict({'doi': doi, 'DOI': doi, 'type': 'journal-article', 'title': [title],
                 'author': [{'given': 'Ada', 'family': 'Quill'}],
                 'container-title': ['Journal of Examples'], 'volume': '1', 'page': '1-2',
                 'published': {'date-parts': [[int(part) for part in when.split('-')]]},
                 'jrc_publishing_date': when}, **more)


PAPER_2024 = _article('10.1234/paper.2024', '2024-05-17', 'The newest paper')
PAPER_2020 = _article('10.1234/paper.2020', '2020-02-01', 'An older paper')
PREPRINT = {'doi': '10.1101/2022.01.02.522222', 'DOI': '10.1101/2022.01.02.522222',
            'type': 'posted-content', 'subtype': 'preprint',
            'title': ['A preprint about flies'], 'author': [{'given': 'Ada', 'family': 'Quill'}],
            'institution': [{'name': 'bioRxiv'}], 'publisher': 'openRxiv',
            'posted': {'date-parts': [[2022, 1, 3]]}, 'jrc_publishing_date': '2022-01-03'}
# A numbered version of an eLife article: it is a version of the article's own DOI
ELIFE_VERSION = _article('10.7554/elife.12345.2', '2023-03-03', 'A reviewed preprint, version 2',
                         relation={'is-version-of': [{'id': '10.7554/elife.12345'}]})
DATASET = {'doi': '10.25378/janelia.1234567', 'jrc_publishing_date': '2023-04-05',
           'titles': [{'title': 'Recordings of larval zebrafish'}],
           'creators': [{'givenName': 'Ada', 'familyName': 'Quill'}],
           'publisher': 'Janelia Research Campus', 'publicationYear': 2023,
           'types': {'resourceTypeGeneral': 'Dataset'}}
# The same figshare item under the DOI of one version
DATASET_V1 = dict(DATASET, doi='10.25378/janelia.1234567.v1', jrc_publishing_date='2023-04-04')
# Filed by the registrar as a report, on a preprint server doi_common knows by its prefix
MISFILED_PREPRINT = {'doi': '10.48550/arxiv.2101.00001', 'jrc_publishing_date': '2021-01-05',
                     'titles': [{'title': 'A preprint filed as a report'}],
                     'creators': [{'givenName': 'Ada', 'familyName': 'Quill'}],
                     'publisher': 'arXiv', 'publicationYear': 2021,
                     'types': {'resourceTypeGeneral': 'Report'}}
UNDATED = _article('10.1234/undated', '2019-01-01', 'A paper with no date on file',
                   jrc_publishing_date=None)
HOSTILE = _article('10.1234/a<b>"c\'d?e#f', '2018-01-01',
                   '&lt;script&gt;alert(2)&lt;/script&gt; where p &lt; 0.05 &amp; <b>q</b> > 1',
                   author=[{'given': 'Eve', 'family': '<img src=x onerror=alert(1)>Mallory'}])
WORKS = [PAPER_2020, DATASET_V1, PREPRINT, PAPER_2024, ELIFE_VERSION, DATASET]

SHOW = '/bibliography?go=1'


class Roster:                                       # pylint: disable=too-few-public-methods
    ''' DB.dis.orcid, as far as the page reads it '''
    def __init__(self, world):
        self.world = world

    def find(self, query):
        self.world.roster_reads.append(query)
        return [rec for rec in self.world.roster if rec.get('orcid') == query.get('orcid')]


class Dois:                                         # pylint: disable=too-few-public-methods
    ''' DB.dis.dois, as far as the page reads it itself: by a list of DOIs '''
    def __init__(self, world):
        self.world = world

    def find(self, query):
        self.world.held_reads.append(query)
        if self.world.held_trouble:
            raise self.world.held_trouble           # pylint: disable=raising-bad-type
        return [rec for rec in self.world.held if rec['doi'] in query['doi']['$in']]


class Answer:                                       # pylint: disable=too-few-public-methods
    ''' What a registrar sends back '''
    def __init__(self, status, body=None, headers=None):
        self.status_code, self.body, self.headers = status, body, headers or {}

    def json(self):
        if self.body is None:
            raise ValueError('not JSON')
        return self.body


class Site:                                         # pylint: disable=too-many-instance-attributes
    ''' The page behind Flask's test client, and what it is given to work with. A test
        changes the world through these attributes. '''
    def __init__(self):
        self.client = None
        self.user = {'orcid': ME, 'given': ['Ada'], 'family': ['Quill']}
        self.roster = [{'orcid': ME, 'given': ['Ada'], 'family': ['Quill'],
                        'employeeId': 'E11111'}]
        # The works found with each employee ID (None: with no employee ID)
        self.works = {'E11111': list(WORKS)}
        self.trouble = None             # raised by the works lookup
        self.roster_reads = []
        self.lookups = []               # (ORCID, employee ID) of each works lookup
        self.space = None               # the page code's own names (BIB_MOST, ...)
        # For "Include non-Janelia research": the person's ORCID record (or what reading
        # it raises), what DIS holds beyond the person's own works, and what each
        # registrar has, by DOI
        self.orcid_record = {}
        self.orcid_reads = []           # (iD, timeout) of each read of an ORCID record
        self.held = []
        self.held_trouble = None
        self.held_reads = []
        self.crossref = {}
        self.datacite = {}
        # What a registrar answers before it answers properly: an Answer, or something
        # to raise, taken one request at a time
        self.first = {'Crossref': [], 'DataCite': []}
        self.asked = []                 # (registrar, DOIs, headers, timeout) of each request
        self.now = 1000.0               # the clock, which only sleep() and a request move
        self.takes = 0.25               # seconds a request to a registrar takes
        self.slept = []

    def get_dois_for_orcid(self, oid, orc):
        self.lookups.append((oid, orc.get('employeeId')))
        if self.trouble:
            raise self.trouble                      # pylint: disable=raising-bad-type
        return iter(self.works.get(orc.get('employeeId'), []))

    def call_orcid(self, oid, timeout=10):
        self.orcid_reads.append((oid, timeout))
        if isinstance(self.orcid_record, Exception):
            raise self.orcid_record                 # pylint: disable=raising-bad-type
        return self.orcid_record

    def sleep(self, seconds):
        self.slept.append(round(seconds, 3))
        self.now += seconds

    def registrar(self, url, params=None, headers=None, timeout=None):
        ''' requests.get, for the two addresses the page asks '''
        name = {'https://api.crossref.org/works': 'Crossref',
                'https://api.datacite.org/dois': 'DataCite'}[url]
        if name == 'Crossref':
            dois = [part[len('doi:'):] for part in params['filter'].split(',')]
            size = params['rows']
        else:
            dois = re.findall(r'"([^"]+)"', params['query'])
            size = params['page[size]']
        assert size == len(dois)
        self.asked.append((name, dois, headers, timeout))
        self.now += self.takes
        if self.first[name]:
            answer = self.first[name].pop(0)
            if isinstance(answer, Exception):
                raise answer
            return answer
        if name == 'Crossref':
            return Answer(200, {'message': {'items': [self.crossref[doi] for doi in dois
                                                      if doi in self.crossref]}})
        return Answer(200, {'data': [{'attributes': self.datacite[doi]} for doi in dois
                                     if doi in self.datacite]})

    def get(self, url):
        return self.client.get(url).get_data(as_text=True)

    def show(self, **choices):
        ''' The page for a form that was sent. Without choices: as the form starts. '''
        chosen = dict({'style': 'apa', 'works': 'journal', 'noversions': '1'}, **choices)
        return self.get(SHOW + ''.join(f"&{key}={quote(value)}"
                                       for key, value in chosen.items() if value is not None))


@pytest.fixture(name='site')
def fixture_site():
    world = Site()
    namespace = {
        # what dis_responder imports
        'request': flask.request, 'make_response': flask.make_response,
        'escape': html.escape, 'quote': quote, 'callout': dis_html.callout,
        'dis_bibliography': dis_bibliography, 'DL': DL, 'LIBRARY': LIBRARY, 're': re,
        # what it imports and these tests stand in for: ORCID, the registrars, the clock
        'JRC': types.SimpleNamespace(call_orcid=world.call_orcid),
        'requests': types.SimpleNamespace(get=world.registrar),
        'time': lambda: world.now, 'sleep': world.sleep,
        # what it defines elsewhere, stood in for
        '_SOURCE_UA': ASKING_AS,
        'app': flask.Flask(__name__),
        'DB': {'dis': types.SimpleNamespace(orcid=Roster(world), dois=Dois(world))},
        'restricted': lambda arg=None: arg if callable(arg) else (lambda func: func),
        'current_user': lambda: world.user,
        'get_dois_for_orcid': world.get_dois_for_orcid,
        'endpoint_access': lambda: None,
        'generate_navbar': lambda active: f'[nav:{active}]',
        'render_template': lambda name, **kw: (f"{kw.get('navbar', '')}[title:{kw.get('title')}]"
                                               + (kw.get('html') or '')),
    }
    exec(PAGE, namespace)                                 # pylint: disable=exec-used
    world.client, world.space = namespace['app'].test_client(), namespace
    return world


def entries(page):
    ''' The text of each entry in the list on a page, in order '''
    found = re.findall(r"<span class='bib-entry'>(.*?)</span> <a class='bib-doi'", page, re.S)
    return [html.unescape(re.sub(r'<[^>]+>', '', entry)) for entry in found]


def titles(page):
    ''' Which of the made-up works a page lists, by a word of each title, in order '''
    known = {'newest': 'newest', 'older': 'older', 'flies': 'preprint', 'version 2': 'elife.2',
             'zebrafish': 'dataset', 'filed as': 'misfiled', 'no date': 'undated'}
    out = []
    for entry in entries(page):
        out.extend(name for word, name in known.items() if word in entry.lower())
    return out


def saved_text(page):
    ''' What Download saves and Copy gives a plain box '''
    return html.unescape(re.search(r"<pre id='bib_text' hidden>(.*?)</pre>", page, re.S).group(1))


def selected(page, name):
    ''' The value of a pulldown's selected option or of a checked radio button '''
    if name == 'style':
        return re.findall(r"<option value='(\w+)' selected>", page)
    return re.findall(rf"name='{name}' id='\w+' value='(\w+)' checked", page)


def ticked(page):
    return bool(re.search(r"id='noversions' name='noversions' value='1' checked", page))


# --- the form ----------------------------------------------------------------

def test_the_page_is_under_tools_and_asks_for_a_sign_in():
    assert dis_html.NAV['Tools']['My bibliography'] == 'bibliography'
    route = PAGE_NODES['bib_show']
    decorators = [ast.unparse(node) for node in route.decorator_list]
    assert decorators == ["app.route('/bibliography')", 'restricted']


def test_a_first_visit_is_the_form_alone_as_it_starts(site):
    page = site.get('/bibliography')
    assert page.startswith('[nav:Tools][title:My bibliography]')
    # The styles of the Copy citation button, in its order, the first one chosen; then
    # the style only this page has
    assert re.findall(r"<option value='(\w+)'", page) == ['apa', 'ama', 'nature', 'cell',
                                                         'chicago', 'jmla']
    assert re.findall(r"<option [^>]*>([^<]+)</option>", page) == [
        'APA (7th)', 'AMA (11th)', 'Nature', 'Cell', 'Chicago (author-date)',
        'JMLA (Medical Library Association)']
    assert selected(page, 'style') == ['apa']
    assert selected(page, 'works') == ['journal']
    assert re.findall(r"name='works' id='\w+' value='(\w+)'", page) == ['journal', 'all']
    # Exclude versions starts ticked
    assert ticked(page) and '>Exclude versions</label>' in page
    assert "method='get' action='/bibliography'" in page
    # Nothing is looked up, and nothing is listed, until the form is sent
    assert 'bib_list' not in page and not site.lookups and not site.roster_reads


def test_the_form_comes_back_as_it_was_sent(site):
    page = site.show(style='nature', works='all', noversions=None)
    assert selected(page, 'style') == ['nature']
    assert selected(page, 'works') == ['all']
    # A box that was cleared stays cleared: only a first visit ticks it
    assert not ticked(page)
    assert ticked(site.show(style='cell'))


def test_a_style_or_a_choice_that_is_not_on_offer_falls_back_to_the_first(site):
    page = site.show(style='vancouver', works='everything')
    assert selected(page, 'style') == ['apa'] and selected(page, 'works') == ['journal']
    assert titles(page) == ['newest', 'preprint', 'older']


def test_choices_without_the_forms_marker_only_fill_the_form(site):
    page = site.get('/bibliography?style=cell&works=all')
    assert selected(page, 'style') == ['cell'] and selected(page, 'works') == ['all']
    assert ticked(page) and 'bib_list' not in page and not site.lookups


# --- which works ---------------------------------------------------------------

def test_journal_articles_and_preprints_without_versions_newest_first(site):
    page = site.show()
    assert titles(page) == ['newest', 'preprint', 'older']
    assert '3 works in APA (7th) style, newest first.' in page
    assert '3 more are on file for you and left out by the choices above.' in page


def test_all_works_adds_what_is_not_an_article_or_a_preprint(site):
    page = site.show(works='all')
    assert titles(page) == ['newest', 'dataset', 'preprint', 'older']
    assert '4 works in APA (7th) style' in page
    assert '2 more are on file for you and left out' in page


def test_versions_are_listed_when_the_box_is_cleared(site):
    assert titles(site.show(noversions=None)) == ['newest', 'elife.2', 'preprint', 'older']
    page = site.show(works='all', noversions=None)
    assert titles(page) == ['newest', 'dataset', 'dataset', 'elife.2', 'preprint', 'older']
    assert '6 works in APA (7th) style, newest first.' in page
    assert 'left out' not in page


def test_a_preprint_the_registrar_filed_as_something_else_counts_as_one(site):
    site.works['E11111'].append(MISFILED_PREPRINT)
    page = site.show(style='chicago')
    assert titles(page) == ['newest', 'preprint', 'misfiled', 'older']
    assert any('Preprint, arXiv' in entry for entry in entries(page))


def test_a_work_with_no_date_on_file_goes_last(site):
    site.works['E11111'].insert(0, UNDATED)
    assert titles(site.show()) == ['newest', 'preprint', 'older', 'undated']


def test_one_work(site):
    site.works['E11111'] = [PAPER_2024]
    page = site.show()
    assert '1 work in APA (7th) style, newest first.' in page and 'left out' not in page
    site.works['E11111'] = [PAPER_2024, DATASET]
    assert '1 more is on file for you and left out by the choices above.' in site.show()


# --- the list ------------------------------------------------------------------

def test_the_list_is_formatted_in_the_style_chosen(site):
    assert entries(site.show())[0] == ('Quill, A. (2024). The newest paper. Journal of '
                                       'Examples, 1, 1–2. https://doi.org/10.1234/paper.2024')
    assert entries(site.show(style='nature'))[0] == ('Quill, A. The newest paper. Journal of '
                                                     'Examples 1, 1–2 (2024).')
    page = site.show()
    assert "<span class='bib-entry'>Quill, A. (2024). The newest paper. <i>Journal of " \
           "Examples</i>, <i>1</i>, 1–2." in page


@pytest.mark.parametrize('style, tag, first', [
    ('ama', 'ol', '1. Quill A.'), ('nature', 'ol', '1. Quill, A.'), ('cell', 'ol', '1. Quill, A.'),
    ('jmla', 'ol', '1. Quill A.'), ('apa', 'div', 'Quill, A.'), ('chicago', 'div', 'Quill, Ada.')])
def test_a_style_that_numbers_its_entries_gets_a_numbered_list(site, style, tag, first):
    page = site.show(style=style)
    opening = ("<ol id='bib_list' class='bib-list' start='1'>" if tag == 'ol'
               else "<div id='bib_list' class='bib-list'>")
    assert opening in page
    assert page.count("<li class='bib-row'>") == (3 if tag == 'ol' else 0)
    # The number is the list's, not part of an entry
    assert not re.match(r'\d', entries(page)[0])
    assert saved_text(page).startswith(first)


def test_what_is_saved_is_the_list_as_text(site):
    page = site.show(works='all')
    listed = entries(page)
    assert saved_text(page) == '\n\n'.join(listed) + '\n'
    numbered = site.show(style='nature', works='all')
    assert saved_text(numbered) == '\n\n'.join(
        f"{number}. {entry}" for number, entry in enumerate(entries(numbered), 1)) + '\n'


def test_the_list_can_be_copied_and_downloaded(site):
    page = site.show()
    assert "id='bib_copy' onclick='bibCopy()'>Copy</button>" in page
    assert "id='bib_download' onclick='bibDownload()'>Download</button>" in page
    assert "type='button' class='btn btn-secondary btn-sm' id='bib_copy'" in page
    for function in ('bibCopy', 'bibDownload', 'bibText', 'bibHtml'):
        assert f'function {function}(' in page
    # Each entry links to the work's own page, beside the entry and not in it
    assert page.count("class='bib-doi' href='/doiui/") == 3
    assert "href='/doiui/10.1234/paper.2024'" in page
    assert "<a href='/mypapers'>" in page


def test_a_list_of_ordinary_length_is_one_page(site):
    assert site.space['BIB_MOST'] == 1000
    page = site.show(works='all', noversions=None)
    assert 'bib-pager' not in page and 'from=' not in page


def test_a_long_list_is_shown_so_many_works_at_a_time(site):
    site.space['BIB_MOST'] = 2
    page = site.show()
    assert titles(page) == ['newest', 'preprint']
    assert 'Works 1 to 2 of 3 in APA (7th) style, newest first.' in page
    assert '3 more are on file for you and left out by the choices above.' in page
    # Said above the list and below it, with the way on
    assert page.count("class='bib-pager'") == 2
    assert 'A list this long is shown 2 works at a time, and Copy and Download take the ' \
           'works shown.' in page
    onward = '/bibliography?go=1&amp;style=apa&amp;works=journal&amp;noversions=1&amp;from=3'
    assert page.count(f"<a href='{onward}'>Next 1 &rsaquo;</a>") == 2
    assert 'Previous' not in page
    # The rest: the address the link gives
    rest = site.get(html.unescape(onward))
    assert titles(rest) == ['older']
    assert 'Work 3 of 3 in APA (7th) style, newest first.' in rest
    back = '/bibliography?go=1&amp;style=apa&amp;works=journal&amp;noversions=1'
    assert f"<a href='{back}'>&lsaquo; Previous 2</a>" in rest and 'Next' not in rest
    assert saved_text(rest) == entries(rest)[0] + '\n'


def test_a_long_list_keeps_the_choices_and_its_numbers_from_page_to_page(site):
    site.space['BIB_MOST'] = 2
    first = site.show(style='nature', works='all', noversions=None)
    assert titles(first) == ['newest', 'dataset']
    assert 'Works 1 to 2 of 6 in Nature style' in first
    onward = '/bibliography?go=1&amp;style=nature&amp;works=all&amp;from=3'
    assert f"<a href='{onward}'>Next 2 &rsaquo;</a>" in first
    second = site.get(html.unescape(onward))
    assert titles(second) == ['dataset', 'elife.2']
    assert 'Works 3 to 4 of 6 in Nature style' in second
    assert "<ol id='bib_list' class='bib-list' start='3'>" in second
    assert saved_text(second).startswith('3. Quill, A. Recordings of larval zebrafish.')
    assert '\n\n4. Quill, A. A reviewed preprint, version 2.' in saved_text(second)
    assert selected(second, 'style') == ['nature'] and selected(second, 'works') == ['all']
    assert not ticked(second)
    assert "from=1'" not in second and "&amp;from=5'>Next 2 &rsaquo;" in second
    # Sent again, the form starts from the first work
    assert "name='from'" not in second


@pytest.mark.parametrize('asked', ['2', '4', '99', '0', '-5', 'abc', ''])
def test_a_page_starts_where_one_does_and_nowhere_else(site, asked):
    site.space['BIB_MOST'] = 2
    page = site.get(f'{SHOW}&style=apa&works=journal&noversions=1&from={asked}')
    # 4 is the second work of the second page; everything else here is the first page
    assert titles(page) == (['older'] if asked == '4' else ['newest', 'preprint'])


def test_the_page_is_not_stored(site):
    for url in ('/bibliography', SHOW):
        assert site.client.get(url).headers['Cache-Control'] == 'no-store'


# --- whose works ---------------------------------------------------------------

def test_the_list_is_the_signed_in_persons_whatever_the_request_names(site):
    other = '0000-0001-5109-3700'
    site.roster.append({'orcid': other, 'given': ['Bo'], 'family': ['Reyes'],
                        'employeeId': 'E22222'})
    site.works['E22222'] = [_article('10.1234/theirs', '2025-01-01', 'Somebody else')]
    for extra in (f'&orcid={other}', f'&oid={other}', '&employeeId=E22222', '&user=E22222'):
        page = site.get(SHOW + '&noversions=1' + extra)
        assert titles(page) == ['newest', 'preprint', 'older']
        assert 'Somebody else' not in page
    assert {oid for oid, _ in site.lookups} == {ME}
    assert all(query == {'orcid': ME} for query in site.roster_reads)


def test_every_employee_id_is_searched_and_a_work_is_listed_once(site):
    # One person written twice in the roster, with an employee ID on each record
    site.roster.append({'orcid': ME, 'given': ['Ada B.'], 'family': ['Quill '],
                        'employeeId': 'E33333'})
    earlier = _article('10.1234/earlier', '2015-06-01', 'An older paper, earlier still')
    site.works['E33333'] = [PAPER_2024, earlier]
    page = site.show()
    assert site.lookups == [(ME, 'E11111'), (ME, 'E33333')]
    assert titles(page) == ['newest', 'preprint', 'older', 'older']
    assert page.count('The newest paper') == 2          # once in the list, once in the text


def test_someone_with_no_employee_id_is_still_looked_up(site):
    site.roster = [{'orcid': ME, 'given': ['Ada'], 'family': ['Quill']}]
    site.works = {None: [PAPER_2024]}
    assert titles(site.show()) == ['newest']
    assert site.lookups == [(ME, None)]


def test_an_employee_id_is_never_on_the_page(site):
    for page in (site.get('/bibliography'), site.show(works='all', noversions=None)):
        assert 'E11111' not in page


def test_no_author_record_is_said_and_nothing_is_listed(site):
    site.roster = []
    page = site.show()
    assert 'We have no author record for the ORCiD you are signed in with' in page
    assert LIBRARY in page and "class='callout callout-warning'" in page
    assert 'bib_list' not in page and not site.lookups
    # The form is still there, with what was chosen
    assert "id='bib_form'" in page


def test_a_signed_in_person_without_an_orcid_is_not_looked_up(site):
    site.user = {'given': ['Ada'], 'family': ['Quill']}
    page = site.show()
    assert 'We have no author record' in page
    assert not site.roster_reads and not site.lookups


def test_an_orcid_two_people_share_lists_nobodys_works(site):
    site.roster.append({'orcid': ME, 'given': ['Bo'], 'family': ['Reyes'],
                        'employeeId': 'E22222'})
    page = site.show()
    assert 'Our records put more than one person on your ORCiD' in page
    assert "class='callout callout-error'" in page
    assert 'bib_list' not in page and not site.lookups
    assert 'Reyes' not in page and 'E22222' not in page


# --- nothing to list, and trouble ------------------------------------------------

def test_no_works_on_file(site):
    site.works = {}
    page = site.show()
    assert 'We have no works on file for you yet.' in page and LIBRARY in page
    assert 'bib_list' not in page and "id='bib_form'" in page


def test_works_on_file_and_none_that_fits(site):
    site.works['E11111'] = [DATASET, DATASET_V1]
    page = site.show()
    assert 'None of the 2 works on file for you fits these choices.' in page
    assert 'bib_list' not in page
    site.works['E11111'] = [DATASET]
    assert 'None of the 1 work on file for you fits these choices.' in site.show()


def test_a_work_the_style_cannot_take_is_listed_plainly_and_named(site, monkeypatch):
    real = dis_bibliography._render                 # pylint: disable=protected-access

    def render(style, item):
        if item['id'] == PREPRINT['doi']:
            raise ValueError('no')
        return real(style, item)
    monkeypatch.setattr(dis_bibliography, '_render', render)
    dis_bibliography._entry.cache_clear()           # pylint: disable=protected-access
    try:
        page = site.show()
    finally:
        dis_bibliography._entry.cache_clear()       # pylint: disable=protected-access
    assert titles(page) == ['newest', 'preprint', 'older']
    assert '1 of these could not be put in APA (7th) style, and is listed in a plain form' in page
    assert f"<li>{PREPRINT['doi']}</li>" in page
    assert entries(page)[1] == ('Ada Quill. (2022). A preprint about flies. bioRxiv. '
                                'https://doi.org/10.1101/2022.01.02.522222')


def test_a_server_without_the_formatter_says_so(site, monkeypatch):
    monkeypatch.setattr(dis_bibliography, 'CitationStylesStyle', None)
    page = site.show()
    assert 'The citation formatter (citeproc-py) is not installed on this server' in page
    assert "class='callout callout-error'" in page
    assert 'bib_list' not in page and "id='bib_form'" in page


def test_a_database_error_is_not_shown(site, capsys):
    site.trouble = RuntimeError("query {'jrc_author': 'E11111'} failed at db.example.org")
    page = site.show()
    assert 'Unexpected error; it has been logged. Please try again.' in page
    assert 'E11111' not in page and 'db.example.org' not in page and 'jrc_author' not in page
    assert 'bib_list' not in page and "id='bib_form'" in page
    logged = capsys.readouterr().out
    assert 'My bibliography failed: RuntimeError' in logged and 'E11111' not in logged


# --- what is in a record cannot become markup -------------------------------------

@pytest.mark.parametrize('style', ['apa', 'ama', 'nature', 'cell', 'chicago', 'jmla'])
def test_text_from_a_record_is_escaped_everywhere_on_the_page(site, style):
    site.works['E11111'] = [HOSTILE, PAPER_2024]
    page = site.show(style=style)
    assert titles(page) == ['newest'] and len(entries(page)) == 2
    for raw in ('<script>alert', '<img', 'onerror=alert(1)>', '<b>q'):
        assert raw not in page, raw
    assert '&lt;script&gt;alert(2)&lt;/script&gt;' in page
    # In the entry, in the text that is saved, and in the link beside the entry
    assert '<script>alert(2)</script>' in entries(page)[1].lower()
    assert '<script>alert(2)</script>' in saved_text(page).lower()
    assert "href='/doiui/10.1234/a%3Cb%3E%22c%27d%3Fe%23f'" in page


def test_a_work_listed_plainly_is_escaped_too(site, monkeypatch):
    def render(style, item):
        raise ValueError('no')
    monkeypatch.setattr(dis_bibliography, '_render', render)
    dis_bibliography._entry.cache_clear()           # pylint: disable=protected-access
    site.works['E11111'] = [HOSTILE]
    try:
        page = site.show()
    finally:
        dis_bibliography._entry.cache_clear()       # pylint: disable=protected-access
    for raw in ('<script>alert', '<img', '<b>q', '10.1234/a<b>'):
        assert raw not in page, raw
    # Named in the warning, escaped there as well
    assert '<li>10.1234/a&lt;b&gt;&quot;c&#x27;d?e#f</li>' in page
    assert '<script>alert(2)</script>' in entries(page)[0]
