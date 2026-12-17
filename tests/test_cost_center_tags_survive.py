''' A cost center tag survives the programs that rewrite a DOI's tag list.

    A cost center is a jrc_tag entry {name, code: {code, active}, type:
    "cost_center"}, put there by a curator on the Curate tab. Two programs
    replace a DOI's whole tag list rather than add to it:

      utility/bin/update_tags.py   run by a librarian, who picks from a
        checklist of the tags the DOI's authors give it, and with --auto,
        which takes them all. Either way every entry is built from its name:
        a supervisory organization's code when the name is one, else type
        "affiliation" with no code. Before the guard, --auto wrote a cost
        center back with no code and the wrong type, and a librarian's save
        dropped it, since it is not on the checklist.
      etl/bin/convert_tag_codes.py   the migration that gave every entry one
        shape. Re-run, it would call a cost center a supervisory organization
        because its code is a dict.

    Both now carry a cost center entry over exactly as stored. The programs
    are compiled from source with everything outside them faked: no database,
    no People service, no prompt. Every name here is made up.
'''

import copy
import sys
import types
from pathlib import Path
from types import SimpleNamespace

import pytest

# The programs are compiled into bare modules, whose members pylint cannot see.
# pylint: disable=no-member

ROOT = Path(__file__).resolve().parents[1]
UPDATE_TAGS = ROOT / 'utility' / 'bin' / 'update_tags.py'
CONVERT = ROOT / 'etl' / 'bin' / 'convert_tag_codes.py'
STUBBED = ('colorama', 'inquirer', 'inquirer.themes', 'tqdm', 'jrc_common',
           'jrc_common.jrc_common', 'doi_common', 'doi_common.doi_common',
           'jrc_email', 'jrc_email.jrc_email')

LAB = {'name': 'Doe Lab', 'code': {'code': '000001', 'active': True}, 'type': 'suporg'}
CENTER = {'name': 'Shared Widgets', 'code': {'code': 'CC99999', 'active': True},
          'type': 'cost_center'}
SUPORG = {'Doe Lab': {'code': '000001', 'active': True},
          'Core Team': {'code': '000002', 'active': True}}
AUTHORS = [{'janelian': True, 'given': 'Jane', 'family': 'Doe', 'group': 'Doe Lab',
            'employeeId': 'E1', 'tags': ['Doe Lab', 'Shared Widgets']}]


class FakeDois:
    ''' The dois collection, as far as the two programs use it. '''

    def __init__(self, docs=None):
        self.docs = docs or []
        self.written = []

    def count_documents(self, _query):
        return len(self.docs)

    def find(self, _query):
        return copy.deepcopy(self.docs)

    def update_one(self, query, change):
        self.written.append((query, change))
        return SimpleNamespace(matched_count=1)


@pytest.fixture(name='stubs')
def fixture_stubs():
    ''' Stand-ins for what the programs import, put back afterwards so no
        other test file meets them.
    '''
    saved = {name: sys.modules.get(name) for name in STUBBED}
    for name in STUBBED:
        sys.modules[name] = types.ModuleType(name)
    blank = SimpleNamespace(RED='', BLACK='', LIGHTYELLOW_EX='', RESET_ALL='')
    sys.modules['colorama'].Fore = sys.modules['colorama'].Back = blank
    sys.modules['colorama'].Style = blank
    sys.modules['inquirer.themes'].BlueComposure = lambda: None
    sys.modules['tqdm'].tqdm = lambda rows, **kwargs: rows
    yield sys.modules
    for name, module in saved.items():
        if module is None:
            sys.modules.pop(name, None)
        else:
            sys.modules[name] = module


def _load(script):
    module = types.ModuleType(script.stem)
    module.__file__ = str(script)
    exec(compile(script.read_text(encoding='utf-8'), str(script), 'exec'),  # pylint: disable=W0122
         module.__dict__)
    module.LOGGER = SimpleNamespace(warning=lambda *a: None, info=lambda *a: None,
                                    debug=lambda *a: None)
    return module


def _tagger(stubs, auto, checked=None, additional=()):
    ''' update_tags.py ready to tag one DOI.
        Keyword arguments:
          auto: run as --auto
          checked: what the librarian leaves checked; None takes the defaults
          additional: organizations the librarian adds at the second prompt
    '''
    inquirer = stubs['inquirer']
    asked = {}

    def checkbox(name, **kwargs):
        asked[name] = kwargs
        return name
    inquirer.Checkbox = checkbox
    inquirer.List = lambda name, **kwargs: name

    def prompt(quest, theme=None):                             # pylint: disable=W0613
        if quest == ['checklist']:
            # The second prompt: which organizations to add
            return {'checklist': list(additional)}
        picked = asked['checklist']['default'] if checked is None else \
            [label for label in asked['checklist']['choices']
             if asked['checklist']['choices'][label] in checked]
        return {'checklist': picked, 'additional': 'Yes' if additional else 'No',
                'newsletter': 'No'}
    inquirer.prompt = prompt
    module = _load(UPDATE_TAGS)
    module.ARG = SimpleNamespace(AUTO=auto, WRITE=True, VERBOSE=False)
    module.DIS = {'default_tags': []}
    module.SUPORG.update(SUPORG)
    dois = FakeDois()
    module.DB['dis'] = SimpleNamespace(dois=dois, orcid=None, suporg=None)
    module.DL.get_author_details = lambda rec, coll: copy.deepcopy(AUTHORS)
    module.DL.get_title = lambda rec: 'An example'
    module.DL.get_supervisory_orgs = lambda coll=None: dict(SUPORG)
    module.JRC.call_people_by_id = lambda eid: {'affiliations': ['Doe Lab', 'Shared Widgets']}
    return module, dois


def _record(*tags):
    return {'doi': '10.0000/example.1', 'jrc_tag': [copy.deepcopy(tag) for tag in tags]}


def _written(dois):
    (query, change), = dois.written
    assert query == {'doi': '10.0000/example.1'} and list(change) == ['$set']
    return change['$set']['jrc_tag']


# -----------------------------------------------------------------------------
# update_tags.py

@pytest.mark.parametrize('auto', [True, False])
def test_a_cost_center_tag_is_written_back_exactly_as_it_was(stubs, auto, capsys):
    ''' Before the guard: --auto wrote {"name": "Shared Widgets", "code":
        None, "type": "affiliation"}, and a librarian's save wrote the lab
        alone.
    '''
    module, dois = _tagger(stubs, auto)
    module.update_single_doi(_record(LAB, CENTER))
    capsys.readouterr()
    assert _written(dois) == [LAB, CENTER]


def test_the_cost_center_is_not_on_the_librarians_checklist(stubs, capsys):
    ''' It is kept, not offered: this program tags by author. '''
    module, dois = _tagger(stubs, auto=False, checked=[])
    seen = {}
    real = stubs['inquirer'].Checkbox
    stubs['inquirer'].Checkbox = lambda name, **kw: seen.update(kw) or real(name, **kw)
    module.update_single_doi(_record(LAB, CENTER))
    capsys.readouterr()
    assert list(seen['choices'].values()) == ['Doe Lab']
    # Nothing checked means the tag list is not written at all, so the cost
    # center stays where it is.
    assert not dois.written


def test_unchecking_every_author_tag_but_adding_one_keeps_the_cost_center(stubs, capsys):
    module, dois = _tagger(stubs, auto=False, checked=[], additional=['Core Team'])
    module.update_single_doi(_record(LAB, CENTER))
    capsys.readouterr()
    assert _written(dois) == [
        {'name': 'Core Team', 'code': {'code': '000002', 'active': True}, 'type': 'suporg'},
        CENTER]


def test_the_cost_center_is_not_counted_as_a_tag_the_run_added(stubs, capsys):
    module, _ = _tagger(stubs, auto=True)
    module.update_single_doi(_record(CENTER))
    capsys.readouterr()
    assert module.COUNT['tags_added'] == 1, 'the lab, from the author; not the cost center'
    assert module.MSG == [('10.0000/example.1', 'Doe Lab')]


@pytest.mark.parametrize('auto', [True, False])
def test_a_doi_with_no_cost_center_is_tagged_as_it_always_was(stubs, auto, capsys):
    ''' The guard changes nothing else: an affiliation tag already on the DOI
        is rebuilt from its name under --auto, and dropped from a librarian's
        save when it is not on the checklist, exactly as before.
    '''
    other = {'name': 'Old Team', 'code': None, 'type': 'affiliation'}
    module, dois = _tagger(stubs, auto)
    module.update_single_doi(_record(LAB, other))
    capsys.readouterr()
    assert _written(dois) == ([LAB, other] if auto else [LAB])


def test_a_chosen_tag_with_the_cost_centers_name_gives_way_to_it(stubs):
    ''' Tags go by name, and the name is on the DOI already. '''
    module, _ = _tagger(stubs, auto=True)
    rebuilt = {'name': 'Shared Widgets', 'code': None, 'type': 'affiliation'}
    payload = {'jrc_tag': [copy.deepcopy(LAB), rebuilt]}
    module.keep_cost_centers(_record(LAB, CENTER), payload)
    assert payload['jrc_tag'] == [LAB, CENTER]


def test_nothing_is_kept_where_there_is_nothing_to_keep(stubs):
    module, _ = _tagger(stubs, auto=True)
    payload = {'jrc_tag': [copy.deepcopy(LAB)]}
    module.keep_cost_centers(_record(LAB), payload)
    module.keep_cost_centers({'doi': '10.0000/example.1'}, payload)
    module.keep_cost_centers({'doi': '10.0000/example.1', 'jrc_tag': None}, payload)
    assert payload == {'jrc_tag': [LAB]}
    # A payload that leaves the tags alone gains no tag list on their account.
    newsletter = {'jrc_newsletter': '2026-12-16'}
    module.keep_cost_centers(_record(LAB, CENTER), newsletter)
    assert newsletter == {'jrc_newsletter': '2026-12-16'}


def test_adding_one_tag_by_name_keeps_the_rest_of_the_list(stubs):
    ''' --tag appends to the entries as they are; it never built them anew. '''
    module, dois = _tagger(stubs, auto=False)
    module.ARG = SimpleNamespace(AUTO=False, WRITE=True, VERBOSE=False, TAG='Core Team',
                                 ACKNOWLEDGE=None)
    module.tag_single_doi(_record(LAB, CENTER), 'jrc_tag')
    assert _written(dois) == [
        LAB, CENTER,
        {'name': 'Core Team', 'code': {'code': '000002', 'active': True}, 'type': 'suporg'}]


# -----------------------------------------------------------------------------
# convert_tag_codes.py

def _converter(stubs, docs, write=True):                       # pylint: disable=W0613
    module = _load(CONVERT)
    module.ARG = SimpleNamespace(WRITE=write, MANIFOLD='prod')
    module.SUPORG = dict(SUPORG)
    dois = FakeDois(docs)
    module.DB['dis'] = SimpleNamespace(dois=dois)
    return module, dois


def test_the_migration_leaves_a_cost_center_as_it_is(stubs, capsys):
    ''' Its rule is "a dict code means suporg", which is true of every entry
        but this one.
    '''
    stale = {'name': 'Core Team', 'code': None, 'type': 'affiliation'}
    module, dois = _converter(stubs, [_record(stale, CENTER)])
    module.processing()
    out = capsys.readouterr().out
    assert _written(dois) == [
        {'name': 'Core Team', 'code': {'code': '000002', 'active': True}, 'type': 'suporg'},
        CENTER]
    assert 'Cost centers kept:      1' in out


def test_a_doi_whose_only_tags_are_cost_centers_is_not_written(stubs, capsys):
    module, dois = _converter(stubs, [_record(CENTER), _record(LAB, CENTER)])
    module.processing()
    capsys.readouterr()
    assert not dois.written
    assert module.COUNT['cost_centers'] == 2 and module.COUNT['dois_processed'] == 0


# -----------------------------------------------------------------------------
# One word for the type

def test_every_program_that_knows_the_type_spells_it_the_same():
    spelled = "COST_CENTER_TYPE = 'cost_center'"
    for rel in ('api/dis_responder.py', 'utility/bin/update_tags.py',
                'etl/bin/convert_tag_codes.py', 'sync/bin/sync_cost_centers.py'):
        assert spelled in (ROOT / rel).read_text(encoding='utf-8'), rel
