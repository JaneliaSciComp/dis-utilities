''' Cost centers: keeping the cost_center collection in step with the list on
    the configuration system (sync/bin/sync_cost_centers.py).

    The Curate tab offers a cost center for tagging a DOI only when it is at
    Janelia, active, not a placeholder, and says something a supervisory
    organization or a project does not. A cost center a curator adds becomes
    a tag on the DOI, under its name.
    What these tests hold in place: which cost centers are kept; when one is
    taken to be a placeholder, an ignored organization's, a lab's, or an
    organization's or project's namesake, and when it is not;
    that a change of name or status is followed and a vanished cost center is
    closed and never deleted; that a damaged list or an unreadable roster
    stops the run before anything is written; that a dry run writes
    nothing and sends nothing; and that the DOIs are only read, to report the
    tags that still go by a name a cost center has lost.

    The program is compiled from source into a fresh module for every test, as
    conftest.py does for update_dois. Every name here is made up.
'''

import re
import types
from pathlib import Path
from types import SimpleNamespace

import pytest

from test_github_accounts import QuietLogger

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / 'sync' / 'bin' / 'sync_cost_centers.py'
JANELIA = 'Janelia Research Campus'


class FakeCollection:
    ''' A collection, as far as the program reads and writes it. '''

    def __init__(self, docs=None):
        self.docs = docs or []
        self.indexes = []
        self.inserted = []
        self.updates = []
        self.queries = []

    def find(self, query, _proj=None):
        self.queries.append(query)
        return [dict(doc) for doc in self.docs]

    def aggregate(self, pipeline):
        self.queries.append(pipeline)
        return [dict(doc) for doc in self.docs]

    def create_index(self, field, **options):
        self.indexes.append((field, options))

    def insert_one(self, doc):
        self.inserted.append(doc)

    def update_one(self, query, update):
        self.updates.append((query, update))


def _entry(name, status='A', location=JANELIA):
    ''' One cost center as the list gives it. '''
    return {'organization': name, 'status': status, 'location': location,
            'address': '1 Main Street', 'city': 'Anytown', 'state': 'VA', 'zip': '00000',
            'country': 'United States of America'}


LISTED = {
    'CC10010': _entry('Jane Doe'),                           # heads Jane Doe Lab
    'CC10020': _entry('Robert Smith - Janelia'),             # heads Bob Smith Lab
    'CC10030': _entry('Media  Prep '),                       # an organization's name
    'CC10040': _entry('Fly Light'),                          # FlyLight, near enough
    'CC10050': _entry('Ada Byron'),                          # a person with no lab
    'CC10060': _entry('Project Team Fellow - Jane Doe'),     # a title and a name
    'CC10070': _entry('Shared Instrument Fund'),
    'CC10080': _entry('Old Program', status='I'),
    'CC10090': _entry('TBD Labs_Biology'),                   # a placeholder
    'CC10100': _entry('Campus  Guests'),                     # an ignored organization
    'CC20010': _entry('Headquarters Janelia Support', location='Headquarters'),
}
SUPORGS = ['Jane Doe Lab', 'Bob Smith Lab', 'Media Prep', 'FlyLight', 'Scientific Computing']
IGNORED = ['Campus Guests', 'Grounds Crew']
# The project map: a project under its own name, and another name for it
PROJECTS = [('Widget Atlas Team', 'Widget Atlas Team'), ('Widget Atlas', 'Widget Atlas Team'),
            ('Gadget Survey', 'Gadget Survey')]
ROSTER = [
    {'given': ['Jane'], 'family': ['Doe'], 'group': 'Jane Doe Lab'},
    {'given': ['Robert', 'Bob'], 'family': ['Smith'], 'group': 'Bob Smith Lab'},
    {'given': ['Ada'], 'family': ['Byron'], 'group': 'Scientific Computing'},
]


@pytest.fixture(name='sync')
def fixture_sync():
    ''' sync_cost_centers compiled fresh, with a quiet logger, a dry run, the
        list above, and a database that holds the organizations and the roster
        above and no cost centers.
    '''
    module = types.ModuleType('sync_cost_centers')
    module.__file__ = str(SCRIPT)
    exec(compile(SCRIPT.read_text(encoding='utf-8'), str(SCRIPT), 'exec'),  # pylint: disable=W0122
         module.__dict__)
    module.LOGGER = QuietLogger()
    module.ARG = SimpleNamespace(WRITE=False, TEST=False, MANIFOLD='prod')
    module.read_list = lambda: dict(LISTED)
    module.DB['dis'] = SimpleNamespace(                # pylint: disable=no-member
        suporg=FakeCollection([{'name': name} for name in SUPORGS]),
        orcid=FakeCollection(ROSTER),
        to_ignore=FakeCollection([{'type': 'group', 'key': name} for name in IGNORED]),
        project_map=FakeCollection([{'name': name, 'project': project}
                                    for name, project in PROJECTS]),
        dois=FakeCollection(),
        cost_center=FakeCollection())
    sent = module.sent = []
    module.real_email = module.generate_email          # pylint: disable=no-member
    module.generate_email = lambda: sent.append(True)
    return module


def _index(sync, suporgs=None, roster=None, ignored=None, projects=None):
    return sync.name_index(SUPORGS if suporgs is None else suporgs,
                           sync.lab_heads(ROSTER if roster is None else roster),
                           IGNORED if ignored is None else ignored,
                           PROJECTS if projects is None else projects)


def _stored(sync):
    ''' The collection as a first run would have left it. '''
    target = sync.wanted(sync.janelia_centers(LISTED), _index(sync))
    return [dict(doc) for doc in target.values()]


# -----------------------------------------------------------------------------
# Which cost centers are kept

def test_only_cost_centers_at_janelia_are_kept(sync):
    found = sync.janelia_centers(LISTED)
    assert 'CC20010' not in found
    assert len(found) == 10


def test_an_inactive_cost_center_is_kept_as_inactive(sync):
    found = sync.janelia_centers(LISTED)
    assert found['CC10080'] == {'name': 'Old Program', 'active': False}
    assert found['CC10070']['active'] is True


def test_stray_spaces_are_taken_out_of_a_name(sync):
    assert sync.janelia_centers(LISTED)['CC10030']['name'] == 'Media Prep'


@pytest.mark.parametrize('config', [
    None, {},
    {'CC1': 'not a cost center'},
    {'CC1': _entry('')},
    {'CC1': {'location': JANELIA, 'status': 'A'}},
    {' ': _entry('No code')},
])
def test_an_entry_that_is_not_a_cost_center_is_passed_over(sync, config):
    assert not sync.janelia_centers(config)


def test_any_status_but_active_is_inactive(sync):
    found = sync.janelia_centers({'CC1': _entry('A', status=''), 'CC2': _entry('B', status='a'),
                                  'CC3': {'organization': 'C', 'location': JANELIA}})
    assert [rec['active'] for rec in found.values()] == [False, False, False]


# -----------------------------------------------------------------------------
# Comparing names

@pytest.mark.parametrize('one, other', [
    ('Fly Light', 'FlyLight'),
    ('Stem Cell & Primary Culture', 'Stem Cell and Primary Culture'),
    ('MEDIA PREP', 'Media Prep'),
    ('Café Operations', 'Cafe operations'),
    ('Cryo-EM', 'CryoEM'),
])
def test_two_spellings_of_one_name_are_the_same_name(sync, one, other):
    assert sync.squash(one) == sync.squash(other)


def test_different_names_stay_different(sync):
    assert sync.squash('Media Prep') != sync.squash('Media Prep 2')
    assert sync.squash('Molecular Biology') != sync.squash('Molecular Genomics')


@pytest.mark.parametrize('name', [
    'Jane Doe',
    'Jane Doe - Janelia',
    'Jane Doe-Janelia',
    'Jane Doe – Janelia',
    'Jane Doe ¿ Janelia',
    'Jane Doe - Janelia Research Campus',
    'Jane Doe (Biology)',
    'Jane Doe - Janelia (closed)',
    '  JANE   DOE  ',
])
def test_what_follows_a_persons_name_is_taken_off(sync, name):
    assert sync.person_part(name) == 'jane doe'


def test_a_hyphen_inside_a_name_stays(sync):
    assert sync.person_part('Mary Smith-Jones - Janelia') == 'mary smith-jones'
    # "Janelia" must be a word of its own to count as what follows the name
    assert sync.person_part('Ann Lee-Janeliano') == 'ann lee-janeliano'


def test_accents_do_not_keep_two_names_apart(sync):
    assert sync.person_part('José Peña') == sync.plain('Jose Pena')


# -----------------------------------------------------------------------------
# The people who head a lab

def test_every_form_of_a_lab_heads_name_leads_to_the_lab(sync):
    heads = sync.lab_heads([{'given': ['Robert', 'Bob'], 'family': ['Smith', 'Smyth'],
                             'group': 'Bob Smith Lab'}])
    assert heads == {'robert smith': 'Bob Smith Lab', 'robert smyth': 'Bob Smith Lab',
                     'bob smith': 'Bob Smith Lab', 'bob smyth': 'Bob Smith Lab'}


def test_a_middle_name_is_left_out_as_well(sync):
    heads = sync.lab_heads([{'given': ['Jane Q.'], 'family': ['Doe'], 'group': 'Jane Doe Lab'}])
    assert set(heads) == {'jane q. doe', 'jane doe'}


def test_a_name_that_is_not_a_list_is_read_too(sync):
    heads = sync.lab_heads([{'given': 'Jane', 'family': 'Doe', 'group': 'Jane Doe Lab'}])
    assert heads == {'jane doe': 'Jane Doe Lab'}


@pytest.mark.parametrize('group', ['Scientific Computing', 'Media Prep', 'Lab Operations',
                                   'Laboratory', '', None])
def test_a_group_that_is_not_a_lab_gives_no_lab_head(sync, group):
    assert not sync.lab_heads([{'given': ['Ada'], 'family': ['Byron'], 'group': group}])


def test_a_record_without_a_name_gives_no_lab_head(sync):
    assert not sync.lab_heads([{'group': 'Jane Doe Lab'},
                               {'given': [], 'family': ['Doe'], 'group': 'Jane Doe Lab'}])


# -----------------------------------------------------------------------------
# When a DOI should not be tagged with a cost center

def test_a_cost_center_with_an_organizations_name_is_left_out(sync):
    assert sync.left_out('Media Prep', _index(sync)) == {'name': 'Media Prep', 'why': 'name'}


def test_a_near_identical_name_is_left_out_for_the_organization_as_it_is_spelled(sync):
    assert sync.left_out('Fly Light', _index(sync)) == {'name': 'FlyLight', 'why': 'name'}


def test_a_cost_center_named_for_a_lab_head_is_left_out_for_the_lab(sync):
    assert sync.left_out('Jane Doe', _index(sync)) == {'name': 'Jane Doe Lab', 'why': 'lab'}


def test_the_lab_is_found_when_the_roster_does_not_hold_the_name(sync):
    ''' The lab's own name, less "Lab", is enough. '''
    index = _index(sync, roster=[{'given': ['J.'], 'family': ['Doe'], 'group': 'Jane Doe Lab'}])
    assert sync.left_out('Jane Doe - Janelia', index) == {'name': 'Jane Doe Lab', 'why': 'lab'}


def test_the_lab_is_found_when_it_goes_by_a_nickname(sync):
    ''' The roster holds the name the cost center uses. '''
    assert sync.left_out('Robert Smith - Janelia', _index(sync)) \
        == {'name': 'Bob Smith Lab', 'why': 'lab'}


def test_an_inactive_organization_leaves_a_cost_center_out_all_the_same(sync):
    ''' name_index is given every organization, active or not. '''
    index = _index(sync, suporgs=['Closed Team', 'Old Head Lab'], roster=[])
    assert sync.left_out('Closed Team', index) == {'name': 'Closed Team', 'why': 'name'}
    assert sync.left_out('Old Head', index) == {'name': 'Old Head Lab', 'why': 'lab'}


@pytest.mark.parametrize('name', [
    'TBD Labs_Biology',
    'TBD #5 (AI Scientist)',
    'TBD Bridge Labs',
    'tbd',
    'New Labs_TBD',
    'Theory (TBD)',
    'TBD Jane Doe',                        # before the lab, and before the namesake
    'TBD: Media Prep',
])
def test_a_placeholder_is_left_out(sync, name):
    assert sync.left_out(name, _index(sync)) == {'why': 'tbd'}


@pytest.mark.parametrize('name', ['Campus Guests', 'campus guests', 'Campus-Guests',
                                  'CampusGuests', ' Grounds  Crew '])
def test_a_cost_center_with_an_ignored_organizations_name_is_left_out(sync, name):
    mark = sync.left_out(name, _index(sync))
    assert mark['why'] == 'ignored' and mark['name'] in IGNORED


def test_ignored_is_said_before_the_namesake_and_the_lab(sync):
    ''' An organization may be on the ignore list and in the suporg
        collection as well. Nobody should be sent to a tag for it.
    '''
    index = _index(sync, ignored=['Media Prep', 'Jane Doe'])
    assert sync.left_out('Media Prep', index) == {'why': 'ignored', 'name': 'Media Prep'}
    assert sync.left_out('Jane Doe', index) == {'why': 'ignored', 'name': 'Jane Doe'}
    # A placeholder is a placeholder first.
    assert sync.left_out('TBD Media Prep', index) == {'why': 'tbd'}


def test_without_an_ignore_list_nothing_is_ignored(sync):
    index = _index(sync, ignored=[])
    assert sync.left_out('Campus Guests', index) is None
    assert sync.name_index(SUPORGS, {})['ignored'] == {}
    assert sync.name_index(SUPORGS, {}, ['', '  ', None])['ignored'] == {}


@pytest.mark.parametrize('name', [
    'Ada Byron',                           # a person who heads no lab
    'Campus Guests Program',               # more than the ignored name
    'Guests',
    'Outbding Fund',                       # the letters inside a word are not the word
    'TBDX Instruments',
    'Lab 2TBD',
    'Project Team Fellow - Jane Doe',      # a title before the name
    'Principal Scientist Jane Doe',
    'Jane Doe Sr Fellow',                  # a title after it
    'Doe',                                 # a family name alone
    'Shared Instrument Fund',
    'Lab',
])
def test_any_other_cost_center_is_offered(sync, name):
    assert sync.left_out(name, _index(sync)) is None


def test_the_same_name_is_said_before_the_lab(sync):
    ''' A cost center that carries the lab's whole name is its namesake. '''
    assert sync.left_out('Jane Doe Lab', _index(sync)) == {'name': 'Jane Doe Lab', 'why': 'name'}


def test_an_empty_organization_name_leaves_nothing_out(sync):
    index = sync.name_index(['', '  ', None, ' Lab'], {})
    assert index['names'] == {'lab': 'Lab'}
    assert not index['labs']
    assert sync.left_out('', index) is None


def test_what_the_collection_should_hold(sync):
    target = sync.wanted(sync.janelia_centers(LISTED), _index(sync))
    assert target['CC10010'] == {'code': 'CC10010', 'name': 'Jane Doe', 'active': True,
                                 'left_out': {'name': 'Jane Doe Lab', 'why': 'lab'}}
    assert target['CC10070'] == {'code': 'CC10070', 'name': 'Shared Instrument Fund',
                                 'active': True}
    assert target['CC10080'] == {'code': 'CC10080', 'name': 'Old Program', 'active': False}


def test_only_active_cost_centers_that_are_not_left_out_are_offered(sync):
    target = sync.wanted(sync.janelia_centers(LISTED), _index(sync))
    assert sync.offered(target) == ['CC10050', 'CC10060', 'CC10070']


# -----------------------------------------------------------------------------
# What to do to the collection

def _plan(sync, stored, listed=None):
    target = sync.wanted(sync.janelia_centers(LISTED if listed is None else listed), _index(sync))
    return sync.plan({doc['code']: doc for doc in stored}, target)


def test_an_empty_collection_is_filled(sync):
    todo = _plan(sync, [])
    assert [entry[2] for entry in todo] == ['add'] * 10
    assert [entry[0] for entry in todo] == sorted(entry[0] for entry in todo)
    by_code = {entry[0]: entry for entry in todo}
    assert by_code['CC10070'][3] == {'code': 'CC10070', 'name': 'Shared Instrument Fund',
                                     'active': True}
    assert by_code['CC10070'][4] == 'new; offered for tagging'
    assert by_code['CC10080'][4] == 'new; inactive'
    assert by_code['CC10010'][4] \
        == 'new; not offered for tagging: the cost center of Jane Doe Lab'
    assert by_code['CC10040'][4] == 'new; not offered for tagging: has the name of FlyLight'
    assert by_code['CC10090'][4] == 'new; not offered for tagging: a placeholder (TBD)'
    assert by_code['CC10090'][3]['left_out'] == {'why': 'tbd'}
    assert by_code['CC10100'][4] == ('new; not offered for tagging: has the name of '
                                     'Campus Guests, which is on the ignore list')


def test_a_collection_in_step_is_left_alone(sync):
    assert not _plan(sync, _stored(sync))


def test_what_the_program_does_not_own_is_not_a_difference(sync):
    stored = [{**doc, '_id': num, 'updated': 'yesterday'}
              for num, doc in enumerate(_stored(sync))]
    assert not _plan(sync, stored)


def test_a_new_name_is_followed(sync):
    listed = {**LISTED, 'CC10070': _entry('Shared Instrumentation Fund')}
    assert _plan(sync, _stored(sync), listed) == [
        ('CC10070', 'Shared Instrumentation Fund', 'change',
         {'set': {'name': 'Shared Instrumentation Fund'}, 'unset': []},
         'renamed from "Shared Instrument Fund"')]


def test_a_closed_cost_center_becomes_inactive(sync):
    listed = {**LISTED, 'CC10070': _entry('Shared Instrument Fund', status='I')}
    assert _plan(sync, _stored(sync), listed) == [
        ('CC10070', 'Shared Instrument Fund', 'change',
         {'set': {'active': False}, 'unset': []}, 'now inactive')]


def test_a_reopened_cost_center_becomes_active(sync):
    listed = {**LISTED, 'CC10080': _entry('Old Program')}
    assert _plan(sync, _stored(sync), listed) == [
        ('CC10080', 'Old Program', 'change', {'set': {'active': True}, 'unset': []},
         'now active')]


def test_an_entry_without_a_status_is_given_one(sync):
    stored = [{key: val for key, val in doc.items() if key != 'active'} if
              doc['code'] == 'CC10080' else doc for doc in _stored(sync)]
    assert _plan(sync, stored) == [
        ('CC10080', 'Old Program', 'change', {'set': {'active': False}, 'unset': []},
         'now inactive')]


def test_a_cost_center_that_becomes_a_labs_is_marked(sync):
    ''' The person now heads a lab, so the lab's tag says it. '''
    stored = [{key: val for key, val in doc.items() if key != 'left_out'}
              if doc['code'] == 'CC10010' else doc for doc in _stored(sync)]
    assert _plan(sync, stored) == [
        ('CC10010', 'Jane Doe', 'change',
         {'set': {'left_out': {'name': 'Jane Doe Lab', 'why': 'lab'}}, 'unset': []},
         'not offered for tagging: the cost center of Jane Doe Lab')]


def test_a_cost_center_that_is_no_longer_left_out_is_offered_again(sync):
    listed = {**LISTED, 'CC10030': _entry('Media Preparation Fund')}
    assert _plan(sync, _stored(sync), listed) == [
        ('CC10030', 'Media Preparation Fund', 'change',
         {'set': {'name': 'Media Preparation Fund'}, 'unset': ['left_out']},
         'renamed from "Media Prep"; no longer has the name of Media Prep')]


def test_a_placeholder_that_is_given_a_name_is_offered(sync):
    listed = {**LISTED, 'CC10090': _entry('Structural Biology Fund')}
    assert _plan(sync, _stored(sync), listed) == [
        ('CC10090', 'Structural Biology Fund', 'change',
         {'set': {'name': 'Structural Biology Fund'}, 'unset': ['left_out']},
         'renamed from "TBD Labs_Biology"; no longer a placeholder (TBD)')]


def test_a_cost_center_that_becomes_a_placeholder_is_marked(sync):
    listed = {**LISTED, 'CC10070': _entry('TBD #9')}
    assert _plan(sync, _stored(sync), listed) == [
        ('CC10070', 'TBD #9', 'change',
         {'set': {'name': 'TBD #9', 'left_out': {'why': 'tbd'}}, 'unset': []},
         'renamed from "Shared Instrument Fund"; not offered for tagging: '
         'a placeholder (TBD)')]


def test_a_cost_center_whose_organization_joins_the_ignore_list_is_marked(sync):
    target = sync.wanted(sync.janelia_centers(LISTED),
                         _index(sync, ignored=IGNORED + ['Shared Instrument Fund']))
    assert sync.plan({doc['code']: doc for doc in _stored(sync)}, target) == [
        ('CC10070', 'Shared Instrument Fund', 'change',
         {'set': {'left_out': {'why': 'ignored', 'name': 'Shared Instrument Fund'}},
          'unset': []},
         'not offered for tagging: has the name of Shared Instrument Fund, which is on the '
         'ignore list')]


def test_a_cost_center_that_left_the_list_is_closed_and_kept(sync):
    listed = {code: rec for code, rec in LISTED.items() if code != 'CC10070'}
    assert _plan(sync, _stored(sync), listed) == [
        ('CC10070', 'Shared Instrument Fund', 'retire',
         {'set': {'active': False}, 'unset': []}, 'no longer on the list; now inactive')]


def test_a_cost_center_that_left_the_list_inactive_is_not_touched_again(sync):
    listed = {code: rec for code, rec in LISTED.items() if code != 'CC10080'}
    assert not _plan(sync, _stored(sync), listed)


def test_a_cost_center_that_moves_away_from_janelia_is_closed(sync):
    listed = {**LISTED, 'CC10070': _entry('Shared Instrument Fund', location='Headquarters')}
    assert [entry[2:] for entry in _plan(sync, _stored(sync), listed)] == [
        ('retire', {'set': {'active': False}, 'unset': []},
         'no longer on the list; now inactive')]


# -----------------------------------------------------------------------------
# Writing

def test_writing_adds_and_changes_by_code_and_never_deletes(sync):
    coll = sync.DB['dis'].cost_center
    sync.write_changes([
        ('CC1', 'New', 'add', {'code': 'CC1', 'name': 'New', 'active': True}, 'added'),
        ('CC2', 'Was', 'change', {'set': {'name': 'Was'}, 'unset': ['left_out']}, 'renamed'),
        ('CC3', 'Gone', 'retire', {'set': {'active': False}, 'unset': []}, 'gone'),
    ])
    assert coll.indexes == [('code', {'unique': True})]
    assert len(coll.inserted) == 1
    added = dict(coll.inserted[0])
    assert added.pop('updated')
    assert added == {'code': 'CC1', 'name': 'New', 'active': True}
    (query2, update2), (query3, update3) = coll.updates
    assert query2 == {'code': 'CC2'} and query3 == {'code': 'CC3'}
    assert update2['$unset'] == {'left_out': ''}
    assert {key: val for key, val in update2['$set'].items() if key != 'updated'} \
        == {'name': 'Was'}
    assert '$unset' not in update3
    assert update3['$set']['active'] is False and update3['$set']['updated']
    assert sync.COUNT['written'] == 3
    assert not hasattr(coll, 'delete_one') and not hasattr(coll, 'delete_many')


def test_a_database_error_while_writing_stops_the_run(sync):
    def fail(_doc):
        raise RuntimeError('no connection')
    sync.DB['dis'].cost_center.insert_one = fail
    with pytest.raises(SystemExit):
        sync.write_changes([('CC1', 'New', 'add', {'code': 'CC1'}, 'added')])


# -----------------------------------------------------------------------------
# A whole run

def test_a_dry_run_counts_and_writes_nothing(sync, capsys):
    sync.sync_cost_centers()
    coll = sync.DB['dis'].cost_center
    assert not coll.inserted and not coll.updates and not coll.indexes
    assert not sync.sent
    assert {key: sync.COUNT[key] for key in ('listed', 'janelia', 'active', 'tbd', 'ignored',
                                              'lab', 'name', 'project', 'offered', 'add',
                                              'change', 'retire', 'written', 'tags',
                                              'old_name')} \
        == {'listed': 11, 'janelia': 10, 'active': 9, 'tbd': 1, 'ignored': 1, 'lab': 2,
            'name': 2, 'project': 0, 'offered': 3, 'add': 10, 'change': 0, 'retire': 0,
            'written': 0, 'tags': 0, 'old_name': 0}
    out = capsys.readouterr().out
    assert 'Dry run: nothing was written' in out
    assert 'Offered for tagging:' in out and 'a placeholder (TBD):' in out
    # Every count stands clear of its label, the longest label included.
    counts = [line for line in out.splitlines() if re.search(r':\s+[\d,]+$', line)]
    assert len(counts) == len(sync.summary_rows())
    assert any(line.startswith("  Active, with an ignored organization's name:  ")
               for line in counts)
    # A cost center that is stored and not offered must not read as offered.
    assert 'Jane Doe: new; not offered for tagging: the cost center of Jane Doe Lab' in out
    assert 'New in the collection:' in out and 'Added' not in out


def test_a_first_run_with_write_fills_the_collection_and_reports(sync):
    sync.ARG.WRITE = True
    sync.sync_cost_centers()
    coll = sync.DB['dis'].cost_center
    assert sorted(doc['code'] for doc in coll.inserted) == sorted(
        code for code in LISTED if code != 'CC20010')
    assert all(isinstance(doc['active'], bool) for doc in coll.inserted)
    assert not coll.updates
    assert sync.COUNT['written'] == 10
    assert sync.sent == [True]


def test_a_run_that_changes_nothing_sends_nothing(sync):
    sync.ARG.WRITE = True
    sync.DB['dis'].cost_center = FakeCollection(_stored(sync))
    sync.sync_cost_centers()
    assert not sync.DB['dis'].cost_center.inserted and not sync.DB['dis'].cost_center.updates
    assert not sync.sent


def test_test_sends_the_summary_even_from_a_dry_run(sync):
    sync.ARG.TEST = True
    sync.sync_cost_centers()
    assert sync.sent == [True]
    assert not sync.DB['dis'].cost_center.inserted


@pytest.mark.parametrize('listed', [
    {},                                                      # nothing came back
    {'CC10010': _entry('Jane Doe')},                         # far too little came back
    {code: {**rec, 'location': 'Somewhere Else'} for code, rec in LISTED.items()},
])
def test_a_damaged_list_closes_nothing(sync, listed):
    sync.ARG.WRITE = True
    sync.DB['dis'].cost_center = FakeCollection(_stored(sync))
    sync.read_list = lambda: listed
    with pytest.raises(SystemExit):
        sync.sync_cost_centers()
    coll = sync.DB['dis'].cost_center
    assert not coll.inserted and not coll.updates
    assert not sync.sent
    assert any(level == 'critical' and 'damaged' in msg for level, msg in sync.LOGGER.messages)


def test_a_list_that_lost_a_few_cost_centers_is_believed(sync):
    sync.ARG.WRITE = True
    sync.DB['dis'].cost_center = FakeCollection(_stored(sync))
    sync.read_list = lambda: {code: rec for code, rec in LISTED.items()
                              if code not in ('CC10070', 'CC10060')}
    sync.sync_cost_centers()
    assert [query for query, _ in sync.DB['dis'].cost_center.updates] \
        == [{'code': 'CC10060'}, {'code': 'CC10070'}]
    assert sync.COUNT['retire'] == 2


@pytest.mark.parametrize('empty', ['suporg', 'orcid'])
def test_without_the_organizations_or_the_lab_heads_nothing_is_decided(sync, empty):
    ''' Else every cost center would be offered, the labs' own included. '''
    sync.ARG.WRITE = True
    setattr(sync.DB['dis'], empty, FakeCollection())
    with pytest.raises(SystemExit):
        sync.sync_cost_centers()
    assert not sync.DB['dis'].cost_center.inserted
    assert not sync.sent


def test_only_the_organizations_on_the_ignore_list_are_asked_for(sync):
    ''' to_ignore also holds DOIs and datasets; type "group" is the list of
        organizations the people and suporg syncs pass over.
    '''
    sync.sync_cost_centers()
    assert sync.DB['dis'].to_ignore.queries == [{'type': 'group'}]


def test_an_empty_ignore_list_does_not_stop_the_run(sync):
    sync.DB['dis'].to_ignore = FakeCollection()
    sync.sync_cost_centers()
    assert sync.COUNT['ignored'] == 0 and sync.COUNT['offered'] == 4


@pytest.mark.parametrize('collection', ['suporg', 'orcid', 'to_ignore', 'cost_center',
                                        'project_map'])
def test_any_collection_that_cannot_be_read_stops_the_run(sync, collection):
    def fail(_query, _proj=None):
        raise RuntimeError('no connection')
    sync.ARG.WRITE = True
    getattr(sync.DB['dis'], collection).find = fail
    with pytest.raises(SystemExit):
        sync.sync_cost_centers()
    assert not sync.DB['dis'].cost_center.inserted and not sync.sent


def test_a_database_that_cannot_be_read_stops_the_run(sync):
    def fail(_query, _proj=None):
        raise RuntimeError('no connection')
    sync.DB['dis'].suporg.find = fail
    with pytest.raises(SystemExit):
        sync.sync_cost_centers()
    assert not sync.sent


# -----------------------------------------------------------------------------
# The program itself

def test_a_dry_run_connects_with_the_read_only_account():
    source = SCRIPT.read_text(encoding='utf-8')
    assert "access = 'write' if ARG.WRITE else 'read'" in source


def test_the_program_never_deletes_and_writes_only_to_its_own_collection():
    source = SCRIPT.read_text(encoding='utf-8')
    for word in ('delete_one', 'delete_many', '.drop(', 'replace_one', 'update_many',
                 'bulk_write', 'insert_many'):
        assert word not in source
    assert source.count('insert_one') == 1 and source.count('.update_one(') == 1
    assert "coll = DB['dis'].cost_center" in source
    # The DOIs are read, once, and that is all.
    assert source.count("DB['dis'].dois") == 1 and "DB['dis'].dois.aggregate(pipeline)" in source


def test_the_summary_tables_escape_what_the_list_says(sync):
    table = sync.html_table(['Code'], [[sync.html.escape('<b>CC1</b>')]], 'Nothing.')
    assert '&lt;b&gt;CC1&lt;/b&gt;' in table and '<b>CC1</b>' not in table
    assert 'Nothing &amp; more' in sync.html_table(['Code'], [], 'Nothing & more')


# -----------------------------------------------------------------------------
# A project's namesake

@pytest.mark.parametrize('name', ['Widget Atlas Team', 'Widget Atlas', 'widget-atlas',
                                  'WIDGET  ATLAS', 'Gadget Survey'])
def test_a_cost_center_with_a_name_the_project_map_holds_is_left_out(sync, name):
    """ The project's own name, or another name the map holds for it: either
        way the DOI sync turns it into the project's tag, so the tag exists.
    """
    mark = sync.left_out(name, _index(sync))
    assert mark['why'] == 'project'
    assert mark['name'] == ('Gadget Survey' if 'adget' in name else 'Widget Atlas Team')


def test_an_organizations_name_and_a_labs_are_said_before_a_projects(sync):
    """ The project map also holds a lab head's name as another name for the
        lab. The cost center is the lab's, and is said to be.
    """
    index = _index(sync, projects=PROJECTS + [('Media Prep', 'Media Prep'),
                                              ('Jane Doe', 'Jane Doe Lab')])
    assert sync.left_out('Media Prep', index) == {'why': 'name', 'name': 'Media Prep'}
    assert sync.left_out('Jane Doe', index) == {'why': 'lab', 'name': 'Jane Doe Lab'}


def test_without_a_project_map_no_cost_center_is_a_projects_namesake(sync):
    assert sync.left_out('Widget Atlas', _index(sync, projects=[])) is None
    assert sync.name_index(SUPORGS, {})['projects'] == {}
    # A row with no project is no project; one with no name still has its own.
    index = sync.name_index(SUPORGS, {}, (), [('Loose Name', None), ('', ''), (None, 'Solo')])
    assert index['projects'] == {'solo': 'Solo'}


def test_an_index_made_before_projects_were_known_still_works(sync):
    index = _index(sync)
    del index['projects']
    assert sync.left_out('Widget Atlas', index) is None


def test_a_cost_center_that_becomes_a_projects_namesake_is_marked(sync):
    stored = {doc['code']: doc for doc in _stored(sync)}
    target = sync.wanted(sync.janelia_centers(LISTED),
                         _index(sync, projects=[('Shared Instrument Fund', 'Instrument Fund')]))
    (code, name, action, change, words), = sync.plan(stored, target)
    assert (code, name, action) == ('CC10070', 'Shared Instrument Fund', 'change')
    assert change == {'set': {'left_out': {'why': 'project', 'name': 'Instrument Fund'}},
                      'unset': []}
    assert words == 'not offered for tagging: a name for the project Instrument Fund'


def test_a_run_reads_the_whole_project_map_and_counts_the_namesakes(sync, capsys):
    """ Every row, the retired ones too: a retired name still becomes its
        project's tag when the DOI sync meets it.
    """
    sync.read_list = lambda: {**LISTED, 'CC10110': _entry('Widget  Atlas')}
    sync.sync_cost_centers()
    assert sync.DB['dis'].project_map.queries == [{}]
    assert sync.COUNT['project'] == 1 and sync.COUNT['offered'] == 3
    out = capsys.readouterr().out
    assert ('Widget Atlas: new; not offered for tagging: a name for the project '
            'Widget Atlas Team') in out
    assert "  Active, with a project's name:" in out


def test_an_empty_project_map_does_not_stop_the_run(sync):
    sync.DB['dis'].project_map = FakeCollection()
    sync.read_list = lambda: {**LISTED, 'CC10110': _entry('Widget Atlas')}
    sync.sync_cost_centers()
    assert sync.COUNT['project'] == 0 and sync.COUNT['offered'] == 4


# -----------------------------------------------------------------------------
# Tags on DOIs under a name the cost center has lost

def _target(sync):
    return sync.wanted(sync.janelia_centers(LISTED), _index(sync))


def test_a_tag_under_the_cost_centers_name_is_in_step(sync):
    assert not sync.old_names([('CC10070', 'Shared Instrument Fund', 4)], _target(sync))
    assert not sync.old_names([], _target(sync))


def test_a_tag_under_an_old_name_is_reported_by_code(sync):
    in_use = [('CC10070', 'Shared Instrument Fund', 2), ('CC10070', 'Instrument Fund (old)', 3),
              ('CC10050', 'A. Byron', 1), ('CC99999', 'Not On The List', 7), ('', 'No Code', 1)]
    assert sync.old_names(in_use, _target(sync)) == [
        ('CC10050', 'Ada Byron', 'A. Byron', 1),
        ('CC10070', 'Shared Instrument Fund', 'Instrument Fund (old)', 3)]


def test_the_dois_are_asked_for_their_cost_center_tags_only(sync):
    sync.DB['dis'].dois = FakeCollection([
        {'_id': {'code': 'CC10070', 'name': 'Shared Instrument Fund'}, 'count': 2},
        {'_id': {'name': 'Coded By No One'}, 'count': 1}])
    assert sync.read_tags() == [('CC10070', 'Shared Instrument Fund', 2),
                                ('', 'Coded By No One', 1)]
    (pipeline,) = sync.DB['dis'].dois.queries
    assert pipeline[0] == {'$match': {'jrc_tag.type': 'cost_center'}}
    assert pipeline[1] == {'$unwind': '$jrc_tag'}
    assert pipeline[2] == {'$match': {'jrc_tag.type': 'cost_center'}}
    assert pipeline[3]['$group']['_id'] == {'code': '$jrc_tag.code.code',
                                            'name': '$jrc_tag.name'}


def test_a_run_reports_the_tags_under_an_old_name_and_changes_no_doi(sync, capsys):
    sync.ARG.WRITE = True
    sync.DB['dis'].cost_center = FakeCollection(_stored(sync))
    sync.DB['dis'].dois = FakeCollection([
        {'_id': {'code': 'CC10070', 'name': 'Shared Instrument Fund'}, 'count': 2},
        {'_id': {'code': 'CC10070', 'name': 'Instrument Fund (old)'}, 'count': 3}])
    sync.sync_cost_centers()
    assert sync.COUNT['tags'] == 5 and sync.COUNT['old_name'] == 3
    out = capsys.readouterr().out
    assert ('CC10070    Shared Instrument Fund: 3 DOIs tagged under the old name '
            '"Instrument Fund (old)"; remove the tag and add it again on the Curate tab') in out
    assert re.search(r'^  Under a name since changed:\s+3$', out, re.M)
    dois = sync.DB['dis'].dois
    assert not dois.inserted and not dois.updates
    # Nothing in the collection changed, so no email goes out for this alone:
    # the night of the rename is a change, and that email carries the list.
    assert not sync.sent


def test_dois_that_cannot_be_read_stop_the_run_before_anything_is_written(sync):
    def fail(_pipeline):
        raise RuntimeError('no connection')
    sync.ARG.WRITE = True
    sync.DB['dis'].dois.aggregate = fail
    with pytest.raises(SystemExit):
        sync.sync_cost_centers()
    assert not sync.DB['dis'].cost_center.inserted and not sync.sent


def test_the_email_lists_the_tags_under_an_old_name(sync):
    sent = []
    sync.JE = SimpleNamespace(
        kpi_card=lambda *args, **kwargs: '', body_row=lambda inner: inner,
        section_header=lambda title: f"<h2>{title}</h2>",
        render=lambda *args: args[-1])
    sync.JRC = SimpleNamespace(
        get_run_data=lambda *args: 'run',
        send_email=lambda msg, *args, **kwargs: sent.append(msg))
    sync.DIS = {'developer': 'developer', 'sender': 'sender'}
    sync.real_email()
    assert 'Tags under an old name' not in sent[0], 'no section when there is nothing to say'
    sync.OLD_NAMES.append(('CC10070', 'Shared <Instrument> Fund', 'Old & Gone', 1234))
    sync.real_email()
    assert 'Tags under an old name (1)</h2>' in sent[1]
    assert 'Shared &lt;Instrument&gt; Fund' in sent[1] and 'Old &amp; Gone' in sent[1]
    assert '>1,234<' in sent[1]
