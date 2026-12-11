''' The People sync (sync/bin/update_janelians_from_people.py) writes only the
    fields it changed.

    It reads a roster record early in its run and writes it many People calls
    later. When it wrote the whole record back, anything another program or the
    website had changed on that record in between was undone: a GitHub account
    found by sync_github_accounts, an API token issued or revoked on the
    website, an authorization granted. These tests hold the narrower write in
    place.

    The program is compiled from source into a fresh module for every test, as
    conftest.py does for update_dois.
'''

import copy
import types
from pathlib import Path
from types import SimpleNamespace

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / 'sync' / 'bin' / 'update_janelians_from_people.py'

PERSON = {'_id': 1, 'orcid': '0000-0000-0000-0001', 'employeeId': 'J1',
          'given': ['Jane'], 'family': ['Doe'], 'affiliations': ['Doe Lab'],
          'workerType': 'Employee', 'hireDate': '2020-01-01'}
# What People returns for somebody whose record is already right.
AGREES = {'nameFirstPreferred': 'Jane', 'nameLastPreferred': 'Doe', 'workerType': 'Employee'}
GITHUB = {'login': 'jdoe', 'source': 'manual', 'found': '2026-12-11'}
TOKEN = {'digest': 'abc', 'created': '2026-12-11', 'last_used': None, 'updated_by': 'X'}


class QuietLogger:
    ''' Keeps what was logged instead of printing it. '''

    def __init__(self):
        self.messages = []

    def __getattr__(self, level):
        return lambda msg, *args: self.messages.append((level, str(msg)))


class FakeRoster:
    ''' The orcid collection. It hands out copies of its records and applies
        $set and $unset to what it stores, as MongoDB does. It has no
        replace_one, so a whole-record write fails the test.
    '''

    def __init__(self, *docs):
        self.docs = {doc['_id']: copy.deepcopy(doc) for doc in docs}
        self.updates = []

    def count_documents(self, _query):
        return len(self.docs)

    def find(self, _query):
        return [copy.deepcopy(doc) for doc in self.docs.values()]

    def update_one(self, query, update):
        assert set(update) <= {'$set', '$unset'} and update
        self.updates.append((query, update))
        doc = self.docs[query['_id']]
        doc.update(copy.deepcopy(update.get('$set', {})))
        for key in update.get('$unset', {}):
            doc.pop(key, None)
        return SimpleNamespace(matched_count=1)


@pytest.fixture(name='sync')
def fixture_sync():
    ''' update_janelians_from_people compiled fresh, in write mode, with a
        quiet logger and no report at the end of the run.
    '''
    module = types.ModuleType('update_janelians_from_people')
    module.__file__ = str(SCRIPT)
    exec(compile(SCRIPT.read_text(encoding='utf-8'), str(SCRIPT), 'exec'),  # pylint: disable=W0122
         module.__dict__)
    module.LOGGER = QuietLogger()
    module.ARG = SimpleNamespace(WRITE=True, RESET=False, ALUMNI=False, ORCID=None, TEST=False)
    module.tqdm = lambda rows, **_: rows
    module.postprocessing = lambda audit, changes_log: None
    return module


def _run(sync, roster, people, meanwhile=None):
    ''' One run over the roster. People answers with "people" for everybody,
        and "meanwhile" stands for another writer: it is called while the
        program is waiting on People, after it has read the record and before
        it writes it.
    '''
    def call_people_by_id(_eid):
        if meanwhile:
            meanwhile(roster.docs)
        return people

    sync.DB['dis'] = {'orcid': roster}                            # pylint: disable=no-member
    sync.JRC = SimpleNamespace(call_people_by_id=call_people_by_id)
    sync.update_orcid()                                           # pylint: disable=no-member
    return roster


def test_only_the_changed_field_is_written(sync):
    roster = _run(sync, FakeRoster(PERSON), {**AGREES, 'workerType': 'Contingent Worker'})
    assert roster.updates == [({'_id': 1}, {'$set': {'workerType': 'Contingent Worker'}})]
    assert sync.COUNT['updated'] == 1 and sync.COUNT['written'] == 1


def test_what_another_writer_added_during_the_run_is_kept(sync):
    ''' The case this change is for: a GitHub account, an API token and an
        authorization land on the record while the program waits on People.
    '''
    def meanwhile(docs):
        docs[1].update({'github': dict(GITHUB), 'api_token': dict(TOKEN),
                        'authorization': ['admin']})

    roster = _run(sync, FakeRoster(PERSON), {**AGREES, 'workerType': 'Contingent Worker'},
                  meanwhile)
    stored = roster.docs[1]
    assert stored['workerType'] == 'Contingent Worker'
    assert stored['github'] == GITHUB and stored['api_token'] == TOKEN
    assert stored['authorization'] == ['admin']


def test_what_another_writer_removed_during_the_run_stays_removed(sync):
    ''' A token revoked on the website must not come back with the copy the
        program read before the revocation.
    '''
    def meanwhile(docs):
        docs[1].pop('api_token')
        docs[1]['github'] = {'login': '', 'source': 'manual'}

    roster = _run(sync, FakeRoster({**PERSON, 'api_token': dict(TOKEN), 'github': dict(GITHUB)}),
                  {**AGREES, 'workerType': 'Contingent Worker'}, meanwhile)
    stored = roster.docs[1]
    assert 'api_token' not in stored
    assert stored['github'] == {'login': '', 'source': 'manual'}
    assert stored['workerType'] == 'Contingent Worker'


def test_a_record_people_agrees_with_is_not_written(sync):
    roster = _run(sync, FakeRoster(PERSON), AGREES)
    assert not roster.updates
    assert sync.COUNT['updated'] == 0


def test_a_dry_run_writes_nothing(sync):
    sync.ARG.WRITE = False
    roster = _run(sync, FakeRoster(PERSON), {**AGREES, 'workerType': 'Contingent Worker'})
    assert not roster.updates
    assert sync.COUNT['updated'] == 1 and sync.COUNT['written'] == 0


def test_a_new_preferred_name_writes_the_name_list_alone(sync):
    roster = _run(sync, FakeRoster(PERSON), {**AGREES, 'nameFirstPreferred': 'Janet'})
    assert roster.updates == [({'_id': 1}, {'$set': {'given': ['Janet', 'Jane']}})]


def test_a_departure_writes_the_alumni_fields_alone(sync):
    sync.ARG.ALUMNI = True
    roster = _run(sync, FakeRoster({**PERSON, 'github': dict(GITHUB)}), None)
    assert len(roster.updates) == 1
    query, update = roster.updates[0]
    assert query == {'_id': 1}
    assert set(update) == {'$set'} and set(update['$set']) == {'alumni', 'alumni_date'}
    assert update['$set']['alumni'] is True
    assert roster.docs[1]['github'] == GITHUB


def test_a_reset_that_rebuilds_the_same_values_writes_nothing(sync):
    ''' --reset clears affiliations and the group in memory and rebuilds them,
        which marks nearly every record as changed. Only a real difference
        from what was read is worth a write.
    '''
    sync.ARG.RESET = True
    roster = _run(sync, FakeRoster(PERSON),
                  {**AGREES, 'affiliations': [{'supOrgName': 'Doe Lab'}]})
    assert not roster.updates
    assert sync.COUNT['written'] == 0


def test_a_reset_removes_a_group_people_no_longer_gives(sync):
    sync.ARG.RESET = True
    before = {**PERSON, 'affiliations': ['Old Lab'], 'group': 'Old Lab', 'group_code': 'X1',
              'github': dict(GITHUB)}
    roster = _run(sync, FakeRoster(before),
                  {**AGREES, 'affiliations': [{'supOrgName': 'New Team'}]})
    assert roster.updates == [({'_id': 1}, {'$set': {'affiliations': ['New Team']},
                                            '$unset': {'group': '', 'group_code': ''}})]
    assert roster.docs[1]['github'] == GITHUB


def test_field_changes_names_what_differs_and_nothing_else(sync):
    original = {'_id': 1, 'given': ['Jane'], 'family': ['Doe'], 'group': 'Doe Lab',
                'github': dict(GITHUB)}
    row = {'_id': 1, 'given': ['Janet', 'Jane'], 'family': ['Doe'], 'workerType': 'Employee',
           'github': dict(GITHUB)}
    assert sync.field_changes(original, row) == (
        {'given': ['Janet', 'Jane'], 'workerType': 'Employee'}, ['group'])
    assert sync.field_changes(original, copy.deepcopy(original)) == ({}, [])


def test_the_copy_as_read_is_not_changed_by_the_run(sync):
    ''' The comparison is against the record as read. A shallow copy would
        share its lists with the record, and an appended affiliation would
        then look like no change.
    '''
    roster = _run(sync, FakeRoster(PERSON),
                  {**AGREES, 'affiliations': [{'supOrgName': 'New Team'}]})
    assert roster.updates == [({'_id': 1}, {'$set': {'affiliations': ['Doe Lab', 'New Team']}})]


def test_no_whole_record_write_is_left_in_the_program():
    assert 'replace_one' not in SCRIPT.read_text(encoding='utf-8')
