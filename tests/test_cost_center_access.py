''' Who may see a cost center's code: a curator or an administrator, and
    nobody else.

    A cost center on a DOI is a tag (see test_doi_curation.py): an entry in
    jrc_tag under the cost center's name, with its code - the number,
    "CC12345" - where a supervisory organization's would be. The name is
    shown to everyone, like any tag's. The code is not. A reader could come by
    it in five places, and this file takes them in turn: the entry itself in
    a JSON answer, the note of the processing event that added or removed the
    tag, the tag's own page, a pipeline over a field the caller names, and a
    filter the caller writes, which can find a code by what it matches without
    the answer ever showing one. Tag metrics lists the cost centers for
    everyone and their codes for a curator. A person's own cost center code,
    on a People record, is kept to the same readers.

    The functions are cut out of dis_responder.py with ast rather than
    imported, because importing it needs Flask, a config file and a database.
'''

import ast
import json
import re
from datetime import datetime, timedelta
from html import escape
from pathlib import Path
from urllib.parse import quote

import pytest

from dis_html import cell, fcell, render_table, safe, stat_cards

ROOT = Path(__file__).resolve().parents[1]
SOURCE = (ROOT / 'api' / 'dis_responder.py').read_text(encoding='utf-8')
LINES = SOURCE.splitlines()
_TREE = ast.parse(SOURCE)
_FUNCS = {n.name: n for n in _TREE.body if isinstance(n, ast.FunctionDef)}
_ASSIGNS = {n.targets[0].id: n for n in _TREE.body
            if isinstance(n, ast.Assign) and isinstance(n.targets[0], ast.Name)}

CONSTANTS = ('COST_CENTER_TYPE', 'COST_CENTER_ACTIONS', 'NOT_COST_CENTER', 'NO_TAGS',
             'CODE_FILTER_OPERATORS', 'OPAQUE_OPERATORS', 'OPAQUE_WORDS',
             'PEOPLE_COST_CENTER_CODE')
HELPERS = ('sees_cost_center_codes', 'is_cost_center', 'cost_center_event_note',
           'without_cost_center_codes', 'cost_center_code_stages', '_names_code',
           '_code_tests', '_met_by_null', '_guard_code_condition', '_guard_code_filter',
           'guard_code_filter', 'people_record_for_reader')


def _cut(node):
    ''' A top-level statement's source, by its lines: ast.get_source_segment
        splits the whole 31,000-line file on every call.
    '''
    return "\n".join(LINES[node.lineno - 1:node.end_lineno])


_SEGMENTS = {}


def _segment(name):
    if name not in _SEGMENTS:
        _SEGMENTS[name] = _cut(_FUNCS[name])
    return _SEGMENTS[name]


def _users(name):
    ''' The functions that call one, itself aside. '''
    call = re.compile(rf"(?<![\w.]){re.escape(name)}\(")
    return sorted(other for other in _FUNCS if other != name and call.search(_segment(other)))


class _G:
    ''' flask.g: attributes, and "in". One per request. '''
    def __contains__(self, name):
        return name in self.__dict__


class _Coll:
    ''' A collection that answers find_one from a list. '''
    def __init__(self, rows=None):
        self.rows = rows or []
    def find_one(self, *_args):
        return self.rows[0] if self.rows else None


OWNER = {'orcid': 'OWNER', 'given': ['Jane'], 'family': ['Doe']}


def _person(*terms, **extra):
    return {'orcid': '0000-0002-1825-0097', 'authorization': list(terms), **extra}


def _service(*terms, **extra):
    return {'name': 'nightly-job', 'kind': 'service', 'owner': 'OWNER', 'enabled': True,
            'expires': None, 'authorization': list(terms), **extra}


CURATOR = _person('curator')
EVERYONE_ELSE = (None, _person(), _person('orcid'), _person('ack_tag'))


def _ns(person=None, **colls):
    ''' The helpers, for one request made by "person" (None: nobody signed in). '''
    colls.setdefault('orcid', _Coll([OWNER]))
    asked = []

    def current_user():
        asked.append(1)
        return person
    ns = {'json': json, 're': re, 'g': _G(), 'datetime': datetime,
          'print': lambda *a, **k: None,
          'CURATOR_TERM': 'curator', 'SERVICE_KIND': 'service', 'SERVICE_FORBIDDEN': {'admin'},
          'CVTERM': {'authorization': {'admin': {}, 'curator': {}, 'ack_tag': {}, 'orcid': {}}},
          'DB': {'dis': type('D', (), colls)()}, 'current_user': current_user,
          '_asked': asked}
    for name in CONSTANTS:
        exec(_cut(_ASSIGNS[name]), ns)                              # pylint: disable=W0122
    for name in ('may_be_authorized', 'is_service_account', 'may_act', 'authorizations',
                 *HELPERS):
        exec(_segment(name), ns)                                    # pylint: disable=W0122
    return ns


CC = {'name': 'Shared Instrument Fund', 'code': {'code': 'CC10070', 'active': True},
      'type': 'cost_center'}
CC_SHOWN = {'name': 'Shared Instrument Fund', 'code': None, 'type': 'cost_center'}
LAB = {'name': 'Doe Lab', 'code': {'code': 'SUP1', 'active': True}, 'type': 'suporg'}
TEAM = {'name': 'Widget Atlas', 'code': None, 'type': 'affiliation'}
NOT_CC = {"type": {"$ne": "cost_center"}}
UNTAGGED = {"jrc_tag.0": {"$exists": False}}


# --- who -------------------------------------------------------------------

@pytest.mark.parametrize('person, sees, why', [
    (_person('curator'), True, 'a curator'),
    (_person('admin'), True, 'an administrator, who holds every term'),
    (_person('curator', 'orcid'), True, 'a curator with other terms too'),
    (_person('ack_tag'), False, 'an acknowledgement tagger: that term covers its own section'),
    (_person('orcid'), False, 'another authorization'),
    (_person(), False, 'signed in, no authorization'),
    (None, False, 'nobody signed in'),
    (_person('curator', alumni=True), False, 'a curator who has left'),
    (_person('curator', orcid=None), False, 'a grant on a record with no ORCID iD'),
    (_service('curator'), True, 'a service account granted the term'),
    (_service('curator', enabled=False), False, 'a disabled service account'),
    (_service('datacite'), False, 'a service account without the term'),
    (_service('admin'), False, 'a service account never holds admin'),
])
def test_only_a_curator_or_an_administrator_sees_the_code(person, sees, why):
    assert _ns(person)['sees_cost_center_codes']() is sees, why


def test_the_caller_is_looked_up_once_a_request():
    ns = _ns(CURATOR)
    assert [ns['sees_cost_center_codes']() for _ in range(5)] == [True] * 5
    assert len(ns['_asked']) == 1
    ns = _ns(None)
    assert [ns['sees_cost_center_codes']() for _ in range(5)] == [False] * 5
    assert len(ns['_asked']) == 1


def test_the_test_is_the_one_the_curate_tab_uses():
    ''' The same two terms that open the Curate tab's cost center section. '''
    assert ("g.dis_sees_cost_center_codes = bool({'admin', CURATOR_TERM}\n"
            "                                            & authorizations(current_user()))"
            ) in _segment('sees_cost_center_codes')
    assert "curator = bool({'admin', CURATOR_TERM} & authorizations(me))" in _segment('doi_edit')


# --- the name is for everyone ----------------------------------------------

def test_a_cost_center_is_shown_and_counted_like_any_tag():
    ''' Nothing that lists, counts or finds DOIs by tag asks what kind of tag
        it is: the DOI page's Author tags tab, the tag pulldown, the ?tag=
        pages and the tag counts are as they were before cost centers had
        codes to hide.
    '''
    tabs = _segment('doi_tabs')
    assert ("for tag in row['jrc_tag']:\n"
            "            tags.append(f\"<a href='/tag/{escape(tag['name'])}'>{tag['name']}</a>\")"
            ) in tabs
    assert 'DB[\'dis\'].dois.distinct("jrc_tag.name")' in _segment('tag_pulldown')
    # The only functions that ask who is reading are the ones that would show
    # or search a code.
    assert sorted(name for name in _FUNCS if 'sees_cost_center_codes()' in _segment(name)
                  and name != 'sees_cost_center_codes') == [
                      'cost_center_code_stages', 'generate_response', 'get_processing_events',
                      'get_tag_details', 'guard_code_filter', 'people_record_for_reader',
                      'show_tag_metrics']
    # The emails to authors list a DOI's tags by name, cost centers among them.
    mailer = (ROOT / 'sync' / 'bin' / 'email_authors.py').read_text(encoding='utf-8')
    assert ("        for tag in row['jrc_tag']:\n"
            "            rtags.append(tag['name'])") in mailer
    assert "['code']" not in mailer and 'cost_center' not in mailer


def test_what_a_cost_center_is():
    ns = _ns(None)
    assert ns['is_cost_center'](CC) is True
    for other in (LAB, TEAM, {'name': 'x'}, 'Shared Instrument Fund', None):
        assert ns['is_cost_center'](other) is False


# --- JSON ------------------------------------------------------------------

def _record():
    return {'doi': '10.1/x', 'type': 'journal-article', 'jrc_tag': [dict(LAB), dict(CC)],
            'jrc_author': ['E1'], 'relation': {'is-preprint-of': [{'id': '10.1/y'}]},
            'funder': [{'name': 'A Funder', 'award': ['CC10070-not-a-tag']}]}


def test_a_cost_center_keeps_its_name_and_loses_its_code_in_what_is_sent():
    ns = _ns(None)
    data = [_record(), {'doi': '10.1/only', 'jrc_tag': [dict(CC)]},
            {'doi': '10.1/names', 'jrc_tag': ['Doe Lab', 'Shared Instrument Fund']},
            {'doi': '10.1/none'}]
    assert ns['without_cost_center_codes'](data) is data
    # Null, as the code of a tag that has none already is; the name and the
    # type are untouched, and so is a supervisory organization's code.
    assert data[0]['jrc_tag'] == [LAB, CC_SHOWN]
    assert data[1] == {'doi': '10.1/only', 'jrc_tag': [CC_SHOWN]}
    assert data[2]['jrc_tag'] == ['Doe Lab', 'Shared Instrument Fund']
    assert data[3] == {'doi': '10.1/none'}
    # Nothing else in a record is read as a tag.
    assert data[0]['funder'] == [{'name': 'A Funder', 'award': ['CC10070-not-a-tag']}]
    assert data[0]['type'] == 'journal-article' and data[0]['jrc_author'] == ['E1']
    assert '"CC10070"' not in json.dumps(data)


def test_the_entry_is_found_wherever_in_the_answer_it_is():
    ''' /doi/authors sends the tags beside the authors, under "tags", as
        {name, code, type}; another route may put them anywhere.
    '''
    ns = _ns(None)
    answer = {'tags': [{'name': 'Doe Lab', 'code': {'code': 'SUP1', 'active': True},
                        'type': 'suporg'}, dict(CC)],
              'nested': {'deep': [[dict(CC)]]}, 'one': dict(CC)}
    ns['without_cost_center_codes'](answer)
    assert answer['tags'][1] == CC_SHOWN and answer['tags'][0]['code']['code'] == 'SUP1'
    assert answer['nested']['deep'] == [[CC_SHOWN]] and answer['one'] == CC_SHOWN
    api = _segment('get_doi_authors')
    assert 'tags.append({"name": atag[\'name\'], "code": code, "type": tagtype})' in api
    assert "return generate_response(result)" in api


@pytest.mark.parametrize('note, shown', [
    ('added CC10070 (Shared Instrument Fund)', 'added Shared Instrument Fund'),
    ('removed CC10070 (Shared Instrument Fund)', 'removed Shared Instrument Fund'),
    ('added CC10070 (Imaging (East) Program)', 'added Imaging (East) Program'),
    # A cost center with no name, and anything in a shape this does not know:
    # nothing at all, since there is no telling where in it a code is.
    ('added CC10070', ''), ('CC10070 was added', ''), ('added CC10070 (Fund) by hand', ''),
    ('', ''), (None, ''),
])
def test_the_note_of_a_cost_center_event_without_the_code(note, shown):
    assert _ns(None)['cost_center_event_note'](note) == shown


def test_the_note_is_in_the_shape_the_save_writes():
    save = _segment('_save_cost_center')
    assert 'label = f"{code} ({name})" if name else code' in save
    assert "done = 'added' if verb == 'costcenter_added' else 'removed'" in save
    assert 'record_doi_event(doi, verb, me, f"{done} {label}")' in save


def test_processing_events_in_an_answer_lose_the_code_too():
    events = {'key': '10.1/x', 'processes': [
        {'action': 'tag_added', 'notes': 'Doe Lab'},
        {'action': 'costcenter_added', 'notes': 'added CC10070 (Shared Instrument Fund)'},
        None,
        {'action': 'costcenter_removed', 'notes': 'removed CC10070 (Shared Instrument Fund)'}]}
    _ns(None)['without_cost_center_codes'](events)
    assert events['processes'] == [
        {'action': 'tag_added', 'notes': 'Doe Lab'},
        {'action': 'costcenter_added', 'notes': 'added Shared Instrument Fund'},
        None,
        {'action': 'costcenter_removed', 'notes': 'removed Shared Instrument Fund'}]


# The functions that call jsonify. generate_response is the door every data
# route answers through; the rest are error bodies, the OpenAPI document, one
# person's authorship evidence on one DOI (a match and a note) and the state
# of a remembered GitHub token. None of them sends a tag. A new name here is a
# new way out for a record, and needs the same check generate_response makes.
JSONIFIERS = ['_refuse_anonymous', 'author_evidence', 'cff_token_forget', 'cff_token_keep',
              'cff_token_status', 'generate_response', 'get_doc_json', 'handle_invalid_usage']


def _respond(person, result):
    ns = _ns(person)
    ns.update({'timedelta': timedelta, 'time': lambda: 10.0, 'jsonify': lambda **kw: kw,
               'app': type('A', (), {'config': {'START_TIME': 4.0}})()})
    exec(_segment('generate_response'), ns)                         # pylint: disable=W0122
    return ns['generate_response'](result)


def test_every_json_answer_goes_through_the_one_check():
    ''' Whole records, lists of records and single values alike; "rest" is
        about the request and is left as it is.
    '''
    def result():
        return {'rest': {'query': {'jrc_tag.code.code': 'CC10070'}, 'row_count': 1},
                'data': [_record()], 'tags': [dict(CC), dict(LAB)], 'count': 3}
    for person in EVERYONE_ELSE:
        sent = _respond(person, result())
        assert sent['data'][0]['jrc_tag'] == [LAB, CC_SHOWN]
        assert sent['tags'] == [CC_SHOWN, LAB] and sent['count'] == 3
        # What the caller asked is theirs to have back.
        assert sent['rest']['query'] == {'jrc_tag.code.code': 'CC10070'}
        assert sent['rest']['elapsed_time'] == '0:00:06'
        assert '"CC10070"' not in json.dumps({key: val for key, val in sent.items()
                                              if key != 'rest'})
    for person in (CURATOR, _person('admin'), _service('curator')):
        sent = _respond(person, result())
        assert sent['data'] == [_record()] and sent['tags'] == [CC, LAB]
    # One door: no data route answers with jsonify on its own.
    assert sorted(name for name in _FUNCS if 'jsonify(' in _segment(name)) == JSONIFIERS
    assert "generate_response(result)" in _segment('show_dois_custom')


# --- the filters a caller writes -------------------------------------------

def _both(inner):
    return {"jrc_tag": {"$elemMatch": {"$and": [inner, NOT_CC]}}}


@pytest.mark.parametrize('query, run', [
    ({"jrc_tag.code.code": "CC10070"}, _both({"code.code": "CC10070"})),
    ({"jrc_tag.code.code": {"$in": ["CC10070", "SUP1"]}},
     _both({"code.code": {"$in": ["CC10070", "SUP1"]}})),
    ({"jrc_tag.code.code": {"$regex": "^CC1", "$options": "i"}},
     _both({"code.code": {"$regex": "^CC1", "$options": "i"}})),
    ({"jrc_tag.code": {"$exists": True}}, _both({"code": {"$exists": True}})),
    ({"jrc_tag.code.active": True}, _both({"code.active": True})),
    # Each operator is a test of its own, as it is to Mongo on a path into a
    # list: a different tag may meet each. $options stays with its $regex.
    ({"jrc_tag.code.code": {"$gte": "CC1", "$lt": "CC2"}},
     {"$and": [_both({"code.code": {"$gte": "CC1"}}), _both({"code.code": {"$lt": "CC2"}})]}),
    ({"jrc_tag.code.code": {"$regex": "^s", "$options": "i", "$exists": True}},
     {"$and": [_both({"code.code": {"$regex": "^s", "$options": "i"}}),
               _both({"code.code": {"$exists": True}})]}),
    # Null is what Mongo reads where there is no field, so a DOI with no tags
    # meets a test that null meets, as it does in the filter as written.
    ({"jrc_tag.code": None}, {"$or": [_both({"code": None}), UNTAGGED]}),
    ({"jrc_tag.code.code": {"$eq": None}},
     {"$or": [_both({"code.code": {"$eq": None}}), UNTAGGED]}),
    ({"jrc_tag.code.code": {"$in": [None, "SUP1"]}},
     {"$or": [_both({"code.code": {"$in": [None, "SUP1"]}}), UNTAGGED]}),
    ({"jrc_tag.code.code": {"$lte": None}},
     {"$or": [_both({"code.code": {"$lte": None}}), UNTAGGED]}),
    ({"jrc_tag.code.code": {"$gt": None}}, _both({"code.code": {"$gt": None}})),
    ({"jrc_tag.code.code": {"$in": [None], "$gte": "5"}},
     {"$and": [{"$or": [_both({"code.code": {"$in": [None]}}), UNTAGGED]},
               _both({"code.code": {"$gte": "5"}})]}),
    ({"jrc_tag": {"$elemMatch": {"name": "Shared Instrument Fund",
                                 "code.code": {"$regex": "^CC1"}}}},
     _both({"name": "Shared Instrument Fund", "code.code": {"$regex": "^CC1"}})),
    ({"jrc_tag": {"$elemMatch": {"$or": [{"code.code": "CC10070"}, {"name": "x"}]}}},
     _both({"$or": [{"code.code": "CC10070"}, {"name": "x"}]})),
    # With other conditions, and with more than one on the code.
    ({"jrc_obtained_from": "Crossref", "jrc_tag.name": "Shared Instrument Fund",
      "jrc_tag.code.code": {"$regex": "^CC1"}},
     {"$and": [{"jrc_obtained_from": "Crossref", "jrc_tag.name": "Shared Instrument Fund"},
               _both({"code.code": {"$regex": "^CC1"}})]}),
    ({"jrc_tag.code.code": "CC10070", "jrc_tag.code.active": True},
     {"$and": [_both({"code.code": "CC10070"}), _both({"code.active": True})]}),
    # Wherever in the filter it is.
    ({"$or": [{"jrc_tag.code.code": "CC10070"}, {"doi": "10.1/x"}]},
     {"$or": [_both({"code.code": "CC10070"}), {"doi": "10.1/x"}]}),
    ({"$nor": [{"$and": [{"jrc_tag.code.code": "CC10070"}]}]},
     {"$nor": [{"$and": [_both({"code.code": "CC10070"})]}]}),
])
def test_a_question_about_a_code_is_put_to_the_tags_that_are_not_cost_centers(query, run):
    ''' /doi/custom and /doiui/custom run a filter the caller wrote. A filter
        can find a code by what it matches - {"jrc_tag.code.code": {"$regex":
        "^CC1"}} says whether a DOI's cost center starts that way - so each
        condition on a tag's code is rewritten to hold for a tag that is not a
        cost center, in one $elemMatch so the code and the type are tested on
        the same entry. A supervisory organization is still found by its code.
    '''
    before = json.dumps(query)
    for person in EVERYONE_ELSE:
        assert _ns(person)['guard_code_filter'](query) == run
    assert json.dumps(query) == before, 'the filter echoed back to the caller is theirs'
    # A curator's filter runs as written.
    assert _ns(CURATOR)['guard_code_filter'](query) is query


@pytest.mark.parametrize('query', [
    {"doi": "10.1/x"},
    {"jrc_tag.name": "Shared Instrument Fund"},
    {"jrc_tag.type": "cost_center"},
    {"jrc_tag.name": {"$regex": "^Shared", "$options": "i"}, "jrc_obtained_from": "Crossref"},
    {"jrc_tag": {"$elemMatch": {"name": "Shared Instrument Fund", "type": "cost_center"}}},
    # What was refused when the whole tag was hidden is ordinary again.
    {"jrc_tag.name": {"$ne": "Doe Lab"}},
    {"jrc_tag.type": {"$nin": ["suporg", "affiliation"]}},
    {"jrc_tag": {"$size": 2}},
    {"jrc_tag.0": {"$exists": False}},
    {"jrc_tag.1.type": "cost_center"},
    {"jrc_tag.1.name": "Shared Instrument Fund"},
    {"jrc_tag": {"$exists": True}},
    {"jrc_tag": {"$not": {"$elemMatch": {"type": "suporg"}}}},
    {"$or": [{"jrc_tag.name": "Doe Lab"}, {"jrc_tag.type": "cost_center"}]},
    {"$expr": {"$gt": ["$jrc_citation_count", 10]}},
    # A name that only contains the word.
    {"jrc_tag.name": "Barcode Facility", "subject.codes": "x"},
])
def test_a_question_about_a_name_or_a_type_runs_as_it_was_written(query):
    ''' Those are for everyone: a cost center is found by its name, and a
        reader may ask which DOIs carry one.
    '''
    for person in EVERYONE_ELSE:
        assert _ns(person)['guard_code_filter'](query) == query
    assert _ns(CURATOR)['guard_code_filter'](query) is query


@pytest.mark.parametrize('query', [
    # What no tag's code is: true of a DOI because of the cost center it carries.
    {"jrc_tag.code.code": {"$ne": "CC10070"}},
    {"jrc_tag.code.code": {"$nin": ["SUP1"]}},
    {"jrc_tag.code.code": {"$not": {"$regex": "^CC1"}}},
    {"jrc_tag.code": {"$exists": False}},
    {"jrc_tag": {"$not": {"$elemMatch": {"code.code": {"$regex": "^CC1"}}}}},
    # Nothing asked: $options with no $regex to go with.
    {"jrc_tag.code.code": {"$options": "i"}},
    # By position: that entry may be the cost center.
    {"jrc_tag.1.code.code": "CC10070"},
    {"jrc_tag.0.code": {"code": "CC10070", "active": True}},
    # A whole entry, a whole code, or a whole list.
    {"jrc_tag": {"name": "Shared Instrument Fund", "code": {"code": "CC10070", "active": True},
                 "type": "cost_center"}},
    {"jrc_tag": [{"name": "Shared Instrument Fund", "code": {"code": "CC10070"}}]},
    {"jrc_tag.code": {"code": "CC10070", "active": True}},
    {"jrc_tag": {"$all": [{"$elemMatch": {"code.code": "CC10070"}}]}},
    {"jrc_tag": {"$elemMatch": {"code.code": "CC10070"}, "$size": 2}},
    {"jrc_tag": {"$in": [[{"name": "x", "code": {"code": "CC10070"}}]]}},
    # Code, or a description of the whole record.
    {"$where": "this.jrc_tag[1].code.code == 'CC10070'"},
    {"$or": [{"doi": "10.1/x"}, {"$where": "true"}]},
    {"$jsonSchema": {"properties": {"jrc_tag": {"items": {"properties": {"code": {}}}}}}},
    {"$expr": {"$in": ["CC10070", "$jrc_tag.code.code"]}},
    {"$expr": {"$function": {"body": "function(d) { return true }", "args": ["$$ROOT"],
                             "lang": "js"}}},
    {"$expr": {"$gt": [{"$size": {"$objectToArray": "$$CURRENT"}}, 40]}},
    {"$expr": {"$eq": [{"$getField": {"$concat": ["jrc_", "tag"]}}, None]}},
    {"$and": [{"doi": "10.1/x"}, {"$nor": [{"jrc_tag.code.code": {"$ne": "CC10070"}}]}]},
])
def test_a_filter_on_a_code_that_cannot_be_put_that_way_is_refused(query):
    for person in EVERYONE_ELSE:
        with pytest.raises(ValueError) as refused:
            _ns(person)['guard_code_filter'](query)
        # The reason is for the caller to read; it gives no code back.
        assert 'CC10070' not in str(refused.value)
    assert _ns(CURATOR)['guard_code_filter'](query) is query


def test_both_custom_query_routes_hold_the_filter_to_the_rule():
    api = _segment('show_dois_custom')
    order = [api.index("query = guard_code_filter(ipd['query'])"),
             api.index("raise InvalidUsage(str(err), 400) from err"),
             api.index("rows = DB['dis'].dois.find(query, {'_id': 0})")]
    assert order == sorted(order)
    assert "find(ipd['query']" not in api
    page = _segment('show_doiui_custom')
    # After either form has built its filter (field and value, or a whole
    # query), and before the year is added and the filter is run.
    order = [page.index("payload, ptitle = get_custom_payload(ipd, display_value)"),
             page.index("payload = ipd['query']"),
             page.index("payload = guard_code_filter(payload)"),
             page.index('title=render_warning("This filter cannot be run")'),
             page.index("rows = list(DB['dis'].dois.find(payload))")]
    assert order == sorted(order)
    assert page.count(".find(") == 1
    assert _users('guard_code_filter') == ['show_dois_custom', 'show_doiui_custom']


# --- a pipeline over a field the caller names ------------------------------

def test_the_grouping_page_cannot_be_pointed_at_a_code():
    ''' /doiui_group groups on a field the caller names in the address: a
        tag's code by its own path, the tags, or the whole record ("$ROOT"
        there is "$$ROOT" in the pipeline). The cost center entries are
        rewritten first, to their name and type; a DOI with no tags still has
        none, and every other entry is as it was.
    '''
    assert _ns(CURATOR)['cost_center_code_stages']() == []
    entry = {"$cond": [{"$eq": ["$$tag.type", 'cost_center']},
                       {"name": "$$tag.name", "type": "$$tag.type"}, "$$tag"]}
    for person in EVERYONE_ELSE:
        assert _ns(person)['cost_center_code_stages']() == [{"$addFields": {"jrc_tag": {"$cond": [
            {"$isArray": "$jrc_tag"},
            {"$map": {"input": "$jrc_tag", "as": "tag", "in": entry}},
            "$jrc_tag"]}}}]
    page = _segment('show_grouped_dois')
    order = [page.index('payload.insert(0, {"$unwind": f"${unwind}"})'),
             page.index("payload[:0] = cost_center_code_stages()"),
             page.index("rows = DB['dis'].dois.aggregate(payload)")]
    assert order == sorted(order)
    line = next(text for text in page.splitlines() if "cost_center_code_stages()" in text)
    assert line == "    payload[:0] = cost_center_code_stages()", 'always, not under an if'
    # The one page that takes a field path for a pipeline from the address.
    routes = re.findall(r"@app\.route\('([^']*<string:field>[^']*)'", SOURCE)
    assert sorted(routes) == ['/doiui_group/<string:field>',
                              '/doiui_group/<string:field>/<string:unwind>',
                              '/subscriptionlist/<path:sub>/<string:field>',
                              '/subscriptionlist/<path:sub>/<string:field>/<string:stype>']
    assert _users('cost_center_code_stages') == ['show_grouped_dois']


# --- pages -----------------------------------------------------------------

def _events(person, processes):
    ns = _ns(person, processing=_Coll([{'type': 'doi', 'key': '10.1/x',
                                         'processes': processes}]))
    ns.update({'cell': cell, 'render_table': render_table,
               'user_display_name': lambda user: user or ''})
    exec(_segment('get_processing_events'), ns)                     # pylint: disable=W0122
    return str(ns['get_processing_events']('10.1/x'))


def test_the_processing_tab_names_the_cost_center_without_its_code():
    processes = [
        {'action': 'tag_added', 'timestamp': '2026-12-16T10:00:00.1', 'notes': 'Doe Lab'},
        {'action': 'costcenter_added', 'timestamp': '2026-12-16T11:00:00.1',
         'notes': 'added CC10070 (Shared Instrument Fund)'},
        {'action': 'costcenter_removed', 'timestamp': '2026-12-16T12:00:00.1',
         'notes': 'removed CC10070 (Shared Instrument Fund)'}]
    for person in (CURATOR, _person('admin')):
        shown = _events(person, processes)
        assert "Processing events (3)" in shown
        assert 'added CC10070 (Shared Instrument Fund)' in shown
    for person in EVERYONE_ELSE:
        shown = _events(person, processes)
        # Every event is still there, with what happened and to which tag.
        assert "Processing events (3)" in shown
        assert 'costcenter_added' in shown and 'costcenter_removed' in shown
        assert '>added Shared Instrument Fund<' in shown
        assert '>removed Shared Instrument Fund<' in shown
        assert 'CC10070' not in shown
    # The only reader of a DOI's events.
    readers = [name for name in _FUNCS
               if 'DB[\'dis\'].processing.find_one({"type": "doi"' in _segment(name)]
    assert readers == ['get_processing_events']


def test_the_tag_page_shows_the_code_to_a_curator_only():
    details = _segment('get_tag_details')
    assert "html += cost_center_rows(center, sees_cost_center_codes())" in details
    assert _users('cost_center_rows') == ['get_tag_details']
    assert _users('cost_center_named') == ['get_tag_details']
    rows = _segment('cost_center_rows')
    assert ("    if show_code:\n"
            "        html += f\"<tr><td>Code</td>") in rows
    assert rows.count("center.get('code')") == 1


# --- /tag_metrics ----------------------------------------------------------

def _centers_tab(used, centers, show_codes):
    ns = {'escape': escape, 'quote': quote, 'safe': safe, 'fcell': fcell,
          'render_table': render_table, 'stat_cards': stat_cards,
          '_cost_centers': lambda: centers}
    exec(_segment('tag_metrics_cost_centers'), ns)                  # pylint: disable=W0122
    return str(ns['tag_metrics_cost_centers'](used, show_codes))


LIST = {'CC10070': {'code': 'CC10070', 'name': 'Shared Instrument Fund', 'active': True},
        'CC10080': {'code': 'CC10080', 'name': 'Imaging Program', 'active': False},
        'CC10090': {'code': 'CC10090', 'name': 'Doe Lab', 'active': True,
                    'left_out': {'why': 'lab', 'name': 'Doe Lab'}}}
USED = {('CC10070', 'Shared Instrument Fund'): {'Crossref': 3, 'DataCite': 1},
        ('CC10080', 'Imaging <Old> Program'): {'Crossref': 0, 'DataCite': 2},
        ('CC99999', 'Closed Fund'): {'Crossref': 1, 'DataCite': 0}}


@pytest.mark.parametrize('show_codes', [True, False])
def test_the_cost_centers_tab_lists_the_cost_centers_on_dois(show_codes):
    html = _centers_tab(USED, LIST, show_codes)
    # Counted: cost centers in use, tags, and how many are on offer (active
    # and not left out).
    for label, value in (("Cost centers on DOIs", "3"), ("Cost center tags", "7"),
                         ("Offered for tagging", "1")):
        assert label in html and re.search(rf">\s*{value}\s*<", html), label
    assert "<a href='/tag/Shared%20Instrument%20Fund'>Shared Instrument Fund</a>" in html
    assert "<span style='color: lime;'>Active</span>" in html
    # A name is escaped, and one that has changed on the list is pointed out.
    assert "Imaging &lt;Old&gt; Program" in html and "Imaging <Old> Program" not in html
    assert "<span style='color: yellow;'>Inactive</span> &middot; now named Imaging Program" in html
    assert "<span style='color: yellow;'>Not on the list</span>" in html
    # A count opens its DOIs by the tag's name, as on the Tags tab; a zero is
    # plain text.
    assert html.count("onclick='nav_post(") == 4
    assert ("<a href='#' onclick='nav_post(\"jrc_tag.name\",\"Shared Instrument Fund\","
            "\"Crossref\")'>3</a>") in html
    assert 'jrc_tag.code' not in html
    # Most used first.
    order = [html.index('Shared Instrument Fund</a>'), html.index('Imaging &lt;Old&gt;'),
             html.index('Closed Fund</a>')]
    assert order == sorted(order)
    assert "costcentertable" in html


def test_the_code_column_is_there_for_a_curator_and_for_nobody_else():
    with_codes = _centers_tab(USED, LIST, True)
    without = _centers_tab(USED, LIST, False)
    for code in ('CC10070', 'CC10080', 'CC99999'):
        assert f">{code}<" in with_codes
        assert code not in without
    assert ">Code<" in with_codes and "Code" not in without
    assert "The Code column is shown to curators and administrators only." in with_codes
    assert "curators" not in without
    # One column fewer, and the footer's label spans one fewer.
    assert with_codes.count('<th') == without.count('<th') + 1
    assert "colspan='3'" in with_codes or 'colspan="3"' in with_codes
    assert "colspan='2'" in without or 'colspan="2"' in without


@pytest.mark.parametrize('show_codes', [True, False])
def test_the_cost_centers_tab_with_nothing_to_show_or_no_list(show_codes):
    assert "No DOI carries a cost center tag." in _centers_tab({}, LIST, show_codes)
    html = _centers_tab({('CC10070', 'Shared Instrument Fund'): {'Crossref': 1, 'DataCite': 0}},
                        None, show_codes)
    assert "Offered for tagging" not in html and "&mdash;" in html


def test_the_cost_centers_tab_is_for_everyone_and_its_codes_are_not():
    page = _segment('show_tag_metrics')
    order = [page.index("panes = [('tags', 'Tags', tags_body)"),
             page.index("('costcenters', 'Cost centers',\n"
                        "              tag_metrics_cost_centers(centers, "
                        "sees_cost_center_codes()))]"),
             page.index("if active_tab not in [key for key, _, _ in panes]:"),
             page.index("''.join(tab_button(key, label, active_tab == key) "
                        "for key, label, _ in panes)"),
             page.index("''.join(tab_pane(key, body, active_tab == key) "
                        "for key, _, body in panes)")]
    assert order == sorted(order)
    assert _users('tag_metrics_cost_centers') == ['show_tag_metrics']
    # The per-tag count is grouped with the type and the code, so a cost
    # center can be told from the rest; the code goes to the tab and nowhere
    # else on the page.
    assert '"type": "$jrc_tag.type",' in page and '"code": "$jrc_tag.code.code"},' in page
    assert page.count("row['_id'].get('code')") == 1 and page.count("'code'") == 1
    assert ("counted.append(centers.setdefault((str(row['_id'].get('code') or ''), name),"
            ) in page
    # In the Tags table a cost center says so, where a tag that is neither
    # that nor a supervisory organization says "No".
    order = [page.index("if name in orgs:"), page.index("elif name in center_names:"),
             page.index("org = \"<span style='color: #8ecbff;'>Cost center</span>\"")]
    assert order == sorted(order)


# --- a person's cost center -------------------------------------------------

PERSON = {'nameFirstPreferred': 'Jane', 'nameLastPreferred': 'Doe', 'supOrgName': 'Doe Lab',
          'supOrgCode': 'SUP1', 'ccDescr': 'Shared Instrument Fund', 'costCenter': 'CC10070',
          'userIdO365': 'doej@example.org'}


def _people_page(rec):
    ns = {'render_table': render_table, 'safe': safe, 'escape': escape}
    for name in ('PEOPLE_LABELS', 'PEOPLE_SECTIONS'):
        exec(_cut(_ASSIGNS[name]), ns)                              # pylint: disable=W0122
    exec(_segment('_people_record_html'), ns)                       # pylint: disable=W0122
    return str(ns['_people_record_html'](rec))


def test_a_people_record_keeps_the_cost_center_name_and_loses_the_code():
    ''' /peoplerec shows a person's People record, as a page and as JSON, and
        the record names the person's cost center by name and by code. The
        name is for everyone; the code is for the readers a tag's code is for.
    '''
    for person in EVERYONE_ELSE:
        shown = _ns(person)['people_record_for_reader'](PERSON)
        assert shown == {key: val for key, val in PERSON.items() if key != 'costCenter'}
        page = _people_page(shown)
        assert "Shared Instrument Fund" in page and ">Cost center<" in page
        assert "CC10070" not in page and "Cost center code" not in page
        # A supervisory organization's code is not a cost center's.
        assert ">SUP1<" in page
    assert PERSON['costCenter'] == 'CC10070', 'the record itself is left as it came'
    for person in (CURATOR, _person('admin')):
        shown = _ns(person)['people_record_for_reader'](PERSON)
        assert shown is PERSON
        assert ">CC10070<" in _people_page(shown)
    # Taken out before either form is made, so the page and the JSON answer
    # are both written from what is left.
    route = _segment('peoplerec')
    order = [route.index("rec = JRC.call_people_by_id(eid)"),
             route.index("rec = people_record_for_reader(rec)"),
             route.index("result['data'] = rec"),
             route.index("html = _people_record_html(rec)")]
    assert order == sorted(order)
    assert _users('people_record_for_reader') == ['peoplerec']
    assert _users('_people_record_html') == ['peoplerec']
    # The one field of a People record that holds the code, and the functions
    # that fetch a record: only /peoplerec sends one out (the others read a
    # photograph and the names of organizations).
    assert sorted(name for name in _FUNCS if 'costCenter' in _segment(name)) == ['peoplerec']
    assert sorted(name for name in _FUNCS if 'JRC.call_people_by_id(' in _segment(name)) == [
        '_refresh_photo', 'orcid_affiliation', 'peoplerec', 'split_affiliations']


# --- the account -----------------------------------------------------------

def test_the_places_a_code_can_be_read_are_the_ones_above():
    ''' A cost center's code is in the cost_center collection and in the tag
        entries on DOIs. Whoever reads either is on this list, with what keeps
        the code from a reader who may not see it. A new reader fails here.
    '''
    # The collection: two functions read it...
    assert sorted(name for name in _FUNCS if '.cost_center.' in _segment(name)) == [
        '_cost_centers', 'cost_center_named']
    # ...for the Curate tab (curators only, see test_doi_curation.py), the
    # Cost centers tab (told whether to show codes) and the tag page (the same).
    assert _users('_cost_centers') == ['_costcenter_section', '_save_cost_center_action',
                                       'tag_metrics_cost_centers']
    assert _users('cost_center_named') == ['get_tag_details']
    # The entries: a tag's code is asked for by path in one pipeline, the Tag
    # metrics count, and is otherwise only named by the guard and its notes.
    assert sorted(name for name in _FUNCS if 'jrc_tag.code' in _segment(name)) == [
        '_guard_code_condition', '_names_code', 'guard_code_filter', 'show_dois_custom',
        'show_tag_metrics']
    assert _segment('show_dois_custom').count('jrc_tag.code') == 1     # its API description
    # The Curate tab's own reading of the entries is past its curator check.
    panel = _segment('curate_panel')
    order = [panel.index("if not curator:"),
             panel.index("html += _costcenter_section(section, row, edoi, button, muted)")]
    assert order == sorted(order)
    assert _users('_cost_center_tags') == ['_costcenter_section', '_save_cost_center']
    assert _users('_costcenter_section') == ['curate_panel']
    handler = _segment('doi_edit')
    assert handler.index("_save_cost_center_action(row, me, action)") \
        > handler.index("elif not curator:")
    assert _users('_save_cost_center') == ['_save_cost_center_action']
    assert _users('_save_cost_center_action') == ['doi_edit']
