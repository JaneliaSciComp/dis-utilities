''' The two names the site uses: the organization is "ORCID", and an identifier
    it issues is an "ORCiD" (plural "ORCiDs"). The forms that used to stand for
    the identifier - "ORCID iD", "ORCID ID", "ORCIDs" - must not come back in
    text a reader sees.

    This reads the source rather than a page: the rule covers every page, and
    no rig renders them all. It looks at what pages are built from - string
    literals, the docstrings the API documentation is made of (the ones with a
    YAML block), the templates and the page script. Comments, other docstrings
    and log lines are not text a reader sees, and are left alone.

    It cannot tell a bare "ORCID" that means the identifier from one that
    means the organization, except where the place settles it: a column headed
    with the bare name holds identifiers, on a page and in the file downloaded
    from it (a download takes the same names as its page). Elsewhere the page
    tests pin the wording where it matters (tests/test_orcid_signin.py for the
    sign-in pages).

    The same reading keeps the word "roster" off the pages. The people DIS
    knows are spoken of as what DIS has - "DIS's records", "a name DIS holds",
    "DIS has ... on record" - one person's entry is an "author record", and
    the collection, where a page names it, is "the DIS collection of Janelians
    and their ORCiDs".
'''

import ast
import re
from pathlib import Path

import pytest

API = Path(__file__).resolve().parents[1] / 'api'
OLD_FORMS = re.compile(r'ORCID iDs?\b|ORCID IDs?\b|ORCID ids?\b|ORCIDs\b|\bOrcids?\b')
# Old forms that stay, each for a reason.
ALLOWED = {
    # Returned as the reason an exchange failed, and only ever logged.
    'the token response carried no ORCID iD',
}
MODULES = sorted(path.name for path in API.glob('dis_*.py'))
PAGES = sorted(str(path.relative_to(API)) for path in
               list((API / 'templates').glob('*.html')) + [API / 'static' / 'js' / 'dis.js'])


def text_readers_see(source):
    ''' (line, text) for each string literal a page could be built from, and
        for each docstring the API documentation is built from. '''
    tree = ast.parse(source)
    skip = set()
    for node in ast.walk(tree):
        body = getattr(node, 'body', None)
        if isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)) \
           and body and isinstance(body[0], ast.Expr) \
           and isinstance(body[0].value, ast.Constant) and isinstance(body[0].value.value, str):
            # A docstring reaches a reader only through the API documentation,
            # which is built from the ones that carry a YAML block.
            if not re.search(r'^\s*---\s*$', body[0].value.value, re.M):
                skip.add(id(body[0].value))
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) \
           and node.func.id == 'print':
            skip.update(id(part) for part in ast.walk(node))
    for node in ast.walk(tree):
        if isinstance(node, ast.Constant) and isinstance(node.value, str) and id(node) not in skip:
            yield node.lineno, node.value


@pytest.mark.parametrize('name', MODULES)
def test_page_text_in_the_modules_calls_an_identifier_an_orcid_with_a_small_i(name):
    found = [f"{name}:{line}: {' '.join(text.split())[:90]}"
             for line, text in text_readers_see((API / name).read_text(encoding='utf-8'))
             if OLD_FORMS.search(text) and text not in ALLOWED]
    assert not found, '\n'.join(found)


@pytest.mark.parametrize('name', PAGES)
def test_the_templates_and_the_page_script_do_too(name):
    text = re.sub(r'<!--.*?-->', '', (API / name).read_text(encoding='utf-8'), flags=re.S)
    found = [f"{name}:{number}: {line.strip()[:90]}"
             for number, line in enumerate(text.split('\n'), 1) if OLD_FORMS.search(line)]
    assert not found, '\n'.join(found)


@pytest.mark.parametrize('name', MODULES)
def test_the_collection_dis_keeps_is_not_called_orcids(name):
    ''' DIS's own collection of people does not belong to ORCID and is not an
        identifier, and most of the people in it have no ORCiD. Calling it the
        "ORCID collection" or the "ORCID roster" misleads. Where a page names
        it, it is "the DIS collection of Janelians and their ORCiDs"; a record
        from it is an "author record" in the API documentation. '''
    found = [f"{name}:{line}: {' '.join(text.split())[:90]}"
             for line, text in text_readers_see((API / name).read_text(encoding='utf-8'))
             if re.search(r'ORCID (collection|roster|entries)\b', text)]
    assert not found, '\n'.join(found)


# "Roster" as a word in a sentence or a heading. A name in code that only
# contains it (roster_name) is not prose, and neither is the bare word used as
# a key: the rows of two reports carry the matched record under 'roster'.
ROSTER_WORD = re.compile(r'\brosters?\b', re.I)
ROSTER_KEY = 'roster'


@pytest.mark.parametrize('name', MODULES)
def test_page_text_in_the_modules_does_not_say_roster(name):
    ''' A page does not call the people DIS knows a roster. It says what DIS
        has: "DIS's records", "a name DIS holds", "DIS has ... on record", and
        "author record" for one person's entry. '''
    found = [f"{name}:{line}: {' '.join(text.split())[:90]}"
             for line, text in text_readers_see((API / name).read_text(encoding='utf-8'))
             if ROSTER_WORD.search(text) and text != ROSTER_KEY]
    assert not found, '\n'.join(found)


@pytest.mark.parametrize('name', PAGES)
def test_the_templates_and_the_page_script_do_not_say_roster(name):
    text = re.sub(r'<!--.*?-->', '', (API / name).read_text(encoding='utf-8'), flags=re.S)
    found = [f"{name}:{number}: {line.strip()[:90]}"
             for number, line in enumerate(text.split('\n'), 1) if ROSTER_WORD.search(line)]
    assert not found, '\n'.join(found)


def header_cells(source):
    ''' (line, text) for each column header handed to render_table or
        create_downloadable as a list, written in the call or assigned to a
        name in the same function. '''
    seen = set()
    for func in ast.walk(ast.parse(source)):
        if not isinstance(func, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        named = {}
        for node in ast.walk(func):
            if isinstance(node, ast.Assign) and isinstance(node.value, ast.List):
                for target in node.targets:
                    if isinstance(target, ast.Name):
                        named.setdefault(target.id, []).append(node.value)
        for node in ast.walk(func):
            if not isinstance(node, ast.Call):
                continue
            called = getattr(node.func, 'id', None) or getattr(node.func, 'attr', None)
            if called not in ('render_table', 'create_downloadable'):
                continue
            for arg in node.args:
                headers = [arg] if isinstance(arg, ast.List) else \
                    named.get(arg.id, []) if isinstance(arg, ast.Name) else []
                for header in headers:
                    for cell in header.elts:
                        if isinstance(cell, ast.Constant) and isinstance(cell.value, str):
                            seen.add((cell.lineno, cell.value))
    return sorted(seen)


@pytest.mark.parametrize('name', MODULES)
def test_a_column_of_identifiers_is_headed_orcid_with_a_small_i(name):
    ''' A column headed with the bare name holds identifiers, on a page and in
        the file downloaded from it: a download takes the same names as its
        page. '''
    found = [f"{name}:{line}: {cell}"
             for line, cell in header_cells((API / name).read_text(encoding='utf-8'))
             if re.match(r'ORCID\b', cell)]
    assert not found, '\n'.join(found)


def module_constant(name, module='dis_responder.py'):
    ''' The value of a literal assigned at module level. '''
    tree = ast.parse((API / module).read_text(encoding='utf-8'))
    for node in tree.body:
        if isinstance(node, ast.Assign) and any(getattr(target, 'id', None) == name
                                                for target in node.targets):
            return ast.literal_eval(node.value)
    raise AssertionError(f"{name} is not a module-level literal in {module}")


def test_the_labels_for_a_match_on_the_identifier_use_the_small_i():
    ''' Both labels say an author was matched on their identifier. The keys
        are doi_common's own match words, 'ORCID' among them, and stay as they
        are. One label is shown on a page and copied into its download; the
        other is also written into the notes of processing events. '''
    evidence = module_constant('EVIDENCE')
    assert set(evidence) == {'asserted', 'ORCID', 'name'}
    assert evidence['ORCID'][0] == 'ORCiD'
    matches = module_constant('AUTHOR_MATCHES')
    assert set(matches) == {'asserted', 'ORCID', 'name'}
    assert matches['ORCID'] == 'ORCiD match'


def test_the_header_check_reads_what_it_claims_to():
    source = (
        "def page():\n"
        "    header = ['Name', 'ORCID', 'Status']\n"
        "    other = ['ORCID']\n"
        "    html = create_downloadable('people', header, rows)\n"
        "    html += render_table(['Name', 'ORCID belongs to', 'ORCiD'], rows)\n"
        "    return DH.render_table(['Platform'], [['ORCID']])\n")
    assert [cell for _, cell in header_cells(source)] == [
        'Name', 'ORCID', 'Status', 'Name', 'ORCID belongs to', 'ORCiD', 'Platform']


def test_the_check_reads_what_it_claims_to():
    ''' A literal and a documented route are read; a comment, a plain docstring
        and a log line are not. '''
    source = (
        "def page():\n"
        "    ''' An ORCID iD in a plain docstring. '''\n"
        "    # an ORCID iD in a comment\n"
        "    print('an ORCID iD in a log line')\n"
        "    return 'an ORCID iD on a page'\n"
        "def route():\n"
        "    '''\n"
        "    Show an ORCID ID\n"
        "    ---\n"
        "    tags:\n"
        "      - People\n"
        "    '''\n"
        "    return f\"two ORCIDs for {1}\"\n")
    seen = [text for _, text in text_readers_see(source) if OLD_FORMS.search(text)]
    assert [' '.join(text.split()) for text in seen] == [
        'an ORCID iD on a page', 'Show an ORCID ID --- tags: - People', 'two ORCIDs for']
    for fine in ('your ORCiD', 'two ORCiDs', 'an ORCID record', 'OrcidProfile', 'ORCID-iD_icon'):
        assert not OLD_FORMS.search(fine), fine


def test_the_roster_check_reads_what_it_claims_to():
    ''' A sentence and a heading are caught; a key, a name in code, a comment
        and a log line are not. '''
    source = (
        "def page(row):\n"
        "    # on the roster, in a comment\n"
        "    print('the roster could not be read')\n"
        "    person = row['roster']\n"
        "    name = row.get('roster_name')\n"
        "    header = ['Name', 'Roster name']\n"
        "    return 'Nobody on the Janelia roster matched.'\n")
    seen = sorted(text for _, text in text_readers_see(source)
                  if ROSTER_WORD.search(text) and text != ROSTER_KEY)
    assert seen == ['Nobody on the Janelia roster matched.', 'Roster name']
