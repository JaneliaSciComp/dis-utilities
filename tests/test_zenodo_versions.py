''' Which Zenodo DOIs count as versions for the "Filter versioned DOIs" button

    Zenodo mints a concept DOI and a DOI per version. A version record carries a
    DataCite relatedIdentifier "IsVersionOf" naming the concept; the concept only
    carries "HasVersion". The two functions are taken from dis_responder as they
    stand, so the page's Flask and database setup is not needed.
'''

import ast
from pathlib import Path
import re

RESPONDER_PATH = Path(__file__).resolve().parents[1] / 'api' / 'dis_responder.py'
NAMES = ('is_zenodo_version', 'is_version')


class FakeDL:                                          # pylint: disable=too-few-public-methods
    ''' doi_common, as far as is_version uses it: nothing here is a version by its own rules '''
    @staticmethod
    def is_version(_row):
        ''' doi_common's rules are not under test '''
        return False


def _functions(doi_common=FakeDL):
    source = RESPONDER_PATH.read_text(encoding='utf-8')
    tree = ast.parse(source)
    picked = [node for node in tree.body
              if isinstance(node, ast.FunctionDef) and node.name in NAMES]
    namespace = {'re': re, 'DL': doi_common}
    exec(compile(ast.Module(body=picked, type_ignores=[]),  # pylint: disable=exec-used
                 str(RESPONDER_PATH), 'exec'), namespace)
    return namespace


FUNCS = _functions()
CONCEPT = {'doi': '10.5281/zenodo.18330327',
           'relatedIdentifiers': [
               {'relatedIdentifier': 'https://github.com/example/tool/tree/v1.0.0',
                'relatedIdentifierType': 'URL', 'relationType': 'IsSupplementTo'},
               {'relatedIdentifier': '10.5281/zenodo.18330390',
                'relatedIdentifierType': 'DOI', 'relationType': 'HasVersion'}]}
VERSION = {'doi': '10.5281/zenodo.18330390',
           'relatedIdentifiers': [
               {'relatedIdentifier': '10.5281/zenodo.18330327',
                'relatedIdentifierType': 'DOI', 'relationType': 'IsVersionOf'}]}


def test_a_zenodo_version_is_a_version():
    assert FUNCS['is_version'](VERSION) is True


def test_the_concept_doi_is_not_a_version():
    assert FUNCS['is_version'](CONCEPT) is False


def test_a_zenodo_deposit_with_no_relations_is_not_a_version():
    assert FUNCS['is_version']({'doi': '10.5281/zenodo.1'}) is False
    assert FUNCS['is_version']({'doi': '10.5281/zenodo.1', 'relatedIdentifiers': None}) is False


def test_only_zenodo_dois_are_judged_by_the_link():
    # A DataCite DOI elsewhere with the same link is not one this rule speaks for
    other = dict(VERSION, doi='10.1234/not-zenodo')
    assert FUNCS['is_version'](other) is False


def test_the_rule_is_case_blind_about_the_doi():
    assert FUNCS['is_version'](dict(VERSION, doi='10.5281/ZENODO.18330390')) is True


def test_a_doi_that_doi_common_calls_a_version_still_is():
    yes = type('Yes', (), {'is_version': staticmethod(lambda _row: True)})
    assert _functions(yes)['is_version']({'doi': '10.7554/elife.1.2'}) is True
