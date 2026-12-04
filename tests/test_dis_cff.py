''' Tests for api/dis_cff.py: CITATION.cff validation against the official CFF 1.2.0
    schema, the checks the schema cannot make, and the AI-tool rule. No network. '''

import time

import pytest

# dis_cff needs these to import. A checkout without them skips this file instead of
# failing to collect.
yaml = pytest.importorskip("yaml")
for _needed in ("jsonschema", "dateutil", "requests"):
    pytest.importorskip(_needed)

import dis_cff as C      # noqa: E402  pylint: disable=wrong-import-position

GOOD = """cff-version: 1.2.0
message: Please cite it.
title: tool
version: 1.0
date-released: 2026-12-01
doi: 10.5281/zenodo.1003150
license: BSD-3-Clause
repository-code: https://github.com/o/r
authors:
- family-names: Svirskas
  given-names: Rob
  orcid: https://orcid.org/0000-0002-1825-0097
- name: An Organization
"""


def edited(**fields):
    ''' GOOD with top-level fields replaced '''
    return yaml.safe_dump({**yaml.safe_load(GOOD), **fields}, sort_keys=False)


def test_good_file_is_valid():
    assert C.problems(GOOD) == []
    assert C.content_warnings(GOOD) == []


@pytest.mark.parametrize("text, expected", [
    (GOOD + "author: x\n", "did you mean 'authors'"),
    (GOOD.replace("1.2.0", "1.1.0", 1), "only CFF 1.2.0 is supported"),
    (edited(license="NOT-A-LICENSE"), "is not an SPDX identifier"),
    (edited(url="example.org"), "url must be a web address"),
    (edited(doi="https://doi.org/10.5281/zenodo.1"), "doi must be a bare DOI"),
    (edited(authors=[{"family-names": "A", "orcid": "0000-0002-1825-0097"}]),
     "authors[0].orcid must be an ORCID URL"),
    (edited(authors=[{}]), "a person needs family-names"),
    (edited(authors=[{"name": "X"}, {"name": "X"}]), "must not list the same entry twice"),
    (edited(**{"date-released": "2026-02-30"}), "must be a real date"),
    (GOOD + "version: 2\n", "appears twice"),
    ("a: &x [1]\nb: *x\n", "anchors and aliases"),
    ("- a\n", "must be a YAML mapping"),
])
def test_problems_are_reported_as_sentences(text, expected):
    assert any(expected in found for found in C.problems(text))


def test_unquoted_impossible_date_is_a_problem_not_a_crash():
    # PyYAML turns 2026-02-30 into a date and fails with a ValueError, not a YAMLError
    text = GOOD.replace("date-released: 2026-12-01", "date-released: 2026-13-45")
    assert any("not a real date" in found for found in C.problems(text))
    assert C.content_warnings(text) == []
    with pytest.raises(C.CffError, match="not a real date"):
        C.update_text(text, version="2")


def test_deeply_nested_file_is_a_problem_not_a_crash():
    text = GOOD + "x: " + "[" * 6000 + "]" * 6000 + "\n"
    assert any("nested too deeply" in found for found in C.problems(text))
    assert C.content_warnings(text) == []


def test_many_authors_validate_quickly():
    # jsonschema's own uniqueItems compares every pair: seconds for 2,000 authors
    authors = "".join(f"- family-names: F{i}\n  given-names: G\n" for i in range(3000))
    text = "cff-version: 1.2.0\nmessage: m\ntitle: t\nauthors:\n" + authors
    started = time.time()
    assert C.problems(text) == []
    assert time.time() - started < 3
    assert C.problems(text + "- family-names: F7\n  given-names: G\n") == [
        "authors must not list the same entry twice"]


def test_orcid_check_digit_is_a_warning_not_an_error():
    assert C.orcid_checksum_ok("0000-0002-1825-0097")
    assert C.orcid_checksum_ok("0000-0002-1694-233X")
    assert not C.orcid_checksum_ok("0000-0002-1825-0098")
    text = GOOD.replace("0097", "0098")
    assert C.problems(text) == []
    assert any("authors[0].orcid" in warning and "check digit" in warning
               for warning in C.content_warnings(text))


def test_licenses_are_case_normalized_and_cover_github_ids():
    assert C.license_ids()["apache-2.0"] == "Apache-2.0"
    for spdx in ("MIT", "BSD-3-Clause", "GPL-3.0", "AGPL-3.0", "MPL-2.0", "Unlicense", "CC0-1.0"):
        assert spdx.lower() in C.license_ids()
    assert "noassertion" not in C.license_ids()


def test_awkward_doi_becomes_a_link_in_the_preferred_citation():
    odd = "10.1002/1521-3773(20010316)40:6<988::aid-anie988>3.0.co;2-n"
    info = {"doi": odd, "record": {
        "title": "T", "cff_type": "article", "year": 2001, "container": None, "pages": None,
        "publisher": None, "authors": [{"family-names": "Doe", "given-names": "J"},
                                       {"family-names": "Doe", "given-names": "J"}]}}
    cited = C.preferred_citation(info)
    assert "doi" not in cited and "%3C988" in cited["url"]
    assert len(cited["authors"]) == 1       # identical entries are refused by CFF
    assert C.problems(edited(**{"preferred-citation": cited})) == []


def test_update_with_nothing_to_set_validates_and_returns_the_text():
    assert C.update_text(GOOD)["cff"] == GOOD
    with pytest.raises(C.CffError, match="not valid"):
        C.update_text("title: t\n")


def test_a_validation_error_keeps_its_problems_apart():
    # A page lists them one per line; str() still joins them
    with pytest.raises(C.CffError) as caught:
        C.update_text(GOOD + "author: x\nextra: 1\n", version="2")
    err = caught.value
    assert err.summary == "The updated file would not be valid, so nothing was changed"
    assert len(err.problems) == 2 and "did you mean 'authors'" in err.problems[0]
    assert str(err) == err.summary + ": " + "; ".join(err.problems)
    plain = C.CffError("Enter a repository")
    assert plain.problems == [] and str(plain) == plain.summary == "Enter a repository"


@pytest.mark.parametrize("login, name, expected", [
    ("claude", "", True), ("Claude[bot]", "", True), ("cursoragent", "", True),
    ("someone", "Claude Code", True), ("someone", "Copilot", True),
    ("CursorAgent", "", True), ("copilot-swe-agent[bot]", "", True),
    ("", "Claude Code", True), ("", "  github   COPILOT ", True),
    ("claudia", "Claudia Smith", False), ("rob", "Rob Svirskas", False),
    # A name or login that only starts like a tool's is a person; a bot that is
    # not an AI tool is handled as a bot, elsewhere
    ("claudia", "Claude Bernard", False), ("claude-lover", "", False),
    ("", "", False), ("dependabot[bot]", "", False)])
def test_ai_tools_are_recognized(login, name, expected):
    assert C.is_ai_tool(login, name) is expected


def test_ai_tool_cannot_be_added_as_an_author():
    with pytest.raises(C.CffError, match="AI tool"):
        C.parse_extra_authors("Claude Code")


# ---- private repositories (GitHub is faked; nothing is sent) ----------------

OWN, SHARED = "github_pat_" + "u" * 30, "ghp_" + "s" * 30
PRIVATE_CFF = "cff-version: 1.2.0\nmessage: m\ntitle: priv\nauthors:\n- name: Org\n"


class FakeResponse:
    ''' As much of a requests response as dis_cff reads '''
    def __init__(self, code=200, data=None, text=""):
        self.status_code, self.data, self.text = code, data, text
        self.content = text.encode()
        self.headers = {"X-RateLimit-Remaining": "50"}

    def json(self):
        return self.data


def fake_github(monkeypatch, readers, metadata_only=()):
    ''' A GitHub with one private repository, o/priv, holding a CITATION.cff, and
        one public one, o/pub.
        Keyword arguments:
          readers: tokens that may read the private one
          metadata_only: tokens that can see the private one but lack the Contents
                         permission, which its releases and files need
        Returns:
          List that collects (url, Authorization) for each file request
    '''
    api = {"/repos/o/priv": {"name": "priv", "private": True,
                             "html_url": "https://github.com/o/priv"},
           "/repos/o/priv/topics": {"names": []}, "/repos/o/priv/contributors": []}
    open_to_all = {"/rate_limit": {"resources": {"core": {"remaining": 4000, "limit": 5000}}},
                   "/repos/o/pub": {"name": "pub", "private": False,
                                    "html_url": "https://github.com/o/pub"}}
    allowed = {f"Bearer {token}" for token in readers}
    limited = {f"Bearer {token}" for token in metadata_only}

    class Session:
        def __init__(self):
            self.headers = {}

        def get(self, url, params=None, timeout=0):  # pylint: disable=unused-argument
            path = url.replace(C.API, "")
            auth = self.headers.get("Authorization")
            if path in open_to_all:
                return FakeResponse(data=open_to_all[path])
            if path == "/repos/o/priv/releases/latest" and auth in limited:
                return FakeResponse(403, {"message": "Resource not accessible by "
                                                     "personal access token"})
            if path in api and auth in allowed | limited:
                return FakeResponse(data=api[path])
            return FakeResponse(404, {"message": "Not Found"})

    calls = []

    def get(url, timeout=0, headers=None):  # pylint: disable=unused-argument
        auth = (headers or {}).get("Authorization")
        calls.append((url, auth))
        if url.startswith(C.API) and auth in allowed:
            return FakeResponse(text=PRIVATE_CFF)
        return FakeResponse(404, text="Not Found")

    monkeypatch.setattr(C.requests, "Session", Session)
    monkeypatch.setattr(C.requests, "get", get)
    return calls


def test_own_token_reads_a_private_repository(monkeypatch):
    calls = fake_github(monkeypatch, {OWN})
    state = C.gather("o/priv", token=OWN)
    assert state["name"] == "priv"
    assert any("This repository is private" in warning for warning in state["warnings"])
    assert any("already has a CITATION.cff" in warning for warning in state["warnings"])
    # With a token the file is asked for through the API; the token goes nowhere else
    assert calls == [(f"{C.API}/repos/o/priv/contents/CITATION.cff", f"Bearer {OWN}")]


def test_shared_token_does_not_open_a_private_repository(monkeypatch):
    # A server's own token can read it, but the person asking has not shown they can
    calls = fake_github(monkeypatch, {SHARED})
    with pytest.raises(C.CffError) as refused:
        C.gather("o/priv", token=SHARED, own_token=False)
    assert "enter a GitHub token of your own" in str(refused.value)
    assert "server's own token is never used" in str(refused.value)
    assert calls == []      # and the file was never asked for
    # The words are those for a repository GitHub would not show at all, so the
    # refusal does not confirm that the private repository exists
    with pytest.raises(C.CffError) as missing:
        C.gather("o/nothing", token=SHARED, own_token=False)
    assert str(missing.value) == str(refused.value)


def test_a_token_without_access_is_told_what_it_needs(monkeypatch):
    fake_github(monkeypatch, {OWN})
    with pytest.raises(C.CffError, match="your token cannot read it"):
        C.gather("o/priv", token="ghp_" + "x" * 30)
    with pytest.raises(C.CffError, match="enter a GitHub token of your own"):
        C.gather("o/priv")


def test_token_status_says_whether_the_token_can_read_the_repository(monkeypatch):
    # GitHub accepting a token says nothing about what the token can read
    limited = "github_pat_" + "n" * 30
    fake_github(monkeypatch, {OWN}, metadata_only={limited})
    status = C.token_status(OWN, "https://github.com/o/priv/tree/main")
    assert status["valid"] and status["remaining"] == 4000
    assert status["repo"] == {"name": "o/priv", "readable": True, "private": True, "note": ""}
    # A valid token that was not given the repository: GitHub will not show it
    assert C.token_status("ghp_" + "x" * 30, "o/priv")["repo"] == {
        "name": "o/priv", "readable": False, "private": False, "note": ""}
    # One that can see it but not read its releases and files
    lacking = C.token_status(limited, "o/priv")["repo"]
    assert lacking["readable"] is False and "Contents" in lacking["note"]
    assert C.token_status("ghp_" + "x" * 30, "o/pub")["repo"] == {
        "name": "o/pub", "readable": True, "private": False, "note": ""}


@pytest.mark.parametrize("repo", [None, "", "   ", "not a repository"])
def test_token_status_without_a_usable_repository_checks_only_the_token(monkeypatch, repo):
    fake_github(monkeypatch, {OWN})
    assert C.token_status(OWN, repo) == {"valid": True, "expires": None, "remaining": 4000,
                                         "limit": 5000, "repo": None}


def test_existing_cff_needs_a_token_for_a_private_repository(monkeypatch):
    calls = fake_github(monkeypatch, {OWN})
    assert C.existing_cff("o", "priv") is None
    assert calls == [(f"{C.RAW}/o/priv/HEAD/CITATION.cff", None)]
    assert C.existing_cff("o", "priv", OWN) == PRIVATE_CFF
    assert C.existing_cff("o", "priv", "ghp_" + "x" * 30) is None


def test_existing_cff_says_when_the_token_itself_is_refused(monkeypatch):
    def get(url, timeout=0, headers=None):  # pylint: disable=unused-argument
        if url.startswith(C.RAW):
            return FakeResponse(404)
        if "d" * 30 in headers["Authorization"]:
            return FakeResponse(401, text='{"message": "Bad credentials"}')
        return FakeResponse(403, text='{"message": "Resource not accessible by '
                                      'personal access token"}')
    monkeypatch.setattr(C.requests, "get", get)
    with pytest.raises(C.CffError, match="rejected the token"):
        C.existing_cff("o", "priv", "ghp_" + "d" * 30)
    with pytest.raises(C.CffError, match="Contents"):
        C.existing_cff("o", "priv", "ghp_" + "n" * 30)


def fake_file_hosts(monkeypatch, raw, api=None):
    ''' The two hosts a CITATION.cff is read from.
        Keyword arguments:
          raw, api: what each answers: a FakeResponse, or None for no answer at all
        Returns:
          List that collects (url, Authorization) for each request
    '''
    calls = []

    def get(url, timeout=0, headers=None):  # pylint: disable=unused-argument
        calls.append((url, (headers or {}).get("Authorization")))
        resp = raw if url.startswith(C.RAW) else api
        if resp is None:
            raise C.requests.ConnectionError("no answer")
        return resp

    monkeypatch.setattr(C.requests, "get", get)
    return calls


def test_read_cff_reads_through_the_api_when_given_a_token(monkeypatch):
    # The raw host answers from a cache that can be five minutes behind the repository
    calls = fake_file_hosts(monkeypatch, FakeResponse(text="old\n"), FakeResponse(text="new\n"))
    assert C.read_cff("o", "pub", OWN) == {"text": "new\n", "why": "", "cached": False}
    assert calls == [(f"{C.API}/repos/o/pub/contents/CITATION.cff", f"Bearer {OWN}")]
    del calls[:]
    assert C.read_cff("o", "pub") == {"text": "old\n", "why": "", "cached": True}
    assert calls == [(f"{C.RAW}/o/pub/HEAD/CITATION.cff", None)]     # no token, none sent


@pytest.mark.parametrize("api", [None, FakeResponse(500), FakeResponse(401),
                                 FakeResponse(403, text="API rate limit exceeded")])
def test_read_cff_falls_back_to_the_public_copy(monkeypatch, api):
    # The API not giving the file does not hide one that anybody can read
    calls = fake_file_hosts(monkeypatch, FakeResponse(text="public\n"), api)
    assert C.read_cff("o", "pub", OWN) == {"text": "public\n", "why": "", "cached": True}
    assert [auth for _, auth in calls] == [f"Bearer {OWN}", None]


@pytest.mark.parametrize("raw, api, token, why", [
    (FakeResponse(404), None, None, "absent"),
    (FakeResponse(404), FakeResponse(404), OWN, "absent"),
    (None, None, None, "unreachable"),
    (FakeResponse(503), None, None, "unreachable"),
    (FakeResponse(429), None, None, "unreachable"),
    (None, None, OWN, "unreachable"),
    # The API could not be asked, so a private repository's file cannot be ruled out
    (FakeResponse(404), None, OWN, "unreachable"),
    (FakeResponse(404), FakeResponse(500), OWN, "unreachable"),
    (FakeResponse(text="x" * (C.MAX_CFF_BYTES + 1)), None, None, "too large"),
    (FakeResponse(404), FakeResponse(text="x" * (C.MAX_CFF_BYTES + 1)), OWN, "too large"),
])
def test_read_cff_says_why_there_is_no_file_to_give(monkeypatch, raw, api, token, why):
    # "Absent" sends someone to build a new file, which would replace the one that is
    # there after all: it is said only when GitHub said so.
    fake_file_hosts(monkeypatch, raw, api)
    assert C.read_cff("o", "r", token) == {"text": None, "why": why, "cached": False}
    assert C.existing_cff("o", "r", token) is None


def test_a_file_is_read_with_unix_line_ends(monkeypatch):
    fake_file_hosts(monkeypatch, FakeResponse(text="authors:\r\n  - name: x\r\n"))
    text = C.read_cff("o", "r")["text"]
    assert text == "authors:\n  - name: x\n"
    assert C._author_indent(text) == 2                    # pylint: disable=protected-access
    assert C.unix_lines("a\r\nb\rc\n") == "a\nb\nc\n" and C.unix_lines(None) == ""


# ---- the DOI Zenodo holds for a repository (Zenodo is faked) ----------------

BADGE = f"{C.ZENODO}/badge/42.svg"
LATEST = f"{C.ZENODO}/badge/DOI/10.5281/zenodo.1001.svg"
RECORD = {"conceptdoi": "10.5281/ZENODO.1000", "metadata": {"version": "v1.2.3"}}


def fake_zenodo(monkeypatch, hops, record=(200, RECORD)):
    ''' A Zenodo that answers badge addresses with redirects
        Keyword arguments:
          hops: {address: (status, Location)}; any other address is a 404
          record: what the record lookup returns, as _get_json does
        Returns:
          List that collects each address asked for
    '''
    calls = []

    def get(url, timeout=0, headers=None, allow_redirects=True):  # pylint: disable=unused-argument
        calls.append(url)
        assert allow_redirects is False     # each hop is checked before it is followed
        code, location = hops.get(url, (404, None))
        resp = FakeResponse(code)
        resp.headers = {"Location": location} if location else {}
        return resp

    def get_json(url):
        calls.append(url)
        return record

    monkeypatch.setattr(C.requests, "get", get)
    monkeypatch.setattr(C, "_get_json", get_json)
    return calls


def test_zenodo_doi_follows_the_badge_to_the_doi_for_all_versions(monkeypatch):
    calls = fake_zenodo(monkeypatch, {BADGE: (301, "/badge/github/42.svg"),
                                      f"{C.ZENODO}/badge/github/42.svg": (302, LATEST)})
    assert C.zenodo_doi(42) == {"doi": "10.5281/zenodo.1000", "all_versions": True,
                                "latest": "10.5281/zenodo.1001", "version": "v1.2.3"}
    assert calls == [BADGE, f"{C.ZENODO}/badge/github/42.svg", f"{C.ZENODO}/api/records/1001"]


def test_zenodo_doi_is_none_for_a_repository_zenodo_does_not_archive(monkeypatch):
    calls = fake_zenodo(monkeypatch, {})
    assert C.zenodo_doi(42) is None
    assert calls == [BADGE]


@pytest.mark.parametrize("record", [(500, None), (200, []), (200, {"conceptdoi": "not a DOI"})])
def test_zenodo_doi_falls_back_to_the_latest_version(monkeypatch, record):
    # The badge named a DOI but the record could not say which DOI covers every version
    fake_zenodo(monkeypatch, {BADGE: (302, LATEST)}, record)
    found = C.zenodo_doi(42)
    assert found["doi"] == found["latest"] == "10.5281/zenodo.1001"
    assert found["all_versions"] is False


def test_zenodo_doi_does_not_follow_a_redirect_off_zenodo(monkeypatch):
    calls = fake_zenodo(monkeypatch, {BADGE: (302, "https://elsewhere.example/badge/42.svg")})
    assert C.zenodo_doi(42) is None
    assert calls == [BADGE]


def test_zenodo_doi_gives_up_on_a_redirect_loop(monkeypatch):
    calls = fake_zenodo(monkeypatch, {BADGE: (302, BADGE)})
    assert C.zenodo_doi(42) is None
    assert len(calls) == 4


@pytest.mark.parametrize("repo_id", [None, "", "abc", {}, []])
def test_zenodo_doi_asks_nothing_without_a_numeric_id(monkeypatch, repo_id):
    calls = fake_zenodo(monkeypatch, {})
    assert C.zenodo_doi(repo_id) is None
    assert calls == []


def test_zenodo_doi_is_none_when_zenodo_cannot_be_reached(monkeypatch):
    def get(*_args, **_kwargs):
        raise C.requests.ConnectionError("down")
    monkeypatch.setattr(C.requests, "get", get)
    assert C.zenodo_doi(42) is None


STATE = {"v": 1, "repo": "o/r", "owner": "o", "name": "r", "description": "", "homepage": "",
         "html_url": "https://github.com/o/r", "license": "", "topics": [], "version": "",
         "date": "", "doi": "", "cited": None, "people": [], "bots": [], "warnings": [],
         "found_doi": {"doi": "10.5281/zenodo.1000", "all_versions": True}}


def test_build_writes_the_found_doi_unless_it_is_declined_or_one_was_typed():
    assert yaml.safe_load(C.build(dict(STATE))["cff"])["doi"] == "10.5281/zenodo.1000"
    assert "doi" not in yaml.safe_load(C.build(dict(STATE), {"found_doi": False})["cff"])
    typed = dict(STATE, doi="10.5281/zenodo.7")
    assert yaml.safe_load(C.build(typed, {"found_doi": True})["cff"])["doi"] == "10.5281/zenodo.7"


@pytest.mark.parametrize("found", [None, "10.5281/zenodo.5", ["10.5281/zenodo.5"], {},
                                   {"doi": "javascript:alert(1)"}, {"doi": "10.1234/other"}])
def test_build_ignores_a_found_doi_that_is_not_zenodos(found):
    # The state comes back through the browser, so it is not trusted to be what was found
    assert "doi" not in yaml.safe_load(C.build(dict(STATE, found_doi=found))["cff"])


def test_build_reports_where_the_file_goes():
    built = C.build(dict(STATE, branch="main", has_cff=False))
    assert (built["branch"], built["has_cff"]) == ("main", False)
    older = C.build({key: val for key, val in STATE.items() if key != "found_doi"})
    assert (older["branch"], older["has_cff"]) == (None, None)


# ---- contributors who are not among a file's authors ------------------------

@pytest.mark.parametrize("one, other, expected", [
    (("Robert", "Svirskas"), ("Rob", "Svirskas"), True),        # a short form
    (("R.", "Svirskas"), ("Robert", "Svirskas"), True),         # an initial
    (("Robert A.", "Svirskas"), ("Robert", "Svirskas"), True),  # a middle initial
    (("José", "García"), ("Jose", "Garcia"), True),             # accents
    (("Ann", "van der Lee"), ("Ann", "Lee"), True),             # a particle
    (("Ro", "Svirskas"), ("Robert", "Svirskas"), False),        # too short to be a short form
    (("Ann", "Lee"), ("Bob", "Lee"), False),
    (("Ann", "Lee"), ("Ann", "Leigh"), False),
    (("", "Lee"), ("Ann", "Lee"), False),
    (("Ann", ""), ("Ann", "Lee"), False),
])
def test_same_person(one, other, expected):
    assert C._same_person(*one, *other) is expected       # pylint: disable=protected-access
    assert C._same_person(*other, *one) is expected       # pylint: disable=protected-access


@pytest.mark.parametrize("text, indent", [
    ("authors:\n- name: x\n", 0),
    ("authors:\n  - name: x\n", 2),
    ("authors:  # who\n\n    # first\n    - name: x\n", 4),
    ("title: t\npreferred-citation:\n  authors:\n    - name: x\n", 0),   # not the top-level list
    ("title: t\n", 0),
])
def test_author_indent(text, indent):
    assert C._author_indent(text) == indent               # pylint: disable=protected-access


TEAM_CFF = ("# hand-written\ncff-version: 1.2.0\nmessage: m\ntitle: team\nauthors:\n"
            "  - family-names: Svirskas\n    given-names: Rob\n"
            "  - name: mono\n"
            "  - family-names: Other\n    given-names: Someone\n"
            "    orcid: https://orcid.org/0000-0002-1825-0097\n")


def fake_team(monkeypatch, private=False, readers=()):
    ''' A GitHub with one repository, o/team: three people already in TEAM_CFF (by a
        short first name, by login and by ORCID iD), two who are not, a bot and an AI tool
        Keyword arguments:
          private: the repository is private
          readers: tokens that may read it when it is
    '''
    orcid = [{"provider": "orcid", "url": "https://orcid.org/0000-0002-1825-0097"}]
    api = {"/repos/o/team": {"name": "team", "private": private,
                             "html_url": "https://github.com/o/team"},
           "/repos/o/team/contributors": [
               {"login": "rob", "contributions": 9, "type": "User"},
               {"login": "Mono", "contributions": 8, "type": "User"},
               {"login": "renamed", "contributions": 7, "type": "User"},
               {"login": "ann", "contributions": 6, "type": "User"},
               {"login": "nameless", "contributions": 5, "type": "User"},
               {"login": "dependabot[bot]", "contributions": 4, "type": "Bot"},
               {"login": "claude", "contributions": 3, "type": "User"}],
           "/users/rob": {"name": "Robert Svirskas"}, "/users/Mono": {"name": None},
           "/users/renamed": {"name": "Entirely Different"}, "/users/renamed/social_accounts": orcid,
           "/users/ann": {"name": "Ann Lee", "company": "Example University"},
           "/users/ann/social_accounts": [{"provider": "orcid", "url": "orcid.org/0000-0001-5109-3700"}],
           "/users/nameless": {"name": ""}}
    allowed = {f"Bearer {token}" for token in readers}

    class Session:
        def __init__(self):
            self.headers = {}

        def get(self, url, params=None, timeout=0):  # pylint: disable=unused-argument
            path = url.replace(C.API, "")
            if private and path.startswith("/repos/") \
                    and self.headers.get("Authorization") not in allowed:
                return FakeResponse(404, {"message": "Not Found"})
            if path in api:
                return FakeResponse(data=api[path])
            return FakeResponse(404, {"message": "Not Found"})

    monkeypatch.setattr(C.requests, "Session", Session)


def test_new_contributors_lists_only_those_not_in_the_file(monkeypatch):
    fake_team(monkeypatch)
    found = C.new_contributors("https://github.com/o/team", TEAM_CFF)
    assert found["repo"] == "o/team" and found["considered"] == 5
    assert [per["login"] for per in found["new"]] == ["ann", "nameless"]
    assert [bot["login"] for bot in found["bots"]] == ["dependabot[bot]", "claude"]
    ann, nameless = found["new"]
    assert (ann["name"], ann["contributions"], ann["entry"]) == ("Ann Lee", 6, True)
    assert nameless["entry"] is False and "no name on GitHub" in nameless["note"]
    # Entries are indented like the file's own, an ORCID is written the way CFF wants
    # it, and the file with them pasted at the end is still valid
    assert found["snippet"] == ("  - family-names: Lee\n    given-names: Ann\n"
                                "    affiliation: Example University\n"
                                "    orcid: https://orcid.org/0000-0001-5109-3700\n")
    assert C.problems(TEAM_CFF + found["snippet"]) == []


def test_new_contributors_gives_a_former_employee_no_affiliation(monkeypatch):
    fake_team(monkeypatch)

    def roster(name, _login):
        return {"orcid": None, "affiliation": "Janelia Research Campus", "alumni": True,
                "note": "former employee"} if name == "Ann Lee" else None
    found = C.new_contributors("o/team", TEAM_CFF, roster=roster)
    assert "affiliation" not in found["snippet"]
    assert "add their current affiliation" in found["new"][0]["note"]


def test_new_contributors_finds_none_when_all_are_in_the_file(monkeypatch):
    fake_team(monkeypatch)
    everyone = TEAM_CFF + ("  - family-names: Lee\n    given-names: A.\n"
                           "  - alias: nameless\n    name: The Nameless Group\n")
    found = C.new_contributors("o/team", everyone)
    assert found["new"] == [] and found["snippet"] == "" and found["considered"] == 5


def test_new_contributors_needs_a_file_it_can_read(monkeypatch):
    fake_team(monkeypatch)
    with pytest.raises(C.CffError, match="authors cannot be compared") as bad:
        C.new_contributors("o/team", "authors: [")
    assert bad.value.problems
    # A file with no authors at all is readable: everyone with commits is new
    assert len(C.new_contributors("o/team", "title: t\n")["new"]) == 5


def test_new_contributors_keeps_a_shared_token_out_of_a_private_repository(monkeypatch):
    fake_team(monkeypatch, private=True, readers={OWN, SHARED})
    with pytest.raises(C.CffError, match="enter a GitHub token of your own"):
        C.new_contributors("o/team", TEAM_CFF, token=SHARED, own_token=False)
    assert len(C.new_contributors("o/team", TEAM_CFF, token=OWN)["new"]) == 2
