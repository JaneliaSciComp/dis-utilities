''' CITATION.cff builder for GitHub repositories.

    Ported from the standalone github-cff-generator (0.2.0) so the web app
    carries no dependency on a package that is not published yet. Differences
    from that tool, all deliberate:
      - plain requests + PyYAML instead of PyGithub/pydantic/typer/rich, so the
        image gains no new packages;
      - the DIS author roster is consulted directly (the caller passes a
        look-up function over the orcid collection) instead of over HTTP, and
        is always on - it is the point of putting this in DIS;
      - nothing here touches Flask or the database, so it is testable alone.

    Design rules kept from the original: the title is the repository name,
    never owner/repo or with a version; every optional field is omitted rather
    than written empty; bots are skipped; single-word names become entities;
    emails are opt-in; the contributor table shows every judgment call.
'''

from datetime import date, datetime, timezone
import json
import re
import time
from urllib.parse import quote
from zoneinfo import ZoneInfo
import dateutil.parser
import requests
import yaml

API = "https://api.github.com"
TIMEOUT = 15
MESSAGE = "If you use this software, please cite it using the metadata from this file."
NON_SPDX = {"NOASSERTION", "OTHER"}
SPDX_SHAPE = re.compile(r"^[A-Za-z0-9.+-]+$")
ISO_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
PARENTHESIZED = re.compile(r"\s*\([^)]*\)")
# GitHub owner and repository names: letters, digits, hyphen, underscore, dot.
SLUG = re.compile(r"^[A-Za-z0-9](?:[A-Za-z0-9._-]*)$")
# A pasted browser URL may carry more path (/tree/main, /releases, ...).
REPO_URL = re.compile(r"^(?:https?://|ssh://git@|git@)?(?:www\.)?github\.com[:/]([^/\s]+)/([^/\s]+?)"
                      r"(?:\.git)?(?:/\S*)?$", re.I)
SHORT = re.compile(r"^([^/\s]+)/([^/\s]+?)(?:\.git)?$")
JANELIA_AFFILIATION = "Janelia Research Campus, Howard Hughes Medical Institute"


class CffError(Exception):
    ''' A problem to show the user (bad input, GitHub refusal, invalid output) '''


def parse_repo(text):
    ''' Owner and repository name from a GitHub URL or owner/repo.
        Both parts are checked against GitHub's own character set, so nothing
        user-supplied can reach the API path unescaped.
        Keyword arguments:
          text: URL or owner/repo
        Returns:
          (owner, repo)
    '''
    text = (text or "").strip()
    # A query string or fragment is never part of the repository.
    text = re.split(r"[?#]", text, maxsplit=1)[0]
    match = REPO_URL.match(text) or SHORT.match(text)
    if not match or not all(SLUG.match(part) and part not in ('.', '..')
                            for part in match.groups()):
        raise CffError(f"'{text}' is not a GitHub repository (use https://github.com/owner/repo "
                       "or owner/repo)")
    return match.group(1), match.group(2)


def clean_name(full):
    ''' A display name as it should appear in a citation: nicknames in
        parentheses dropped, whitespace collapsed, nothing else changed.
        Keyword arguments:
          full: display name
        Returns:
          Cleaned name
    '''
    return " ".join(PARENTHESIZED.sub(" ", full or "").split())


def split_name(full):
    ''' (given, family) from a full name; a single word is all family
        Keyword arguments:
          full: full name
        Returns:
          Tuple of given, family
    '''
    parts = (full or "").split()
    if not parts:
        return "", ""
    if len(parts) == 1:
        return "", parts[0]
    return " ".join(parts[:-1]), parts[-1]


class GitHub:
    ''' Minimal GitHub REST client: GET with optional token, rate limit aware '''

    def __init__(self, token=None):
        self.session = requests.Session()
        self.session.headers.update({"Accept": "application/vnd.github+json",
                                     "X-GitHub-Api-Version": "2022-11-28",
                                     "User-Agent": "dis-utilities-cff"})
        if token:
            self.session.headers["Authorization"] = f"Bearer {token}"
        self.authenticated = bool(token)
        self.remaining = None
        self.limit = None
        self.expires = None

    def get(self, path, params=None, optional=False):
        ''' GET a path. A 404 is the only failure optional=True tolerates (a repository
            with no release has no "latest" one). Everything else - the network
            being down, a rate limit, a refused token - is an error: a run that
            quietly lost a contributor's profile would hand back a nameless
            author that looks like real data.
            Keyword arguments:
              path: path under api.github.com
              params: query parameters
              optional: return None for a 404
            Returns:
              Decoded JSON, or None (a 204, or a tolerated 404)
        '''
        try:
            resp = self.session.get(f"{API}{path}", params=params, timeout=TIMEOUT)
        except requests.RequestException as err:
            raise CffError(f"Could not reach GitHub ({type(err).__name__}); please try "
                           "again") from err
        self.remaining = resp.headers.get("X-RateLimit-Remaining", self.remaining)
        # Present only for a token that has an expiry.
        self.expires = resp.headers.get("github-authentication-token-expiration") \
            or self.expires
        if resp.status_code == 200:
            return resp.json()
        if resp.status_code == 204:  # an empty repository has no contributors
            return None
        # GitHub says why in the body (an org policy refusing the token, SSO
        # not authorized, a lifetime limit); the bare status hides all of it.
        try:
            body = resp.json()
            why = str(body.get("message") or "").strip() if isinstance(body, dict) else ""
        except ValueError:
            why = ""
        # Primary limit (none remaining) or secondary/abuse limit (some remaining, but
        # told to slow down: Retry-After, or the message says so).
        if resp.status_code in (403, 429) and (self.remaining == "0"
                                               or resp.headers.get("Retry-After")
                                               or "rate limit" in why.lower()):
            raise CffError(self.exhausted_message(resp.headers.get("X-RateLimit-Reset"),
                                                  resp.headers.get("Retry-After")))
        if resp.status_code == 401:
            raise CffError("GitHub rejected the token (expired, revoked or mistyped)")
        if resp.status_code == 404:
            if optional:
                return None
            raise CffError("GitHub says that repository does not exist, or is private")
        raise CffError(f"GitHub returned {resp.status_code} for {path}"
                       + (f": {why}" if why else ""))

    def exhausted_message(self, reset, retry_after=None):
        ''' What to tell the user when the request budget is gone
            Keyword arguments:
              reset: X-RateLimit-Reset (epoch seconds) or None
              retry_after: Retry-After (seconds) or None, sent with secondary limits
            Returns:
              Message
        '''
        when = ""
        if retry_after and str(retry_after).isdigit():
            when = f" GitHub asks you to wait about {int(retry_after)} seconds."
        elif reset and str(reset).isdigit():
            minutes = max(1, (int(reset) - int(time.time()) + 59) // 60)
            when = f" It resets in about {minutes} minute{'' if minutes == 1 else 's'}."
        if self.authenticated:
            return f"The GitHub rate limit for this token is used up.{when}"
        return ("The GitHub rate limit is used up (without a token it is 60 requests an hour, "
                f"shared by everyone using this server).{when} Enter your own GitHub token "
                "to use your own allowance.")

    def require(self, needed, what):
        ''' Refuse to start work the remaining budget cannot finish, rather than
            dying partway with a half-built file. /rate_limit is free.
            Keyword arguments:
              needed: requests the work will make
              what: description for the message
        '''
        try:
            data = self.get("/rate_limit", optional=True)
        except CffError as err:
            # The budget check is a courtesy: if it cannot be made, the real
            # requests report any real problem. A rejected token is a real one.
            if "rejected" in str(err):
                raise
            return
        core = ((data or {}).get("resources") or {}).get("core")
        if not core:
            return
        self.remaining = str(core["remaining"])
        self.limit = core.get("limit")
        if core["remaining"] < needed:
            raise CffError(f"{what} needs about {needed} GitHub requests but only "
                           f"{core['remaining']} remain. "
                           + self.exhausted_message(core.get("reset")))


def orcid_from_accounts(accounts):
    ''' ORCID URL from a profile's social_accounts payload
        Keyword arguments:
          accounts: list of {provider, url}
        Returns:
          URL or None
    '''
    for acct in accounts or []:
        if str(acct.get("provider", "")).lower() == "orcid" and acct.get("url"):
            return str(acct["url"]).strip()
    return None


def company_as_affiliation(company):
    ''' A profile's company as an affiliation, unless it is a @handle
        Keyword arguments:
          company: free text
        Returns:
          Affiliation or None
    '''
    text = (company or "").strip()
    return None if not text or text.startswith("@") else text


def orcid_id(url):
    ''' Bare iD of an ORCID URL, upper case '''
    return url.rstrip("/").rsplit("/", 1)[-1].upper()


def build_author(user, name, orcid, affiliation, email):
    ''' One CFF author from a GitHub user
        Keyword arguments:
          user: GitHub user payload
          name: cleaned display name
          orcid: ORCID URL or None
          affiliation: affiliation or None
          email: email to include, or None
        Returns:
          Author dict (person, or entity when the name has no family part)
    '''
    if not name:
        return {"name": user["login"]}
    given, family = split_name(name)
    if not (given and family):
        return {"name": name}
    author = {"family-names": family, "given-names": given}
    for key, val in (("email", email), ("affiliation", affiliation), ("orcid", orcid)):
        if val:
            author[key] = val
    return author


class NoAliasDumper(yaml.SafeDumper):
    ''' safe_dump writes &id001/*id001 when one object appears twice in the data,
        which this tool refuses to read back (see problems) and CFF readers do not
        expect. Write every value out in full. '''

    def ignore_aliases(self, data):
        return True


def problems(cff_text):
    ''' Everything wrong with a CITATION.cff, as sentences (CFF 1.2.0 rules a
        generated file can plausibly break; not the whole schema).
        Keyword arguments:
          cff_text: YAML
        Returns:
          List of problems, empty when valid
    '''
    try:
        # Pasted files are untrusted: a handful of nested aliases ("billion
        # laughs") expands to gigabytes when loaded. A CITATION.cff has no use for
        # them, so refuse before loading rather than after.
        if any(isinstance(event, yaml.AliasEvent) for event in yaml.parse(cff_text)):
            return ["YAML anchors and aliases (&name, *name) are not supported"]
        data = yaml.safe_load(cff_text)
    except yaml.YAMLError as err:
        return [f"Invalid YAML: {err}"]
    if not isinstance(data, dict):
        return ["The file must be a YAML mapping"]
    out = [f"Missing required field: {field}"
           for field in ("cff-version", "message", "title", "authors") if field not in data]
    if out:
        return out
    if data["cff-version"] != "1.2.0":
        out.append("Only CFF version 1.2.0 is supported")
    for key in ("title", "message"):
        if not str(data[key]).strip():
            out.append(f"{key} must be non-empty")
    if not isinstance(data["authors"], list) or not data["authors"]:
        out.append("authors must be a non-empty list")
    else:
        for idx, auth in enumerate(data["authors"]):
            if not isinstance(auth, dict):
                out.append(f"authors[{idx}] must be a mapping")
            elif "name" in auth:
                if not str(auth["name"]).strip():
                    out.append(f"authors[{idx}]: name must be non-empty")
            elif not str(auth.get("family-names", "")).strip():
                out.append(f"authors[{idx}]: a person needs family-names")
    if "keywords" in data and (not isinstance(data["keywords"], list) or not data["keywords"]
                               or len(set(data["keywords"])) != len(data["keywords"])):
        out.append("keywords must be a non-empty list of unique values")
    if "license" in data:
        lic = data["license"]
        if not isinstance(lic, str) or not SPDX_SHAPE.match(lic) or lic.upper() in NON_SPDX:
            out.append(f"license {lic!r} is not an SPDX identifier")
    for key in ("url", "repository-code"):
        if key in data and not re.match(r"^https?://", str(data[key])):
            out.append(f"{key} must be an http(s) URL")
    if "date-released" in data and not ISO_DATE.match(str(data["date-released"])):
        out.append("date-released must be YYYY-MM-DD")
    if "doi" in data and not DOI_SHAPE.match(str(data["doi"])):
        out.append("doi must look like 10.xxxx/...")
    if "preferred-citation" in data:
        pref = data["preferred-citation"]
        if not isinstance(pref, dict) or not all(pref.get(key) for key in
                                                 ("type", "title", "authors")):
            out.append("preferred-citation needs a type, title and authors")
    return out


TOKEN_SHAPE = re.compile(r"^[A-Za-z0-9_]{20,255}$")


def expiry_info(raw):
    ''' A token's expiry header as a date and days remaining
        Keyword arguments:
          raw: github-authentication-token-expiration value, e.g.
               "2026-12-31 23:59:59 UTC", or None
        Returns:
          {"date": "YYYY-MM-DD", "days": int or None}, or None for no expiry
    '''
    if not raw:
        return None
    try:
        when = dateutil.parser.parse(raw)
        if when.tzinfo is None:
            when = when.replace(tzinfo=timezone.utc)
        return {"date": when.strftime("%Y-%m-%d"),
                "days": (when - datetime.now(timezone.utc)).days}
    except (ValueError, OverflowError):
        return {"date": str(raw), "days": None}


def token_status(token):
    ''' Whether a token works, when it expires and what is left of its allowance.
        /rate_limit does not count against the limit.
        Keyword arguments:
          token: GitHub token
        Returns:
          {"valid": True, "expires": expiry_info or None, "remaining": n, "limit": n}
        Raises:
          CffError: the token is malformed, rejected, or GitHub is unreachable
    '''
    gh = GitHub(valid_token(token))
    data = gh.get("/rate_limit")
    core = (data.get("resources") or {}).get("core") or {}
    return {"valid": True, "expires": expiry_info(gh.expires),
            "remaining": core.get("remaining"), "limit": core.get("limit")}


def valid_token(token):
    ''' A GitHub token as given, or None for blank. Anything else must look like
        a token: it goes into an HTTP header, so nothing else may pass.
        Keyword arguments:
          token: user input
        Returns:
          Token or None
    '''
    token = (token or "").strip()
    if not token:
        return None
    if not TOKEN_SHAPE.match(token):
        raise CffError("That does not look like a GitHub token (letters, digits and "
                       "underscores only)")
    return token


DOI_SHAPE = re.compile(r"^10\.\d{4,9}/\S+$")
DOI_PREFIX = re.compile(r"^(?:https?://(?:dx\.)?doi\.org/|(?:dx\.)?doi\.org/|doi:\s*)", re.I)
ZENODO_DOI = re.compile(r"^10\.5281/zenodo\.(\d+)$")
DOI_RA = "https://doi.org/doiRA/"
CROSSREF = "https://api.crossref.org/works/"
DATACITE = "https://api.datacite.org/dois/"
# CFF reference types for what a registrar calls a thing.
CROSSREF_TYPES = {"journal-article": "article", "book": "book", "monograph": "book",
                  "edited-book": "book", "proceedings-article": "conference-paper",
                  "dataset": "dataset"}
DATACITE_TYPES = {"JournalArticle": "article", "Book": "book", "BookChapter": "generic",
                  "ConferencePaper": "conference-paper", "Dataset": "dataset",
                  "Software": "software"}


def normalize_doi(text):
    ''' A DOI from a bare DOI, doi: form or doi.org URL; lower case
        Keyword arguments:
          text: user input
        Returns:
          Normalized DOI, or None for blank
    '''
    text = DOI_PREFIX.sub("", (text or "").strip()).strip().rstrip(".,;")
    if not text:
        return None
    if not DOI_SHAPE.match(text):
        raise CffError(f"'{text}' is not a DOI (expected 10.xxxx/...)")
    return text.lower()


def orcid_url(value):
    ''' ORCID iD or URL as the https URL CFF wants, or None
        Keyword arguments:
          value: any form of an ORCID iD
        Returns:
          URL or None
    '''
    match = re.search(r"(\d{4}-\d{4}-\d{4}-\d{3}[\dXx])", value or "")
    return f"https://orcid.org/{match.group(1).upper()}" if match else None


def _person(given, family, orcid, name=None, personal=False):
    ''' A CFF author from name parts. personal=True says the registrar marked the
        creator as a person, so a bare "Family, Given" name may be split; an
        organization name ("University of X, Santa Barbara") never is. '''
    given, family = (given or "").strip(), (family or "").strip()
    if personal and not (given and family) and name and "," in name:
        family, given = (part.strip() for part in name.split(",", 1))
    if given and family:
        out = {"family-names": family, "given-names": given}
        if orcid_url(orcid):
            out["orcid"] = orcid_url(orcid)
        return out
    name = (name or f"{given} {family}").strip()
    return {"name": name} if name else None


def parse_record(rec):
    ''' The citation-relevant fields of a Crossref or DataCite record (the same
        JSON the DIS dois collection holds)
        Keyword arguments:
          rec: Crossref message, or DataCite attributes
        Returns:
          dict: registrar, title, authors, year, container, volume, issue, pages,
                publisher, cff_type, kind, concept
    '''
    out = {"authors": []}
    if "DOI" in rec:  # Crossref
        out["registrar"] = "Crossref"
        out["title"] = " ".join(((rec.get("title") or [""])[0] or "").split())
        for auth in rec.get("author") or []:
            person = _person(auth.get("given"), auth.get("family"), auth.get("ORCID"),
                             auth.get("name"))
            if person:
                out["authors"].append(person)
        parts = None
        for key in ("issued", "published", "published-print", "published-online", "created"):
            found = ((rec.get(key) or {}).get("date-parts") or [[None]])[0]
            if found and found[0]:
                parts = found
                break
        out["year"] = parts[0] if parts else None
        out["container"] = (rec.get("container-title") or [""])[0] or None
        out["volume"], out["issue"] = rec.get("volume"), rec.get("issue")
        out["pages"] = rec.get("page")
        out["publisher"] = rec.get("publisher")
        out["kind"] = rec.get("type")
        out["cff_type"] = CROSSREF_TYPES.get(rec.get("type"), "generic")
        out["concept"] = None
        return out
    out["registrar"] = "DataCite"  # DataCite
    out["title"] = " ".join((((rec.get("titles") or [{}])[0]).get("title") or "").split())
    for auth in rec.get("creators") or []:
        orcid = next((ident.get("nameIdentifier") for ident in auth.get("nameIdentifiers") or []
                      if str(ident.get("nameIdentifierScheme", "")).upper() == "ORCID"), None)
        person = _person(auth.get("givenName"), auth.get("familyName"), orcid, auth.get("name"),
                         personal=auth.get("nameType") == "Personal")
        if person:
            out["authors"].append(person)
    out["year"] = rec.get("publicationYear")
    cont = rec.get("container") or {}
    out["container"] = cont.get("title")
    out["volume"], out["issue"] = cont.get("volume"), cont.get("issue")
    out["pages"] = None
    pub = rec.get("publisher")
    out["publisher"] = pub.get("name") if isinstance(pub, dict) else pub
    kind = (rec.get("types") or {}).get("resourceTypeGeneral")
    out["kind"] = kind
    out["cff_type"] = DATACITE_TYPES.get(kind, "generic")
    out["concept"] = next((str(rel.get("relatedIdentifier")).lower()
                           for rel in rec.get("relatedIdentifiers") or []
                           if rel.get("relationType") == "IsVersionOf"
                           and rel.get("relatedIdentifierType") == "DOI"), None)
    return out


def _safe_parse(rec):
    ''' parse_record, or None for a record whose shape is not what was expected
        (registrars and old DIS records vary; one odd field must not end the run) '''
    try:
        return parse_record(rec)
    except (AttributeError, IndexError, KeyError, TypeError, ValueError):
        return None


def _get_json(url):
    ''' GET JSON; returns (status_code, json or None); raises on network failure '''
    resp = requests.get(url, timeout=TIMEOUT, headers={"User-Agent": "dis-utilities-cff",
                                                       "Accept": "application/json"})
    try:
        return resp.status_code, resp.json()
    except ValueError:
        return resp.status_code, None


def check_doi(doi, find_local=None, guess_datacite=None):
    ''' Find out whether a DOI exists and what it is.
        The DIS dois collection first (no network); otherwise doi.org says which
        registration agency holds it, and that agency's API gives the record. A
        DOI that is not registered is reported, not raised: a Zenodo DOI may
        be minted after the CITATION.cff is written.
        Keyword arguments:
          doi: normalized DOI
          find_local: function(doi) -> record or None, over the DIS dois collection
          guess_datacite: function(doi) -> bool, a prefix heuristic used only
                          when doi.org cannot be reached
        Returns:
          dict: doi, status (found|not_found|unchecked|registered), source, note,
                record (parse_record output or None)
    '''
    out = {"doi": doi, "status": "unchecked", "source": None, "note": "", "record": None}
    try:
        local = find_local(doi) if find_local else None
    except Exception:  # pylint: disable=broad-exception-caught
        local = None
    if local:
        record = _safe_parse(local)
        if record:
            out.update(status="found", source="DIS", record=record)
        else:
            out.update(status="unchecked", source="DIS", note="the DIS record could not be read")
        return out
    try:
        code, body = _get_json(DOI_RA + quote(doi, safe="/"))
        if code != 200 or not isinstance(body, list):
            # A server error is not an answer: "does not exist" must come from
            # doi.org saying so, not from it failing.
            out.update(status="unchecked", note=f"doi.org returned {code}")
            return out
        agency = (body[0] if body else {}).get("RA")
        if not agency:
            out.update(status="not_found", source="doi.org")
            return out
        out["source"] = "doi.org"
    except requests.RequestException:
        agency = "DataCite" if guess_datacite and guess_datacite(doi) else "Crossref"
        out.update(source="guess", note=f"doi.org could not be reached; assumed {agency} "
                                        "from the DOI's shape")
    if agency not in ("Crossref", "DataCite"):
        out.update(status="registered", note=f"registered with {agency}; no metadata to read")
        return out
    try:
        if agency == "Crossref":
            code, body = _get_json(CROSSREF + quote(doi, safe="/"))
            rec = (body or {}).get("message") if code == 200 else None
        else:
            code, body = _get_json(DATACITE + quote(doi, safe="/"))
            rec = ((body or {}).get("data") or {}).get("attributes") if code == 200 else None
    except requests.RequestException:
        out.update(status="unchecked", note=f"{agency} could not be reached")
        return out
    if rec:
        record = _safe_parse(rec)
        if record:
            out.update(status="found", record=record)
        else:
            out.update(status="unchecked", note=f"the {agency} record could not be read")
    elif code == 404:
        out.update(status="not_found")
    else:
        out.update(status="unchecked", note=f"{agency} returned {code}")
    return out


def software_doi_warnings(info):
    ''' Warnings about a DOI offered as the software's own
        Keyword arguments:
          info: check_doi output
        Returns:
          List of warnings
    '''
    doi, rec, out = info["doi"], info["record"], []
    if info["status"] == "not_found":
        out.append(f"DOI {doi} is not registered (yet). It is written to the file anyway; "
                   "that is fine if you will mint it after the release.")
    elif info["status"] == "unchecked":
        out.append(f"DOI {doi} could not be checked ({info['note'] or 'no answer'}); "
                   "it is written as given.")
    elif info["status"] == "registered":
        out.append(f"DOI {doi}: {info['note']}.")
    if rec:
        if rec["concept"]:
            out.append(f"{doi} is a version DOI. The concept DOI {rec['concept']} covers every "
                       "version of the software and is usually the one to cite.")
        if rec["kind"] != "Software":
            out.append(f"{doi} is registered as {rec['kind'] or 'an unspecified type'}, "
                       "not as software.")
    if info["note"] and info["status"] == "found":
        out.append(f"DOI {doi}: {info['note']}.")
    return out


ROSTER_LOOKUP_LIMIT = 50


def preferred_citation(info, roster=None):
    ''' A CFF preferred-citation block from a checked DOI
        Keyword arguments:
          info: check_doi output (status found)
          roster: optional function(name, login) -> {orcid,...}; fills ORCIDs the
                  registrar did not carry, for people it matches (only the first
                  ROSTER_LOOKUP_LIMIT authors: each look-up is a database query,
                  and a consortium paper can name thousands)
        Returns:
          dict, or None when nothing could be read
    '''
    rec = info["record"]
    if not rec or not rec["title"] or not rec["authors"]:
        return None
    authors = []
    for number, auth in enumerate(rec["authors"]):
        auth = dict(auth)
        if roster and number < ROSTER_LOOKUP_LIMIT and "family-names" in auth \
                and "orcid" not in auth:
            try:
                found = roster(f"{auth['given-names']} {auth['family-names']}", "") or {}
            except Exception:  # pylint: disable=broad-exception-caught
                found = {}
            if found.get("orcid"):
                auth["orcid"] = found["orcid"]
        authors.append(auth)
    out = {"type": rec["cff_type"], "title": rec["title"], "authors": authors,
           "doi": info["doi"]}
    try:
        out["year"] = int(rec["year"])
    except (KeyError, TypeError, ValueError):
        pass  # no usable year: leave the field out rather than write a wrong one
    if rec.get("container") and rec["cff_type"] in ("article", "conference-paper"):
        out["journal" if rec["cff_type"] == "article" else "collection-title"] = rec["container"]
    for key in ("volume", "issue"):
        if rec.get(key):
            out[key] = str(rec[key])
    if rec.get("pages"):
        first, _, last = str(rec["pages"]).partition("-")
        out["start"] = first
        if last:
            out["end"] = last
    if rec.get("publisher"):
        out["publisher"] = {"name": rec["publisher"]}
    return out


def parse_release_date(text):
    ''' YYYY-MM-DD string as a date, or None for blank
        Keyword arguments:
          text: user input
        Returns:
          date or None
    '''
    text = (text or "").strip()
    if not text:
        return None
    if not ISO_DATE.match(text):
        raise CffError(f"The release date must be YYYY-MM-DD, not '{text}'")
    try:
        return date.fromisoformat(text)
    except ValueError as err:
        raise CffError(f"'{text}' is not a real date") from err


RAW = "https://raw.githubusercontent.com"
MAX_CFF_BYTES = 200_000
STATE_KEYS = ("repo", "owner", "name", "html_url", "people", "bots", "warnings")
UPDATABLE = ("version", "date-released", "doi")


def existing_cff(owner, name):
    ''' The repository's current CITATION.cff text, or None.
        raw.githubusercontent.com is not the API, so this costs none of the
        request allowance.
        Keyword arguments:
          owner: repository owner
          name: repository name
        Returns:
          File text, or None (absent, too large, or unreachable)
    '''
    try:
        resp = requests.get(f"{RAW}/{owner}/{name}/HEAD/CITATION.cff", timeout=TIMEOUT,
                            headers={"User-Agent": "dis-utilities-cff"})
    except requests.RequestException:
        return None
    if resp.status_code != 200 or len(resp.content) > MAX_CFF_BYTES:
        return None
    return resp.text


def gather(repo_text, roster=None, token=None, version=None, released=None,
           affiliation=None, include_emails=False, max_contributors=30,
           doi=None, cite_doi=None, find_doi=None, guess_datacite=None):
    ''' Read everything the file needs from GitHub, the DIS roster and the DOI
        registrars, once. build() then makes the file from this plus the user's
        choices without touching the network, so a run costs one pass of GitHub
        requests, not two. The result is plain JSON-able data.
        Keyword arguments:
          repo_text: URL or owner/repo
          roster: function(name, login) -> {orcid, affiliation, note, failed} or None
          token: GitHub token (optional; raises the rate limit)
          version: version to write instead of the latest release's tag
          released: release date string (YYYY-MM-DD) instead of the release's
          affiliation: affiliation for every person
          include_emails: put public profile emails in the file
          max_contributors: most contributors to consider
          doi: the software's own DOI; checked, and written even if not registered yet
          cite_doi: a paper to cite with the software (preferred-citation)
          find_doi: function(doi) -> record or None over the DIS dois collection
          guess_datacite: function(doi) -> bool, fallback registrar guess
        Returns:
          State dict (see STATE_KEYS)
    '''
    owner, name = parse_repo(repo_text)
    release_date = parse_release_date(released)
    doi, cite_doi = normalize_doi(doi), normalize_doi(cite_doi)
    max_contributors = max(1, min(int(max_contributors), 100))
    gh = GitHub(valid_token(token))
    base = f"/repos/{owner}/{name}"
    gh.require(4, "Reading the repository")
    repo = gh.get(base)
    release = gh.get(f"{base}/releases/latest", optional=True)
    topics = (gh.get(f"{base}/topics", optional=True) or {}).get("names") or []
    listed = gh.get(f"{base}/contributors", params={"per_page": max_contributors},
                    optional=True) or []
    # Two requests per person (profile and linked accounts).
    gh.require(2 * len(listed), f"Reading {len(listed)} contributor profiles")
    people, bots, warnings, failures = [], [], [], 0
    # DOI checks and the existing-file check make no GitHub API requests.
    cited = None
    if doi:
        warnings.extend(software_doi_warnings(check_doi(doi, find_doi, guess_datacite)))
    if cite_doi:
        cinfo = check_doi(cite_doi, find_doi, guess_datacite)
        cited = preferred_citation(cinfo, roster)
        if cinfo["status"] == "not_found":
            warnings.append(f"The cited DOI {cite_doi} is not registered, so no "
                            "preferred-citation was written.")
        elif cited is None:
            warnings.append(f"The cited DOI {cite_doi} could not be read "
                            f"({cinfo['note'] or 'no usable title and authors'}), so no "
                            "preferred-citation was written.")
        if cited and len(cinfo["record"]["authors"]) > ROSTER_LOOKUP_LIMIT:
            warnings.append(f"The cited paper has {len(cinfo['record']['authors']):,} authors; "
                            f"DIS ORCID look-ups were limited to the first {ROSTER_LOOKUP_LIMIT}.")
        # The gathered data travels through a form field, which the web server
        # caps (about 500 KB, counted after URL-encoding, which roughly triples
        # JSON); a consortium paper could exceed it on its own.
        if cited and len(json.dumps(cited)) > 120_000:
            cited = None
            warnings.append(f"The cited DOI {cite_doi} lists too many authors to carry through "
                            "this form, so no preferred-citation was written.")
    if existing_cff(owner, name) is not None:
        warnings.append("This repository already has a CITATION.cff. Building a new one "
                        "replaces any hand edits in it; to change only the version, date "
                        "and DOI, use Update instead.")
    for user in listed[:max_contributors]:
        contributions = int(user.get("contributions") or 0)
        if user.get("type") == "Bot" or user["login"].endswith("[bot]"):
            bots.append({"login": user["login"], "contributions": contributions})
            continue
        profile = gh.get(f"/users/{user['login']}", optional=True) or {}
        display = clean_name(profile.get("name") or "")
        orcid = orcid_from_accounts(gh.get(f"/users/{user['login']}/social_accounts",
                                           optional=True))
        notes = ["ORCID from GitHub profile"] if orcid else []
        roster_aff = None
        found = None
        if roster and display:
            try:
                found = roster(display, user["login"])
            except Exception as err:  # pylint: disable=broad-exception-caught
                found = {"note": f"DIS failed ({type(err).__name__})", "failed": True}
        if found:
            failures += 1 if found.get("failed") else 0
            if found.get("orcid") and orcid:
                if orcid_id(found["orcid"]) == orcid_id(orcid):
                    notes.append("ORCID confirmed by DIS")
                else:
                    notes.append(f"ORCID differs: GitHub {orcid_id(orcid)}, "
                                 f"DIS {orcid_id(found['orcid'])}")
            elif found.get("note"):
                notes.append(found["note"])
            orcid = orcid or found.get("orcid")
            roster_aff = found.get("affiliation")
        where = affiliation or roster_aff or company_as_affiliation(profile.get("company"))
        people.append({"login": user["login"], "name": display, "contributions": contributions,
                       "alumni": bool(found and found.get("alumni")), "orcid": orcid or "",
                       "affiliation": where or "", "note": "; ".join(notes),
                       "email": (profile.get("email") or "") if include_emails else ""})
    if failures:
        warnings.append(f"The DIS roster could not be consulted for {failures} "
                        "contributor(s); their ORCID and affiliation come from GitHub only.")
    spdx = (repo.get("license") or {}).get("spdx_id")
    return {"v": 1, "repo": f"{owner}/{name}", "owner": owner, "name": repo["name"],
            "description": repo.get("description") or "", "html_url": repo["html_url"],
            "homepage": (repo.get("homepage") or "").strip(),
            "license": spdx if spdx and spdx.upper() not in NON_SPDX else "",
            "topics": topics,
            "version": str(version or (release or {}).get("tag_name") or ""),
            "date": release_date.isoformat() if release_date
                    else ((release or {}).get("published_at") or "")[:10],
            "doi": doi or "", "cited": cited, "people": people, "bots": bots,
            "warnings": warnings, "remaining": gh.remaining, "limit": gh.limit,
            "authenticated": gh.authenticated, "expires": expiry_info(gh.expires)}


def check_state(state):
    ''' Refuse a state that is not what gather() produced (it travels through the
        browser, so it can be stale, truncated or edited).
        Keyword arguments:
          state: decoded state
    '''
    ok = isinstance(state, dict) and all(key in state for key in STATE_KEYS) \
        and isinstance(state["people"], list) and isinstance(state["bots"], list) \
        and isinstance(state["warnings"], list) \
        and all(isinstance(per, dict) and isinstance(per.get("login"), str)
                for per in state["people"])
    if not ok:
        raise CffError("The contributor data is missing or damaged; please start over")


def parse_keywords(text):
    ''' Comma- or line-separated keywords, trimmed, without blanks or repeats
        Keyword arguments:
          text: user input
        Returns:
          List of keywords
    '''
    out = []
    for word in re.split(r"[,\n]", text or ""):
        word = " ".join(word.split())
        if word and word not in out:
            out.append(word)
    return out


def parse_extra_authors(text):
    ''' Authors added by hand, one per line: Given Family | ORCID | affiliation
        (the last two optional).
        Keyword arguments:
          text: user input
        Returns:
          List of author dicts
    '''
    out = []
    for line in (text or "").splitlines():
        line = line.strip()
        if not line:
            continue
        parts = [part.strip() for part in line.split("|")]
        name = clean_name(parts[0])
        raw_orcid = parts[1] if len(parts) > 1 else ""
        aff = parts[2] if len(parts) > 2 else ""
        if not name:
            raise CffError(f"An added author needs a name: '{line}'")
        if raw_orcid and not orcid_url(raw_orcid):
            raise CffError(f"'{raw_orcid}' is not an ORCID iD (0000-0000-0000-0000)")
        given, family = split_name(name)
        if given and family:
            author = {"family-names": family, "given-names": given}
            if raw_orcid:
                author["orcid"] = orcid_url(raw_orcid)
            if aff:
                author["affiliation"] = aff
        else:
            author = {"name": name}
        out.append(author)
    if len(out) > 50:
        raise CffError("At most 50 authors can be added by hand")
    return out


def _count(value):
    ''' A commit count that is safe to format: an int, else 0.
        The state comes back through the browser, so it may have been damaged.
        Keyword arguments:
          value: whatever was in the state
        Returns:
          A non-negative integer
    '''
    if isinstance(value, int) and not isinstance(value, bool) and value > 0:
        return value
    return 0


def _row(login, name, contributions, became, orcid="", affiliation="", note=""):
    ''' One line of the contributor table '''
    return {"login": login, "name": name, "contributions": _count(contributions),
            "became": became, "orcid": orcid, "affiliation": affiliation, "note": note}


def build(state, choice=None):  # pylint: disable=too-many-locals,too-many-branches
    ''' Make the CITATION.cff from gather()'s state and the user's choices.
        No network access.
        Keyword arguments:
          state: gather() output
          choice: dict, every key optional: include (set of logins; default all),
                  affiliation ({login: janelia|none}, required for alumni),
                  names ({login: name}), orcids ({login: iD or URL; blank removes}),
                  order ({login: position}), extra (text, see parse_extra_authors),
                  license (SPDX id; blank omits), keywords (text; blank omits)
        Returns:
          dict: cff, table, warnings, repo, plus the budget fields from the state
    '''
    check_state(state)
    choice = choice or {}
    include = choice.get("include")
    chosen, rows_out = [], []
    for idx, per in enumerate(state["people"]):
        login = per["login"]
        original = per.get("name") or ""
        display = clean_name((choice.get("names") or {}).get(login, original))
        if include is not None and login not in include:
            rows_out.append(_row(login, display, per.get("contributions", 0), "excluded"))
            continue
        notes = [per["note"]] if per.get("note") else []
        orcid = per.get("orcid") or None
        raw = (choice.get("orcids") or {}).get(login)
        if raw is not None:
            new = orcid_url(raw) if raw.strip() else None
            if raw.strip() and not new:
                raise CffError(f"'{raw.strip()}' is not an ORCID iD (0000-0000-0000-0000)")
            if (new or "") != (orcid or ""):
                notes.append("ORCID edited by you")
            orcid = new
        if display != clean_name(original):
            notes.append("name edited by you")
        where = per.get("affiliation") or None
        if per.get("alumni"):
            # A former employee's current affiliation is a person's call, not
            # the roster's: the roster only knows where they used to work.
            pick = (choice.get("affiliation") or {}).get(login)
            if pick not in ("janelia", "none"):
                raise CffError(f"Choose an affiliation for {display or login}")
            where = JANELIA_AFFILIATION if pick == "janelia" else None
            notes.append("alumnus: affiliation chosen by you")
        author = build_author({"login": login}, display, orcid, where,
                              per.get("email") or None)
        try:
            position = int((choice.get("order") or {}).get(login, idx + 1))
        except (TypeError, ValueError):
            position = idx + 1
        person = "family-names" in author
        chosen.append((position, idx, author,
                       _row(login, display, per.get("contributions", 0),
                            "person" if person else "entity", orcid or "",
                            (where or "") if person else "", "; ".join(notes))))
    chosen.sort(key=lambda item: (item[0], item[1]))
    authors = [item[2] for item in chosen]
    table = [item[3] for item in chosen]
    for extra in parse_extra_authors(choice.get("extra")):
        authors.append(extra)
        table.append(_row("", extra.get("name") or f"{extra['given-names']} "
                          f"{extra['family-names']}", 0,
                          "person" if "family-names" in extra else "entity",
                          extra.get("orcid", ""), extra.get("affiliation", ""),
                          "added by you"))
    table.extend(rows_out)
    table.extend(_row(bot["login"], "", bot.get("contributions", 0), "skipped (bot)")
                 for bot in state["bots"])
    warnings = list(state["warnings"])
    if state["people"] and not authors:
        raise CffError("Every contributor was unchecked; at least one author is required")
    if not authors:
        authors = [{"name": state["owner"]}]
        warnings.append(f"No contributors were found, so the owner ({state['owner']}) "
                        "is the only author.")
    lic = state.get("license") or ""
    if "license" in choice:
        lic = (choice["license"] or "").strip()
    if lic and (not SPDX_SHAPE.match(lic) or lic.upper() in NON_SPDX):
        raise CffError(f"'{lic}' is not an SPDX license identifier (for example "
                       "BSD-3-Clause or Apache-2.0)")
    topics = parse_keywords(choice["keywords"]) if "keywords" in choice \
        else (state.get("topics") or [])
    data = {"cff-version": "1.2.0", "message": MESSAGE, "title": state["name"],
            "authors": authors}
    if state.get("description"):
        data["abstract"] = state["description"]
    if state.get("version"):
        data["version"] = str(state["version"])
    if state.get("date"):
        data["date-released"] = state["date"]
    if state.get("doi"):
        data["doi"] = state["doi"]
    if str(state.get("homepage") or "").startswith(("http://", "https://")):
        data["url"] = state["homepage"]
    data["repository-code"] = state["html_url"]
    if lic:
        data["license"] = lic
    if topics:
        data["keywords"] = topics
    if state.get("cited"):
        data["preferred-citation"] = state["cited"]
    cff = yaml.dump(data, Dumper=NoAliasDumper, default_flow_style=False, sort_keys=False,
                    allow_unicode=True, width=80)
    found_problems = problems(cff)
    if found_problems:
        raise CffError("The generated file is not valid: " + "; ".join(found_problems))
    return {"cff": cff, "table": table, "warnings": warnings, "repo": state["repo"],
            "remaining": state.get("remaining"), "limit": state.get("limit"),
            "authenticated": state.get("authenticated"), "expires": state.get("expires"),
            "whose": state.get("whose")}


def generate(repo_text, roster=None, token=None, version=None, released=None,
             affiliation=None, include_emails=False, max_contributors=30, selection=None,
             doi=None, cite_doi=None, find_doi=None, guess_datacite=None):
    ''' gather() and, when a selection is given, build() in one call
        Keyword arguments:
          selection: None to only gather (returns {people, state, ...} for the user to
                     choose from), or build()'s choice dict to make the file; the
                     other arguments are gather()'s
        Returns:
          dict: the file (build), or the people and state to choose from (gather)
    '''
    state = gather(repo_text, roster, token, version, released, affiliation, include_emails,
                   max_contributors, doi, cite_doi, find_doi, guess_datacite)
    if selection is not None:
        return build(state, selection)
    return {"people": state["people"], "state": state, "warnings": state["warnings"],
            "repo": state["repo"], "remaining": state["remaining"], "limit": state["limit"],
            "authenticated": state["authenticated"], "expires": state["expires"],
            "table": [_row(bot["login"], "", bot["contributions"], "skipped (bot)")
                      for bot in state["bots"]]}


def _scalar(key, value):
    ''' A value as a YAML scalar that reads back as the string it is: quoted,
        because 1.2 is a float to YAML and 2026-11-24 a date.
        Keyword arguments:
          key: field name
          value: new value
        Returns:
          YAML text
    '''
    if key == "version" and value[:1] in ("'", '"'):
        return value
    return "'" + value.replace("'", "''") + "'"


def update_fields(content, changes):
    ''' Set top-level fields in an existing CITATION.cff, touching nothing else.
        A textual edit, not a parse-and-dump, so comments and hand edits survive.
        A key present is replaced in place; one absent is appended.
        Keyword arguments:
          content: the current file
          changes: field -> new value, fields from UPDATABLE only
        Returns:
          New file content
    '''
    for key in changes:
        if key not in UPDATABLE:
            raise CffError(f"Update changes {', '.join(UPDATABLE)} only, not '{key}'")
    out = content if content.endswith("\n") or not content else content + "\n"
    for key, value in changes.items():
        line = f"{key}: {_scalar(key, value)}"
        pattern = re.compile(rf"^{re.escape(key)}:[^\n]*(?:\n(?=[ \t]+\S)[^\n]*)*$", re.M)
        if pattern.search(out):
            out = pattern.sub(lambda _m, text=line: text, out, count=1)
        else:
            out += line + "\n"
    return out


def update_text(content, version=None, released=None, today=False, doi=None,
                find_doi=None, guess_datacite=None):
    ''' Change the release fields of an existing CITATION.cff and validate it
        Keyword arguments:
          content: the file text
          version: new version, or blank to leave it
          released: new release date (YYYY-MM-DD), or blank
          today: use today's date instead of released
          doi: the (concept) DOI to record, or blank
          find_doi, guess_datacite: as for check_doi
        Returns:
          dict: cff (new text), changes, warnings
    '''
    if not (content or "").strip():
        raise CffError("There is no CITATION.cff text to update")
    changes = {}
    if (version or "").strip():
        changes["version"] = version.strip()
    # Janelia's date, not the server's: a container clock is UTC, which is already
    # tomorrow for an afternoon release in Ashburn.
    when = datetime.now(ZoneInfo("America/New_York")).date() if today \
        else parse_release_date(released)
    if when:
        changes["date-released"] = when.isoformat()
    doi = normalize_doi(doi)
    if doi:
        changes["doi"] = doi
    if not changes:
        raise CffError("Nothing to update: give a version, a date and/or a DOI")
    after = update_fields(content, changes)
    found = problems(after)
    if found:
        raise CffError("The updated file would not be valid, so nothing was changed: "
                       + "; ".join(found))
    warnings = software_doi_warnings(check_doi(doi, find_doi, guess_datacite)) if doi else []
    return {"cff": after, "changes": changes, "warnings": warnings}


def roster_lookup_factory(find_by_family):
    ''' A roster function over the DIS orcid collection
        Keyword arguments:
          find_by_family: function(family) -> list of orcid records
        Returns:
          function(name, login) -> dict
    '''
    def lookup(display, _login):
        given, family = split_name(display)
        if not given or not family:
            return None
        wanted = given.lower()
        matches = []
        for row in find_by_family(family):
            families = {str(val).strip().lower() for val in row.get("family") or []}
            if family.lower() not in families:
                continue
            for variant in row.get("given") or []:
                text = str(variant).strip().lower()
                if text and (text == wanted or text.split()[0] == wanted.split()[0]):
                    matches.append(row)
                    break
        if not matches:
            return {"note": "not in DIS"}
        if len(matches) > 1:
            return {"note": f"DIS: {len(matches)} people match, skipped"}
        orcid = str(matches[0].get("orcid") or "").strip()
        # Departed, and not a contingent worker (who may return or stay on as
        # a collaborator): their current affiliation is for the user to say.
        alumni = matches[0].get("alumni") is True \
            and matches[0].get("workerType") != "Contingent Worker"
        # Only employees are Janelia's by affiliation; contingent workers and
        # anyone else on the roster keep whatever GitHub says.
        employee = matches[0].get("workerType") == "Employee"
        note = "ORCID from DIS" if orcid else "in DIS, no ORCID on record"
        if not employee:
            note += f"; {matches[0].get('workerType') or 'no worker type'}, so no roster affiliation"
        return {"orcid": f"https://orcid.org/{orcid}" if orcid else None,
                "affiliation": JANELIA_AFFILIATION if employee else None, "alumni": alumni,
                "note": note}
    return lookup
