''' CITATION.cff builder for GitHub repositories.

    Ported from the standalone github-cff-generator (0.2.0) so the web app
    carries no dependency on a package that is not published yet. Differences
    from that tool, all deliberate:
      - plain requests + PyYAML instead of PyGithub/pydantic/typer/rich; the one
        addition is jsonschema, which checks files against the official CFF 1.2.0
        schema (cff_schema.json, below);
      - the DIS author roster is consulted directly (the caller passes a
        look-up function over the orcid collection) instead of over HTTP, and
        is always on - it is the point of putting this in DIS;
      - nothing here touches Flask or the database, so it is testable alone.

    Design rules kept from the original: the title is the repository name,
    never owner/repo or with a version; every optional field is omitted rather
    than written empty; bots and AI tools are skipped (AI tools are not authors);
    single-word names become entities;
    emails are opt-in; the contributor table shows every judgment call.
'''

from datetime import date, datetime, timezone
import difflib
import functools
import json
import os
import re
import textwrap
import time
import unicodedata
from urllib.parse import quote
from zoneinfo import ZoneInfo
import dateutil.parser
import jsonschema
import requests
import yaml

API = "https://api.github.com"
TIMEOUT = 15
MESSAGE = "If you use this software, please cite it using the metadata from this file."
NON_SPDX = {"NOASSERTION", "OTHER"}
ISO_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
# cff_schema.json is the unmodified JSON Schema of CFF 1.2.0, from
# https://github.com/citation-file-format/citation-file-format (tag 1.2.0), which
# is licensed CC BY 4.0 (https://creativecommons.org/licenses/by/4.0/). It is the
# schema that the cffconvert validator checks against.
CFF_SCHEMA = os.path.join(os.path.dirname(os.path.abspath(__file__)), "cff_schema.json")
MAX_PROBLEMS = 15
ORCID_URL = re.compile(r"^https://orcid\.org/(\d{4}-\d{4}-\d{4}-\d{3}[\dX])$")
PARENTHESIZED = re.compile(r"\s*\([^)]*\)")
# GitHub owner and repository names: letters, digits, hyphen, underscore, dot.
SLUG = re.compile(r"^[A-Za-z0-9](?:[A-Za-z0-9._-]*)$")
# A pasted browser URL may carry more path (/tree/main, /releases, ...).
REPO_URL = re.compile(r"^(?:https?://|ssh://git@|git@)?(?:www\.)?github\.com[:/]([^/\s]+)/([^/\s]+?)"
                      r"(?:\.git)?(?:/\S*)?$", re.I)
SHORT = re.compile(r"^([^/\s]+)/([^/\s]+?)(?:\.git)?$")
JANELIA_AFFILIATION = "Janelia Research Campus, Howard Hughes Medical Institute"


class CffError(Exception):
    ''' A problem to show the user (bad input, GitHub refusal, invalid output).
        A file that fails validation can have several things wrong with it: those
        are kept apart in problems, with the sentence that introduces them in
        summary, so a page can list them one per line. str() is the two joined.
    '''

    def __init__(self, message, problems=None):
        self.summary = message
        self.problems = list(problems or [])
        super().__init__(message + (": " + "; ".join(self.problems) if self.problems else ""))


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

    def __init__(self, token=None, own=True):
        ''' Keyword arguments:
              token: GitHub token, or None for anonymous requests
              own: the token is the user's own (False for a server's shared one).
                   Only the user's own token may open a private repository.
        '''
        self.session = requests.Session()
        self.session.headers.update({"Accept": "application/vnd.github+json",
                                     "X-GitHub-Api-Version": "2022-11-28",
                                     "User-Agent": "dis-utilities-cff"})
        if token:
            self.session.headers["Authorization"] = f"Bearer {token}"
        self.token = token
        self.authenticated = bool(token)
        self.own = bool(token) and own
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
            raise CffError(self.missing_message())
        if resp.status_code == 403 and path.startswith("/repos/") \
           and "not accessible" in why.lower():
            # A fine-grained token that reaches the repository but lacks a permission.
            # Of the repository requests made here, only releases need more than the
            # Metadata permission every such token has.
            raise CffError(f"GitHub would not let the token read {path} ({why}). A "
                           "fine-grained token needs the Contents (read) permission on "
                           "the repository.")
        raise CffError(f"GitHub returned {resp.status_code} for {path}"
                       + (f": {why}" if why else ""))

    def missing_message(self):
        ''' What a 404 for the repository means. GitHub answers 404, not 403, for a
            private repository the caller may not read, so "does not exist" and
            "private" cannot be told apart; say what would make a private one work.
            Returns:
              Message
        '''
        if self.own:
            # "The token is valid" and "I own the repository" are both true of a token
            # made for public repositories only, which is what GitHub offers first.
            return ("GitHub says that repository does not exist, or it is private and your "
                    "token cannot read it. A valid token limited to public repositories "
                    "cannot read a private one, even one you own. A fine-grained token "
                    "needs the repository's owner as its resource owner, that repository "
                    "selected, and Contents (read); a classic token needs the repo scope. "
                    "An organization may also have to approve or authorize the token.")
        # Said whenever a shared token is in use, whatever the repository, so it gives
        # nothing away; without it, "the server has a token" reads as "so why not?".
        shared = ("; this server's own token is never used for private repositories"
                  if self.authenticated else "")
        return ("GitHub says that repository does not exist, or it is private. For a private "
                f"repository, enter a GitHub token of your own that can read it{shared}.")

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


class UniqueKeyLoader(yaml.SafeLoader):
    ''' safe_load keeps the last of two identical keys without a word, so a file with
        two "version:" lines reads one of them and silently ignores the other (and an
        update would change the one that loses). Refuse them instead. '''

    def construct_mapping(self, node, deep=False):
        seen = set()
        for key_node, _value in node.value:
            try:
                key = self.construct_object(key_node, deep=True)
                hash(key)
            except TypeError:
                continue    # an unhashable key: the parent class reports it
            if key in seen:
                raise yaml.YAMLError(f"the key {key!r} appears twice "
                                     f"(line {key_node.start_mark.line + 1})")
            seen.add(key)
        return super().construct_mapping(node, deep=deep)


def _unique_items(validator, enabled, instance, _schema):
    ''' The schema's uniqueItems, by hashing. jsonschema's own compares every pair,
        which takes seconds for the few thousand authors of a consortium paper. '''
    if enabled and validator.is_type(instance, "array"):
        seen = set()
        for item in instance:
            key = json.dumps(item, sort_keys=True)
            if key in seen:
                yield jsonschema.ValidationError("has non-unique elements")
                return
            seen.add(key)


@functools.lru_cache(maxsize=1)
def schema_validator():
    ''' The validator for the official CFF 1.2.0 schema (loaded once). The "date"
        format is checked (so 2026-02-30 fails); "uri" is not, because that needs an
        extra package and the schema's own patterns already cover it.
    '''
    with open(CFF_SCHEMA, encoding="utf-8") as stream:
        schema = json.load(stream)
    validator = jsonschema.validators.extend(jsonschema.Draft7Validator,
                                             {"uniqueItems": _unique_items})
    return validator(schema, format_checker=jsonschema.FormatChecker())


@functools.lru_cache(maxsize=1)
def license_ids():
    ''' The SPDX identifiers CFF 1.2.0 accepts, as {lower case: as written} '''
    enum = schema_validator().schema["definitions"]["license-enum"]["enum"]
    return {ident.lower(): ident for ident in enum}


@functools.lru_cache(maxsize=1)
def doi_pattern():
    ''' What CFF 1.2.0 allows in a doi field. Narrower than what registrars issue:
        a few older DOIs hold characters such as < and > that it rejects. '''
    return re.compile(schema_validator().schema["definitions"]["doi"]["pattern"])


MAX_NESTING = 100


def _too_deep(text):
    ''' Is YAML text nested in brackets absurdly deep? PyYAML's parser slows down
        quadratically with depth (seconds at 3,000, minutes at the 200 KB cap) and
        then fails with a RecursionError, so refuse before parsing. A real CITATION.cff
        is two or three levels deep. A bracket in prose only makes this stricter.
    '''
    depth = 0
    for char in text:
        if char in "[{":
            depth += 1
            if depth > MAX_NESTING:
                return True
        elif char in "]}" and depth:
            depth -= 1
    return False


def _load(cff_text):
    ''' Parse a CITATION.cff safely
        Keyword arguments:
          cff_text: YAML
        Returns:
          Tuple of (data, problems): the mapping and [], or None and sentences
    '''
    if _too_deep(cff_text):
        return None, ["The file is nested too deeply to read"]
    try:
        # Pasted files are untrusted: a handful of nested aliases ("billion
        # laughs") expands to gigabytes when loaded. A CITATION.cff has no use for
        # them, so refuse before loading rather than after.
        if any(isinstance(event, yaml.AliasEvent) for event in yaml.parse(cff_text)):
            return None, ["YAML anchors and aliases (&name, *name) are not supported"]
        data = yaml.load(cff_text, Loader=UniqueKeyLoader)  # a SafeLoader: no objects
    except yaml.YAMLError as err:
        return None, [f"Invalid YAML: {err}"]
    except ValueError as err:
        # An unquoted date that is not a real one (date-released: 2026-02-30) reaches
        # the loader as a date and fails there, with no YAML error to catch.
        return None, [f"A date in the file is not a real date ({err}); dates are written "
                      "YYYY-MM-DD"]
    except RecursionError:
        return None, ["The file is nested too deeply to read"]
    if not isinstance(data, dict):
        return None, ["The file must be a YAML mapping"]
    return data, []


def _where(path):
    ''' A path into the file as authors[0].orcid '''
    out = ""
    for part in path:
        if isinstance(part, int):
            out += f"[{part}]"
        else:
            out += f".{part}" if out else str(part)
    return out


TYPE_NAMES = {"string": "text", "array": "a list", "object": "a mapping",
              "number": "a number", "integer": "a whole number", "boolean": "true or false"}
URL_KEYS = ("url", "repository", "repository-code", "repository-artifact", "license-url",
            "website")


def _hint(key):
    ''' What a field should look like, for the fields people most often get wrong
        Keyword arguments:
          key: field name
        Returns:
          Sentence ending ("must be ...") or None
    '''
    if key == "orcid":
        return "must be an ORCID URL such as https://orcid.org/0000-0002-1825-0097"
    if key == "doi":
        return ("must be a bare DOI such as 10.5281/zenodo.1003150, not a link (CFF also "
                "rejects a few characters that old DOIs hold, such as < and >)")
    if key == "email":
        return "must look like name@example.org"
    if key.startswith("date-"):
        return "must be a real date written YYYY-MM-DD"
    if key in URL_KEYS:
        return "must be a web address starting with http://, https://, ftp:// or sftp://"
    return None


def _describe(err):
    ''' A schema error as sentences
        Keyword arguments:
          err: jsonschema ValidationError (a leaf, not an anyOf/oneOf)
        Returns:
          List of sentences
    '''
    path = list(err.absolute_path)
    where = _where(path)
    key = next((part for part in reversed(path) if isinstance(part, str)), "")
    hint = _hint(key)
    kind = err.validator
    if kind == "required":
        return [f"Missing required field: {name}" if not path
                else f"{where}: missing required field: {name}"
                for name in err.validator_value if name not in err.instance]
    if kind == "additionalProperties":
        allowed = err.schema.get("properties", {})
        out = []
        for name in sorted(set(err.instance) - set(allowed)):
            close = difflib.get_close_matches(name, allowed, n=1)
            tip = f" (did you mean '{close[0]}'?)" if close else ""
            out.append(f"{where}: unknown field '{name}'{tip}" if path
                       else f"Unknown field '{name}'{tip}")
        return out
    if key == "cff-version":
        return [f"cff-version is {err.instance!r}; only CFF 1.2.0 is supported"]
    if kind in ("type", "pattern", "format") and hint:
        return [f"{where} {hint}"]
    if kind == "type":
        wanted = err.validator_value
        names = [TYPE_NAMES.get(name, name) for name in
                 (wanted if isinstance(wanted, list) else [wanted])]
        return [f"{where} must be {' or '.join(names)}"]
    if kind == "minLength":
        return [f"{where} must not be empty"]
    if kind == "minItems":
        return [f"{where} must not be an empty list"]
    if kind == "uniqueItems":
        return [f"{where} must not list the same entry twice"]
    if kind == "enum" and key == "license":
        return [f"license {err.instance!r} is not an SPDX identifier that CFF 1.2.0 "
                "accepts (see https://spdx.org/licenses/)"]
    if kind == "enum":
        options = err.validator_value
        return [f"{where} must be one of: {', '.join(map(str, options))}" if len(options) <= 12
                else f"{where} is not an allowed value: {err.instance!r}"]
    if kind in ("pattern", "format"):
        return [f"{where} is not in the expected format: {err.instance!r}"]
    return [f"{where}: {err.message}"[:300]]


def _leaves(err):
    ''' The specific errors behind a schema error. An anyOf/oneOf (an author is a
        person or an entity) reports that nothing matched; what is useful is why
        the branch it most nearly matched did not.
        Keyword arguments:
          err: jsonschema ValidationError
        Returns:
          List of ValidationErrors with no sub-errors
    '''
    if not err.context:
        return [err]
    branches = {}
    for sub in err.context:
        branches.setdefault(sub.relative_schema_path[0], []).append(sub)
    here = list(err.absolute_path)

    def closeness(subs):
        wrong_type = any(sub.validator == "type" and list(sub.absolute_path) == here
                         for sub in subs)
        return (len(subs), wrong_type, -max(len(sub.absolute_path) for sub in subs))

    best = min(branches.values(), key=closeness)
    return [leaf for sub in best for leaf in _leaves(sub)]


def problems(cff_text):
    ''' Everything wrong with a CITATION.cff, as sentences: the YAML must parse,
        with no aliases or repeated keys, and the file must satisfy the official
        CFF 1.2.0 schema (every field's type and form, no unknown fields), plus a
        few things the schema lets through.
        Keyword arguments:
          cff_text: YAML
        Returns:
          List of problems, empty when valid
    '''
    data, out = _load(cff_text)
    if out:
        return out
    try:
        # What a CFF tool sees: YAML dates (date-released: 2026-12-01 unquoted)
        # become the strings the schema expects.
        plain = json.loads(json.dumps(data, default=str))
        errors = sorted(schema_validator().iter_errors(plain),
                        key=lambda err: [str(part) for part in err.absolute_path])
        for err in errors:
            for leaf in _leaves(err):
                for text in _describe(leaf):
                    if text not in out:
                        out.append(text)
    except (TypeError, ValueError):
        return ["The file holds a value that cannot be checked"]
    except RecursionError:
        return ["The file is nested too deeply to check"]
    # What the schema accepts but a citation cannot use
    for key in ("title", "message"):
        if isinstance(plain.get(key), str) and plain[key] and not plain[key].strip():
            out.append(f"{key} must not be blank")
    if isinstance(plain.get("authors"), list):
        for idx, auth in enumerate(plain["authors"]):
            if not isinstance(auth, dict):
                continue
            if "name" in auth:
                if isinstance(auth["name"], str) and auth["name"] and not auth["name"].strip():
                    out.append(f"authors[{idx}]: name must not be blank")
            elif not isinstance(auth.get("family-names"), str) \
                    or not auth["family-names"].strip():
                out.append(f"authors[{idx}]: a person needs family-names "
                           "(an organization needs a name)")
    if len(out) > MAX_PROBLEMS:
        out = out[:MAX_PROBLEMS] + [f"...and {len(out) - MAX_PROBLEMS} more"]
    return out


def orcid_checksum_ok(orcid):
    ''' Does an ORCID iD's last character match its other digits (ISO 7064 11,2)?
        Keyword arguments:
          orcid: iD as 0000-0002-1825-0097
        Returns:
          True when the check digit is right
    '''
    digits = orcid.replace("-", "")
    total = 0
    for char in digits[:-1]:
        total = (total + int(char)) * 2
    check = (12 - total % 11) % 11
    return digits[-1] == ("X" if check == 10 else str(check))


def _orcids(node, path=()):
    ''' Every ORCID value in a loaded file, however deep (authors, contact,
        preferred-citation, references) '''
    if isinstance(node, dict):
        for key, val in node.items():
            if key == "orcid" and isinstance(val, str):
                yield path + (key,), val
            else:
                yield from _orcids(val, path + (key,))
    elif isinstance(node, list):
        for idx, val in enumerate(node):
            yield from _orcids(val, path + (idx,))


def content_warnings(cff_text):
    ''' Things in a CITATION.cff that are probably wrong but that the schema allows,
        so they are for the user to look at rather than a reason to refuse the file.
        A mistyped ORCID still has the right shape; only its check digit gives it
        away.
        Keyword arguments:
          cff_text: YAML
        Returns:
          List of sentences, empty when nothing looks off (or the file does not parse)
    '''
    data, errors = _load(cff_text)
    if errors:
        return []
    out = []
    try:
        for path, val in _orcids(data):
            found = ORCID_URL.match(val)
            if found and not orcid_checksum_ok(found.group(1)):
                out.append(f"{_where(path)}: the ORCiD {found.group(1)} fails its check "
                           "digit, which usually means a typo")
            elif not found and re.search(r"orcid\.org/\d{4}-\d{4}-\d{4}-\d{3}[\dX]", val):
                out.append(f"{_where(path)}: '{val}' is not a plain ORCID URL "
                           "(https://orcid.org/ followed by the ORCiD and nothing else)")
    except RecursionError:
        pass    # problems() reports a file this deep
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


def repo_access(gh, repo_text):
    ''' Whether a token can read a repository well enough to build its file. A
        token GitHub accepts may still be limited to public repositories, or to
        other repositories, so "valid" says nothing about this one.
        Costs one request, two for a private repository.
        Keyword arguments:
          gh: GitHub client holding the token
          repo_text: URL or owner/repo, as typed
        Returns:
          None when repo_text is not a repository (the form says so itself), else
          {"name": "owner/repo", "readable": bool, "private": bool, "note": why not}.
          Not readable with no note means GitHub would not show the repository:
          it does not exist, or it is private and outside the token's access.
    '''
    try:
        owner, name = parse_repo(repo_text)
    except CffError:
        return None
    found = {"name": f"{owner}/{name}", "readable": False, "private": False, "note": ""}
    try:
        repo = gh.get(f"/repos/{owner}/{name}", optional=True)
        if repo is None:
            return found
        found["private"] = bool(repo.get("private"))
        if found["private"]:
            # Seeing a private repository takes only the Metadata permission. Building
            # from it also reads its releases and files, which take Contents: ask for
            # what the build will ask for, so "can read" means the build can.
            gh.get(f"/repos/{owner}/{name}/releases/latest", optional=True)
        found["readable"] = True
    except CffError as err:
        found["note"] = str(err)
    return found


def token_status(token, repo=None):
    ''' Whether GitHub accepts a token, when it expires, what is left of its
        allowance and, given a repository, whether the token can read it.
        /rate_limit does not count against the limit.
        Keyword arguments:
          token: GitHub token
          repo: URL or owner/repo to try the token on (optional)
        Returns:
          {"valid": True, "expires": expiry_info or None, "remaining": n, "limit": n,
           "repo": repo_access result or None}
        Raises:
          CffError: the token is malformed, rejected, or GitHub is unreachable
    '''
    gh = GitHub(valid_token(token))
    data = gh.get("/rate_limit")
    core = (data.get("resources") or {}).get("core") or {}
    # Only ever as the caller's own token: without one there is nothing to check.
    access = repo_access(gh, repo) if gh.authenticated and (repo or "").strip() else None
    return {"valid": True, "expires": expiry_info(gh.expires),
            "remaining": core.get("remaining"), "limit": core.get("limit"), "repo": access}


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


ZENODO = "https://zenodo.org"
ZENODO_BADGE_DOI = re.compile(r"/badge/DOI/(10\.5281/zenodo\.(\d+))\.svg")


def zenodo_doi(repo_id):
    ''' The DOI Zenodo holds for a GitHub repository it archives (its GitHub
        integration makes a record for each release). Zenodo keys those records
        by the repository's numeric id, which survives a rename and has no
        look-alikes: its badge address for that id redirects to the latest
        version's DOI, and that record names the DOI covering every version.
        Two requests to zenodo.org, none to GitHub. A lookup that fails for any
        reason finds nothing: the DOI is a convenience, never a reason to stop.
        Keyword arguments:
          repo_id: GitHub's numeric repository id
        Returns:
          None, or {"doi": the DOI to cite, "all_versions": whether it covers
          every version, "latest": the latest version's DOI, "version": its tag}
    '''
    try:
        number = int(repo_id)
    except (TypeError, ValueError):
        return None
    headers = {"User-Agent": "dis-utilities-cff"}
    try:
        # The address every README badge uses; it has moved once and redirects, so
        # follow a few hops by hand until one of them names a DOI.
        url, match = f"{ZENODO}/badge/{number}.svg", None
        for _ in range(4):
            resp = requests.get(url, timeout=TIMEOUT, headers=headers, allow_redirects=False)
            target = resp.headers.get("Location") or ""
            match = ZENODO_BADGE_DOI.search(target)
            if match or resp.status_code not in (301, 302, 303, 307, 308) or not target:
                break
            url = target if target.startswith("http") else ZENODO + target
            if not url.startswith(ZENODO + "/"):
                break
        if not match:
            return None
        latest = match.group(1)
        found = {"doi": latest, "all_versions": False, "latest": latest, "version": ""}
        code, body = _get_json(f"{ZENODO}/api/records/{match.group(2)}")
        if code == 200 and isinstance(body, dict):
            concept = str(body.get("conceptdoi") or "").lower()
            if ZENODO_DOI.match(concept):
                found.update(doi=concept, all_versions=True)
            found["version"] = str((body.get("metadata") or {}).get("version") or "")[:60]
        return found
    except (requests.RequestException, AttributeError, TypeError, ValueError):
        return None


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
        if auth not in authors:     # CFF refuses two identical entries
            authors.append(auth)
    out = {"type": rec["cff_type"], "title": rec["title"], "authors": authors}
    if doi_pattern().match(info["doi"]):
        out["doi"] = info["doi"]
    else:
        # A doi field cannot hold every DOI (see doi_pattern); a link can.
        out["url"] = "https://doi.org/" + quote(info["doi"], safe="/:;()-._~")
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

# AI coding tools are not authors: they cannot take responsibility for the work,
# so the usual guidance is to credit them in the acknowledgements, not the author
# list. Several commit as ordinary GitHub *user* accounts (claude, cursoragent and
# codex are type "User"), which the bot filter alone does not catch. Logins are
# compared lower case with any "[bot]" suffix removed. Profile names are matched
# whole, and only names no person would plausibly use.
AI_LOGINS = frozenset(("claude", "codex", "copilot", "copilot-swe-agent", "cursoragent",
                       "devin-ai-integration", "gemini-code-assist", "github-copilot",
                       "google-labs-jules", "chatgpt-codex-connector"))
AI_NAMES = frozenset(("chatgpt", "claude code", "codex", "copilot", "cursor agent",
                      "gemini code assist", "github copilot", "openai codex"))


def is_ai_tool(login="", name=""):
    ''' Is this contributor an AI tool rather than a person?
        Keyword arguments:
          login: GitHub login (a "[bot]" suffix is ignored)
          name: profile or typed name
        Returns:
          True for a known AI tool
    '''
    base = (login or "").lower()
    if base.endswith("[bot]"):
        base = base[:-5]
    return base in AI_LOGINS or " ".join((name or "").lower().split()) in AI_NAMES


def unix_lines(text):
    ''' Text with LF line ends. A browser posts a text box with CRLF, and a file
        written on Windows may have them; the patterns that edit a file line by
        line, and the size limit, are for LF.
        Keyword arguments:
          text: any text
        Returns:
          The text, with every CRLF and lone CR an LF
    '''
    return (text or "").replace("\r\n", "\n").replace("\r", "\n")


def read_cff(owner, name, token=None):
    ''' The repository's current CITATION.cff and, when there is none to give, why.
        Given a token, the file is asked for through the API as that token (one
        request): that is the only way into a private repository, and it gives
        the file as it is at that moment. Without a token, or when that did not
        give the file, raw.githubusercontent.com is asked. It is not the API, so
        it costs none of the request allowance; but it is anonymous, so it cannot
        see a private repository, and it answers from a cache that can be five
        minutes behind the repository (Cache-Control: max-age=300; a query string
        does not get around it). The token goes to api.github.com only.
        Keyword arguments:
          owner: repository owner
          name: repository name
          token: a GitHub token that may read the repository (already validated;
                 see valid_token), or None
        Returns:
          dict: text (the file with LF line ends, or None), why (with no text:
                'absent', 'too large', or 'unreachable' when GitHub did not answer
                or answered with an error, so whether there is a file is not
                known), cached (the text came from the cache)
        Raises:
          CffError: GitHub refused the token itself
    '''
    def ask(url, headers=None):
        try:
            return requests.get(url, timeout=TIMEOUT,
                                headers=dict(headers or {}, **{"User-Agent": "dis-utilities-cff"}))
        except requests.RequestException:
            return None

    def answer(resp, cached):
        if len(resp.content) > MAX_CFF_BYTES:
            return {"text": None, "why": "too large", "cached": False}
        return {"text": unix_lines(resp.text), "why": "", "cached": cached}

    asked = []
    if token:
        asked.append(ask(f"{API}/repos/{owner}/{name}/contents/CITATION.cff",
                         {"Accept": "application/vnd.github.raw+json",
                          "X-GitHub-Api-Version": "2022-11-28",
                          "Authorization": f"Bearer {token}"}))
        if asked[0] is not None and asked[0].status_code == 200:
            return answer(asked[0], False)
    asked.append(ask(f"{RAW}/{owner}/{name}/HEAD/CITATION.cff"))
    if asked[-1] is not None and asked[-1].status_code == 200:
        return answer(asked[-1], True)
    if token and asked[0] is not None:
        # "No file" would be the wrong thing to say about a token GitHub refused.
        if asked[0].status_code == 401:
            raise CffError("GitHub rejected the token (expired, revoked or mistyped)")
        if asked[0].status_code == 403 and "not accessible" in asked[0].text.lower():
            raise CffError("GitHub would not let the token read the repository's files. A "
                           "fine-grained token needs the Contents (read) permission on the "
                           "repository.")
    # 404 is GitHub's answer for a file that is not there, and for a repository it
    # will not show. Anything else leaves the question open.
    absent = all(resp is not None and resp.status_code == 404 for resp in asked)
    return {"text": None, "why": "absent" if absent else "unreachable", "cached": False}


def existing_cff(owner, name, token=None):
    ''' The repository's current CITATION.cff text, or None (see read_cff).
        Keyword arguments:
          owner: repository owner
          name: repository name
          token: a GitHub token that may read the repository (already validated;
                 see valid_token), or None
        Returns:
          File text, or None (absent, too large, or unreachable)
        Raises:
          CffError: GitHub refused the token itself
    '''
    return read_cff(owner, name, token)["text"]


def _people(gh, listed, roster=None, affiliation=None, include_emails=False):
    ''' The contributors GitHub lists for a repository, as the people a file could
        name: display name, ORCID and affiliation from each profile and the DIS
        roster. Bots and AI tools are set aside. Two requests per person.
        Keyword arguments:
          gh: GitHub client
          listed: the repository's contributors payload
          roster: function(name, login) -> {orcid, affiliation, note, failed} or None
          affiliation: affiliation for every person
          include_emails: keep public profile emails
        Returns:
          (people, bots, number of people the roster could not be consulted for)
    '''
    people, bots, failures = [], [], 0
    for user in listed:
        contributions = int(user.get("contributions") or 0)
        if is_ai_tool(user["login"]):
            bots.append({"login": user["login"], "contributions": contributions, "ai": True})
            continue
        if user.get("type") == "Bot" or user["login"].endswith("[bot]"):
            bots.append({"login": user["login"], "contributions": contributions})
            continue
        profile = gh.get(f"/users/{user['login']}", optional=True) or {}
        display = clean_name(profile.get("name") or "")
        if is_ai_tool(name=display):
            bots.append({"login": user["login"], "contributions": contributions, "ai": True})
            continue
        orcid = orcid_from_accounts(gh.get(f"/users/{user['login']}/social_accounts",
                                           optional=True))
        notes = ["ORCiD from GitHub profile"] if orcid else []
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
                    notes.append("ORCiD confirmed by DIS")
                else:
                    notes.append(f"ORCiD differs: GitHub {orcid_id(orcid)}, "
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
    return people, bots, failures


def gather(repo_text, roster=None, token=None, version=None, released=None,
           affiliation=None, include_emails=False, max_contributors=30,
           doi=None, cite_doi=None, find_doi=None, guess_datacite=None, own_token=True):
    ''' Read everything the file needs from GitHub, the DIS roster and the DOI
        registrars, once. build() then makes the file from this plus the user's
        choices without touching the network, so a run costs one pass of GitHub
        requests, not two. The result is plain JSON-able data.
        Keyword arguments:
          repo_text: URL or owner/repo
          roster: function(name, login) -> {orcid, affiliation, note, failed} or None
          token: GitHub token (optional; raises the rate limit, and is what lets a
                 private repository be read)
          version: version to write instead of the latest release's tag
          released: release date string (YYYY-MM-DD) instead of the release's
          affiliation: affiliation for every person
          include_emails: put public profile emails in the file
          max_contributors: most contributors to consider
          doi: the software's own DOI; checked, and written even if not registered yet
          cite_doi: a paper to cite with the software (preferred-citation)
          find_doi: function(doi) -> record or None over the DIS dois collection
          guess_datacite: function(doi) -> bool, fallback registrar guess
          own_token: the token is the person's own. A server that falls back to a
                     shared token of its own passes False for it: a shared token
                     must not show a private repository to someone who could not
                     open it themselves.
        Returns:
          State dict (see STATE_KEYS)
    '''
    owner, name = parse_repo(repo_text)
    release_date = parse_release_date(released)
    doi, cite_doi = normalize_doi(doi), normalize_doi(cite_doi)
    if doi and not doi_pattern().match(doi):
        raise CffError(f"'{doi}' holds characters that CFF 1.2.0 does not allow in a doi "
                       "field, so it cannot be written to the file")
    max_contributors = max(1, min(int(max_contributors), 100))
    gh = GitHub(valid_token(token), own=own_token)
    base = f"/repos/{owner}/{name}"
    gh.require(4, "Reading the repository")
    repo = gh.get(base)
    private = bool(repo.get("private"))
    if private and not gh.own:
        # A shared token can see it, but this person has not shown that they can.
        # The words are those of a repository GitHub would not show at all, so
        # the answer does not confirm that a private repository exists.
        raise CffError(gh.missing_message())
    release = gh.get(f"{base}/releases/latest", optional=True)
    topics = (gh.get(f"{base}/topics", optional=True) or {}).get("names") or []
    listed = gh.get(f"{base}/contributors", params={"per_page": max_contributors},
                    optional=True) or []
    # Two requests per person (profile and linked accounts).
    gh.require(2 * len(listed), f"Reading {len(listed)} contributor profiles")
    warnings = []
    # DOI checks make no GitHub API requests; the existing-file check makes one, and
    # only for a private repository.
    cited = None
    found_doi = None
    if doi:
        warnings.extend(software_doi_warnings(check_doi(doi, find_doi, guess_datacite)))
    elif not private:
        # No DOI was given: see whether Zenodo archives this repository. Never for a
        # private one, which Zenodo cannot archive and has no business hearing about.
        found_doi = zenodo_doi(repo.get("id"))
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
        if cited and "doi" not in cited:
            warnings.append(f"The cited DOI {cite_doi} holds characters that CFF 1.2.0 does "
                            "not allow in a doi field, so it is written as a doi.org link "
                            "(url) instead.")
        if cited and len(cited["authors"]) < len(cinfo["record"]["authors"]):
            warnings.append("The cited paper lists some authors more than once with "
                            "identical details, and CFF does not allow identical entries, "
                            "so each appears once.")
        if cited and len(cinfo["record"]["authors"]) > ROSTER_LOOKUP_LIMIT:
            warnings.append(f"The cited paper has {len(cinfo['record']['authors']):,} authors; "
                            f"DIS ORCiD look-ups were limited to the first {ROSTER_LOOKUP_LIMIT}.")
        # The gathered data travels through a form field, which the web server
        # caps (about 500 KB, counted after URL-encoding, which roughly triples
        # JSON); a consortium paper could exceed it on its own.
        if cited and len(json.dumps(cited)) > 120_000:
            cited = None
            warnings.append(f"The cited DOI {cite_doi} lists too many authors to carry through "
                            "this form, so no preferred-citation was written.")
    if private:
        warnings.append("This repository is private, so the repository-code link in the "
                        "file opens only for people who can already see the repository.")
    # Only a private repository needs the token (always the person's own by now) to
    # be read; for a public one the file is fetched without spending a request.
    has_cff = existing_cff(owner, name, gh.token if private else None) is not None
    if has_cff:
        warnings.append("This repository already has a CITATION.cff. The file built here is "
                        "new, not an edit of that one, so committing it would replace the "
                        "existing file, including its comments and any hand edits. To keep "
                        "the existing file, go back to the CITATION.cff builder page and use "
                        "Update CITATION.cff: it reads the file from GitHub, sets a new "
                        "version, date and DOI, and checks your own edits.")
    people, bots, failures = _people(gh, listed[:max_contributors], roster, affiliation,
                                     include_emails)
    if failures:
        warnings.append(f"DIS could not be consulted for {failures} "
                        "contributor(s); their ORCiD and affiliation come from GitHub only.")
    spdx = (repo.get("license") or {}).get("spdx_id") or ""
    known = license_ids().get(spdx.lower(), "")
    if spdx and spdx.upper() not in NON_SPDX and not known:
        warnings.append(f"GitHub reports this repository's license as {spdx}, which CFF "
                        "1.2.0 does not list, so no license was written. Enter one if you "
                        "want it in the file.")
    return {"v": 1, "repo": f"{owner}/{name}", "owner": owner, "name": repo["name"],
            "description": repo.get("description") or "", "html_url": repo["html_url"],
            "homepage": (repo.get("homepage") or "").strip(),
            "license": known,
            "topics": topics,
            "version": str(version or (release or {}).get("tag_name") or ""),
            "date": release_date.isoformat() if release_date
                    else ((release or {}).get("published_at") or "")[:10],
            "doi": doi or "", "found_doi": found_doi, "cited": cited, "people": people,
            "bots": bots, "warnings": warnings,
            # For the link that opens the file on GitHub: where it goes, and whether
            # one is already there (GitHub fills in the text of a new file only).
            "branch": str(repo.get("default_branch") or ""), "has_cff": has_cff,
            "remaining": gh.remaining, "limit": gh.limit,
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
        if is_ai_tool(name=name):
            raise CffError(f"'{name}' is an AI tool, and AI tools are not listed as authors; "
                           "credit it in the acknowledgements instead")
        if raw_orcid and not orcid_url(raw_orcid):
            raise CffError(f"'{raw_orcid}' is not an ORCiD (0000-0000-0000-0000)")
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


def _skipped(bot):
    ''' The table line for a contributor that is never an author (a bot or an AI tool) '''
    return _row(bot["login"], "", bot.get("contributions", 0),
                "skipped (AI tool)" if bot.get("ai") else "skipped (bot)")


def build(state, choice=None):  # pylint: disable=too-many-locals,too-many-branches
    ''' Make the CITATION.cff from gather()'s state and the user's choices.
        No network access.
        Keyword arguments:
          state: gather() output
          choice: dict, every key optional: include (set of logins; default all),
                  affiliation ({login: janelia|none}, required for alumni),
                  names ({login: name}), orcids ({login: iD or URL; blank removes}),
                  order ({login: position}), extra (text, see parse_extra_authors),
                  license (SPDX id; blank omits), keywords (text; blank omits),
                  found_doi (False declines the DOI Zenodo was found to hold)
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
                raise CffError(f"'{raw.strip()}' is not an ORCiD (0000-0000-0000-0000)")
            if (new or "") != (orcid or ""):
                notes.append("ORCiD edited by you")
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
    table.extend(_skipped(bot) for bot in state["bots"])
    warnings = list(state["warnings"])
    if state["people"] and not authors:
        raise CffError("Every contributor was unchecked; at least one author is required")
    if not authors:
        authors = [{"name": state["owner"]}]
        warnings.append(f"No contributors were found, so the owner ({state['owner']}) "
                        "is the only author.")
    unique = []
    for auth in authors:
        if auth not in unique:
            unique.append(auth)
        else:   # CFF refuses two identical entries; two accounts of one person do this
            label = auth.get("name") or f"{auth.get('given-names', '')} " \
                                        f"{auth.get('family-names', '')}".strip()
            warnings.append(f"{label} is listed twice with identical details (perhaps two "
                            "GitHub accounts), and CFF does not allow identical entries, so "
                            "it appears once.")
    authors = unique
    lic = state.get("license") or ""
    if "license" in choice:
        lic = (choice["license"] or "").strip()
    if lic:
        # Only the identifiers CFF 1.2.0 lists, written as it writes them (so
        # "apache-2.0" becomes "Apache-2.0")
        if lic.lower() not in license_ids():
            raise CffError(f"'{lic}' is not an SPDX license identifier that CFF 1.2.0 "
                           "accepts (for example BSD-3-Clause or Apache-2.0; see "
                           "https://spdx.org/licenses/)")
        lic = license_ids()[lic.lower()]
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
    found = state.get("found_doi")
    if state.get("doi"):
        data["doi"] = state["doi"]
    elif choice.get("found_doi", True) and isinstance(found, dict) \
            and ZENODO_DOI.match(str(found.get("doi") or "")):
        # No DOI was typed, Zenodo has one for this repository, and it was not declined
        data["doi"] = found["doi"]
    if re.match(r"^https?://\S", str(state.get("homepage") or "")):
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
        raise CffError("The generated file is not valid", found_problems)
    warnings.extend(content_warnings(cff))
    return {"cff": cff, "table": table, "warnings": warnings, "repo": state["repo"],
            "branch": state.get("branch"), "has_cff": state.get("has_cff"),
            "remaining": state.get("remaining"), "limit": state.get("limit"),
            "authenticated": state.get("authenticated"), "expires": state.get("expires"),
            "whose": state.get("whose")}


def generate(repo_text, roster=None, token=None, version=None, released=None,
             affiliation=None, include_emails=False, max_contributors=30, selection=None,
             doi=None, cite_doi=None, find_doi=None, guess_datacite=None, own_token=True):
    ''' gather() and, when a selection is given, build() in one call
        Keyword arguments:
          selection: None to only gather (returns {people, state, ...} for the user to
                     choose from), or build()'s choice dict to make the file; the
                     other arguments are gather()'s
        Returns:
          dict: the file (build), or the people and state to choose from (gather)
    '''
    state = gather(repo_text, roster, token, version, released, affiliation, include_emails,
                   max_contributors, doi, cite_doi, find_doi, guess_datacite, own_token)
    if selection is not None:
        return build(state, selection)
    return {"people": state["people"], "state": state, "warnings": state["warnings"],
            "repo": state["repo"], "remaining": state["remaining"], "limit": state["limit"],
            "authenticated": state["authenticated"], "expires": state["expires"],
            "table": [_skipped(bot) for bot in state["bots"]]}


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


def janelia_today():
    ''' Today's date at Janelia, not the server's: a container clock is UTC, which is
        already tomorrow for an afternoon release in Ashburn.
        Returns:
          date
    '''
    return datetime.now(ZoneInfo("America/New_York")).date()


def update_text(content, version=None, released=None, today=False, doi=None,
                find_doi=None, guess_datacite=None):
    ''' Change the release fields of an existing CITATION.cff and validate it.
        The text is whatever is in the box, hand edits included. Given no version,
        date or DOI there is nothing to set, and the text is only validated and
        returned as it is (with a closing newline), so it can still be copied.
        Keyword arguments:
          content: the file text
          version: new version, or blank to leave it
          released: new release date (YYYY-MM-DD), or blank
          today: use today's date instead of released
          doi: the (concept) DOI to record, or blank
          find_doi, guess_datacite: as for check_doi
        Returns:
          dict: cff (new text), changes (empty when nothing was set), warnings
    '''
    if not (content or "").strip():
        raise CffError("There is no CITATION.cff text to update")
    changes = {}
    if (version or "").strip():
        changes["version"] = version.strip()
    when = janelia_today() if today else parse_release_date(released)
    if when:
        changes["date-released"] = when.isoformat()
    doi = normalize_doi(doi)
    if doi:
        changes["doi"] = doi
    if not changes:
        # Nothing to set, but the box may have been edited by hand: check that text
        # and hand it back unchanged rather than refuse it.
        found = problems(content)
        if found:
            raise CffError("This CITATION.cff is not valid", found)
        return {"cff": content if content.endswith("\n") else content + "\n",
                "changes": {}, "warnings": content_warnings(content)}
    after = update_fields(content, changes)
    found = problems(after)
    if found:
        raise CffError("The updated file would not be valid, so nothing was changed", found)
    warnings = content_warnings(after)
    if doi:
        warnings += software_doi_warnings(check_doi(doi, find_doi, guess_datacite))
    return {"cff": after, "changes": changes, "warnings": warnings}


def _fold(text):
    ''' A name as words for comparing: lower case, accents and punctuation dropped
        Keyword arguments:
          text: a name, or part of one
        Returns:
          List of words
    '''
    text = unicodedata.normalize("NFKD", str(text or ""))
    text = "".join(char for char in text if not unicodedata.combining(char))
    return re.sub(r"[^a-z0-9]+", " ", text.casefold()).split()


def _same_person(given, family, other_given, other_family):
    ''' Whether two names are one person's: the same last word of the family name,
        and first given names that are equal, or one an initial or a short form of
        the other (R. / Rob / Robert). Within one repository's contributors that is
        enough; it is not a general test of identity.
        Keyword arguments:
          given, family: one name
          other_given, other_family: the other
        Returns:
          True or False
    '''
    fam, other_fam = _fold(family), _fold(other_family)
    giv, other_giv = _fold(given), _fold(other_given)
    if not (fam and other_fam and giv and other_giv) or fam[-1] != other_fam[-1]:
        return False
    short, long_ = sorted((giv[0], other_giv[0]), key=len)
    return long_.startswith(short) and (len(short) == 1 or len(short) >= 3
                                        or short == long_)


def _in_file(person, authors):
    ''' Whether a contributor is already among a file's authors: by ORCID iD, by
        GitHub login (an alias, or an entity's name, which is what an account with
        no name becomes when a file is built), or by name.
        Keyword arguments:
          person: one of _people()'s people
          authors: the file's authors list
        Returns:
          True or False
    '''
    login = person["login"].casefold()
    orcid = orcid_url(str(person.get("orcid") or ""))
    whole = _fold(person.get("name"))
    given, family = split_name(person.get("name") or "")
    for auth in authors:
        if orcid and orcid_url(str(auth.get("orcid") or "")) == orcid:
            return True
        if any(str(auth.get(key) or "").casefold() == login for key in ("alias", "name")):
            return True
        if not whole:
            continue
        if "family-names" not in auth:
            if whole == _fold(auth.get("name")):
                return True
            continue
        written = " ".join(str(auth.get(key) or "") for key in
                           ("given-names", "name-particle", "family-names", "name-suffix"))
        if whole == _fold(written) or _same_person(given, family, auth.get("given-names"),
                                                    auth.get("family-names")):
            return True
    return False


def _author_indent(cff_text):
    ''' How far the items of a file's top-level authors list are indented, so that
        entries offered for pasting line up with the ones already there.
        Keyword arguments:
          cff_text: the file
        Returns:
          Number of spaces (0 when the list cannot be found)
    '''
    match = re.search(r"^authors:[ \t]*(?:#[^\n]*)?\n(?:[ \t]*(?:#[^\n]*)?\n)*([ \t]*)- ",
                      cff_text, re.M)
    return len(match.group(1).expandtabs(2)) if match else 0


def new_contributors(repo_text, cff_text, roster=None, token=None, max_contributors=30,
                     own_token=True):
    ''' The contributors GitHub lists for a repository who are not among a
        CITATION.cff's authors. Updating a file for a release changes its version
        and date, never its people, so someone who joined since the file was
        written is easily left out. Whether they are an author is the user's
        call; this only says who is not there, with an entry ready to paste.
        Costs two requests, and two more per contributor.
        Keyword arguments:
          repo_text: URL or owner/repo
          cff_text: the file to compare with
          roster: function(name, login) -> {orcid, affiliation, note, failed} or None
          token: GitHub token (optional)
          max_contributors: most contributors to consider
          own_token: as for gather()
        Returns:
          dict: repo, new (list of {login, name, contributions, note, entry}),
                considered, capped, bots, snippet (YAML of the new entries, indented
                like the file's), plus the budget fields
    '''
    owner, name = parse_repo(repo_text)
    data, found = _load(cff_text or "")
    if found:
        raise CffError("The CITATION.cff cannot be read, so its authors cannot be compared",
                       found)
    authors = data.get("authors")
    authors = [auth for auth in authors if isinstance(auth, dict)] \
        if isinstance(authors, list) else []
    max_contributors = max(1, min(int(max_contributors), 100))
    gh = GitHub(valid_token(token), own=own_token)
    base = f"/repos/{owner}/{name}"
    gh.require(2, "Reading the repository")
    repo = gh.get(base)
    if repo.get("private") and not gh.own:
        raise CffError(gh.missing_message())   # as in gather(): a shared token opens nothing private
    listed = gh.get(f"{base}/contributors", params={"per_page": max_contributors},
                    optional=True) or []
    gh.require(2 * len(listed), f"Reading {len(listed)} contributor profiles")
    people, bots, failures = _people(gh, listed[:max_contributors], roster)
    new, entries = [], []
    for per in people:
        if _in_file(per, authors):
            continue
        notes = [per["note"]] if per.get("note") else []
        entry = None
        if per["name"]:
            # A former employee's current affiliation is the user's to say, as in build()
            # and an ORCID is written only in the form CFF accepts, as there.
            entry = build_author({"login": per["login"]}, per["name"],
                                 orcid_url(str(per["orcid"] or "")),
                                 None if per["alumni"] else per["affiliation"] or None, None)
            entries.append(entry)
            if per["alumni"]:
                notes.append("former Janelia employee: add their current affiliation, if any")
        else:
            notes.append("no name on GitHub, so no entry is offered")
        new.append({"login": per["login"], "name": per["name"],
                    "contributions": per["contributions"], "note": "; ".join(notes),
                    "entry": bool(entry)})
    snippet = ""
    if entries:
        snippet = yaml.dump(entries, Dumper=NoAliasDumper, default_flow_style=False,
                            sort_keys=False, allow_unicode=True, width=80)
        snippet = textwrap.indent(snippet, " " * _author_indent(cff_text))
    return {"repo": f"{owner}/{name}", "new": new, "considered": len(people),
            "capped": len(listed) >= max_contributors, "bots": bots, "snippet": snippet,
            "failures": failures, "remaining": gh.remaining, "limit": gh.limit,
            "authenticated": gh.authenticated, "expires": expiry_info(gh.expires)}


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
        note = "ORCiD from DIS" if orcid else "in DIS, no ORCiD on record"
        if not employee:
            note += f"; {matches[0].get('workerType') or 'no worker type'}, " \
                    "so no affiliation from DIS"
        return {"orcid": f"https://orcid.org/{orcid}" if orcid else None,
                "affiliation": JANELIA_AFFILIATION if employee else None, "alumni": alumni,
                "note": note}
    return lookup
