''' sync_github_accounts.py
    Find the GitHub accounts of the people on the roster (the orcid collection)
    and store them on the roster record, where the "Also on" logos of a person
    page read them.

    Nothing here guesses from a name alone. An account is tied to a person in
    one of three ways, strongest first:

      orcid       The person's public ORCID record links the GitHub profile.
      profile     A work in the dois collection names a GitHub repository, and
                  the GitHub profile of one of its contributors shows an ORCID
                  iD that the roster holds. The iD is one the person connected
                  to their GitHub account ("Display your ORCID iD", which
                  GitHub checks with ORCID) or added as a social link. GitHub
                  shows a connected iD on the profile page but gives it out
                  through no API, so the page itself is read for it.
      repository  The same repositories, but the tie is the name: the profile
                  name of a contributor matches exactly one of the people the
                  repository's works credit (jrc_author).

    A fourth source, manual, is never written or changed by this program. It is
    how an account is pinned, or kept off a person's page, by hand:

      {"github": {"login": "octocat", "source": "manual"}}    pin this account
      {"github": {"login": "", "source": "manual"}}           show no account

    It is also how a person with two accounts is settled: once one is pinned,
    the program stops reporting them as undecided.

    What is stored on the roster record:

      github: {login, source, repository (profile and repository only),
               found (the date it was first found, YYYY-MM-DD)}

    The answer is worked out afresh on every run. An account that is no longer
    found is removed, but only when the route that found it ran to the end, so
    an outage at ORCID or GitHub removes nothing. Where the evidence points two
    ways - two accounts for one person, or one account for two people - nothing
    is stored and the case is reported.

    Only public repositories are read. Nothing is written without --write.

    An HTML summary email is sent to the developer when --test is supplied, or
    when --write is supplied and something changed.
'''

__version__ = '1.0.0'

import argparse
import collections
import configparser
from datetime import datetime
import html
from operator import attrgetter
import os
import re
import sys
import time
import traceback
import unicodedata
import requests
from tqdm import tqdm
import jrc_common.jrc_common as JRC
import jrc_email.jrc_email as JE

# pylint: disable=broad-exception-caught,logging-fstring-interpolation,too-many-lines

# Database
DB = {}
# Counters
COUNT = collections.defaultdict(lambda: 0, {})
# Global variables
ARG = CONFIG = DIS = LOGGER = None
# GitHub REST API. "down" holds the reason once GitHub can no longer be asked in
# this run (rate limit, refused token, no answer), so that the rest of the run
# stops asking instead of failing one request at a time.
GITHUB_API = 'https://api.github.com'
# Profile pages come from the website, in a session of their own that does not
# carry the token: the pages are public, and the token is the API's business.
# "pages_down" is to the pages what "down" is to the API.
GITHUB_SITE = 'https://github.com'
GITHUB = {'session': None, 'down': None, 'pages': None, 'pages_down': None}
# Seconds to wait after each profile page. The website states no rate limit for
# an anonymous client; measured on 2026-12-11, it refused the 34th page asked
# for at three every two seconds, and served 79 in a row at one every 2.5
# seconds. PAGE_BACKOFF is the wait after a refusal (429) that names no wait of
# its own, doubled on the second try.
PAGE_PAUSE = 2.5
PAGE_BACKOFF = 30
GITHUB_MAX_RETRIES = 3
GITHUB_BACKOFF = 2
# The longest a "slow down" from GitHub is waited out. A primary rate limit
# resets up to an hour later, which is not worth holding a nightly job for.
GITHUB_MAX_WAIT = 60
# How many contributors of a repository are looked at, most commits first. The
# people a work credits for its code are at the top of that list; further down
# are one-line fixes from strangers, each of whom costs two requests.
CONTRIBUTORS = 30
# ORCID rate-limit handling (~24 req/s, bursts -> 503, plus daily quotas)
ORCID_MAX_RETRIES = 4
ORCID_BACKOFF = 2
TIMEOUT = (requests.exceptions.ConnectTimeout, requests.exceptions.ReadTimeout,
           requests.exceptions.Timeout)
# How much each source is trusted: lower wins.
RANK = {'manual': 0, 'orcid': 1, 'profile': 2, 'repository': 3}
SOURCE_WORDS = {'orcid': 'linked from their ORCID record',
                'profile': 'their ORCID iD is on the GitHub profile',
                'repository': 'name matches a contributor'}
# A GitHub login: letters, digits and hyphens, 39 characters at most.
LOGIN = r'[A-Za-z0-9][A-Za-z0-9-]{0,38}'
# A link to an account's own page: github.com/<login> and nothing after it. A
# link to a repository or a github.io site says where some code is, not whose
# account it is - a lab member's ORCID record often links the lab's.
PROFILE_URL = re.compile(rf'^(?:https?://)?(?:www\.)?github\.com/({LOGIN})/?(?:[?#].*)?$',
                         re.IGNORECASE)
BARE_LOGIN = re.compile(rf'^@?({LOGIN})$')
# owner/repo in a related identifier ("https://github.com/owner/repo/tree/v1.0").
# The lookbehind keeps gist.github.com and look-alike hosts out.
REPOSITORY_URL = re.compile(rf'(?<![\w.-])(?:www\.)?github\.com[/:]({LOGIN})/([A-Za-z0-9_.-]+)',
                            re.IGNORECASE)
# First path segments of github.com that are pages of the site, not accounts.
NOT_ACCOUNTS = {'about', 'apps', 'collections', 'customer-stories', 'enterprise', 'events',
                'explore', 'features', 'issues', 'join', 'login', 'marketplace', 'new',
                'notifications', 'organizations', 'orgs', 'pricing', 'pulls', 'readme',
                'search', 'security', 'settings', 'site', 'sponsors', 'team', 'topics',
                'trending'}
ORCID_ID = re.compile(r'(\d{4}-\d{4}-\d{4}-\d{3}[\dXx])')
# A link on a GitHub profile page, and what marks it as one of the profile's
# own links (the connected ORCID iD, the social accounts): rel="nofollow me".
# A link in the profile's README is rel="nofollow" and may be to anybody's iD -
# a lab's README lists its members'.
PAGE_LINK = re.compile(r'<a\s[^>]*>', re.IGNORECASE)
PAGE_LINK_OWN = re.compile(r'\srel="[^"]*\bme\b[^"]*"', re.IGNORECASE)
PAGE_LINK_ORCID = re.compile(
    r'\shref="https?://(?:www\.)?orcid\.org/(\d{4}-\d{4}-\d{4}-\d{3}[\dXx])/?"', re.IGNORECASE)
# What the run found, for the console and the summary email
CHANGES = []
RIVALS = []
SHARED = []
# Palette for the email tables that jrc_email does not cover. Inline styles
# only, for reliable rendering in older Outlook.
EMAIL_NAVY = '#1f3a5f'
EMAIL_GRAY = '#5b6b7c'
EMAIL_STRIPE_BG = '#f7f9fb'


class GitHubDown(Exception):
    ''' GitHub cannot be asked, so the answer to a request is unknown '''


def terminate_program(msg=None):
    ''' Terminate the program gracefully
        Keyword arguments:
          msg: error message or object
        Returns:
          None
    '''
    if msg:
        if not isinstance(msg, str):
            msg = f"An exception of type {type(msg).__name__} occurred. Arguments:\n{msg.args}"
        LOGGER.critical(msg)
    sys.exit(-1 if msg else 0)


def initialize_program():
    ''' Initialize the database connection and the GitHub session
        Keyword arguments:
          None
        Returns:
          None
    '''
    token = os.environ.get("GITHUB_TOKEN", "").strip()
    if not token:
        terminate_program("Missing token - set in GITHUB_TOKEN environment variable")
    GITHUB['pages'] = requests.Session()
    GITHUB['pages'].headers.update({"Accept": "text/html", "User-Agent": "dis-utilities-sync"})
    GITHUB['session'] = requests.Session()
    GITHUB['session'].headers.update({"Accept": "application/vnd.github+json",
                                      "X-GitHub-Api-Version": "2022-11-28",
                                      "User-Agent": "dis-utilities-sync",
                                      "Authorization": f"Bearer {token}"})
    try:
        dbconfig = JRC.get_config("databases")
    except Exception as err:
        terminate_program(err)
    # A dry run connects with the read-only account, so it cannot write even by
    # mistake.
    access = 'write' if ARG.WRITE else 'read'
    dbo = attrgetter(f"dis.{ARG.MANIFOLD}.{access}")(dbconfig)
    LOGGER.info("Connecting to %s %s on %s as %s", dbo.name, ARG.MANIFOLD, dbo.host, dbo.user)
    try:
        DB['dis'] = JRC.connect_database(dbo)
    except Exception as err:
        terminate_program(err)


# -----------------------------------------------------------------------------
# Reading what the two services say. No network or database below this line
# until the next one: these are the rules, and they are tested on their own.

def as_list(value):
    ''' A roster name field as a list (it is one, but an old record may hold a string)
        Keyword arguments:
          value: list, string or None
        Returns:
          List
    '''
    if not value:
        return []
    return list(value) if isinstance(value, (list, tuple)) else [value]


def person_key(rec):
    ''' What identifies one person across roster records. Two records may share
        an employeeId on purpose (a person with two ORCID iDs), and they are one
        person; a record without an employeeId stands alone.
        Keyword arguments:
          rec: a record from the orcid collection
        Returns:
          Key string
    '''
    return f"eid:{rec['employeeId']}" if rec.get('employeeId') else f"id:{rec['_id']}"


def profile_login(url):
    ''' The login in a link to a GitHub account's page
        Keyword arguments:
          url: a URL from an ORCID record
        Returns:
          Login as written, or None when the link is not to an account's page
    '''
    match = PROFILE_URL.match(str(url or '').strip())
    if not match or match.group(1).lower() in NOT_ACCOUNTS:
        return None
    return match.group(1)


def github_logins(person):
    ''' GitHub accounts a public ORCID record links, from its websites and its
        other identifiers
        Keyword arguments:
          person: the "person" section of an ORCID record
        Returns:
          List of logins as written, one per account
    '''
    person = person or {}
    found = {}
    for item in (person.get('researcher-urls') or {}).get('researcher-url') or []:
        login = profile_login(((item or {}).get('url') or {}).get('value'))
        if login:
            found.setdefault(login.lower(), login)
    for item in (person.get('external-identifiers') or {}).get('external-identifier') or []:
        item = item or {}
        login = profile_login((item.get('external-id-url') or {}).get('value'))
        if not login and 'github' in str(item.get('external-id-type') or '').lower():
            # An identifier of type GitHub may hold the login alone.
            value = str(item.get('external-id-value') or '').strip()
            bare = BARE_LOGIN.match(value)
            login = bare.group(1) if bare else profile_login(value)
        if login:
            found.setdefault(login.lower(), login)
    return [found[key] for key in sorted(found)]


def repository_of(identifier):
    ''' The GitHub repository a related identifier names
        Keyword arguments:
          identifier: a relatedIdentifier value
        Returns:
          "owner/repo" as written, or None
    '''
    match = REPOSITORY_URL.search(str(identifier or ''))
    if not match:
        return None
    owner, repo = match.group(1), match.group(2)
    if repo.lower().endswith('.git'):
        repo = repo[:-4]
    repo = repo.rstrip('.')
    if not repo or owner.lower() in NOT_ACCOUNTS:
        return None
    return f"{owner}/{repo}"


def orcid_of(accounts):
    ''' The ORCID iD among a GitHub profile's social accounts
        Keyword arguments:
          accounts: a profile's social_accounts payload, a list of {provider, url}
        Returns:
          Bare ORCID iD, or None
    '''
    for acct in accounts or []:
        if not isinstance(acct, dict):
            continue
        url = str(acct.get('url') or '')
        if str(acct.get('provider') or '').lower() == 'orcid' or 'orcid.org/' in url.lower():
            match = ORCID_ID.search(url)
            if match:
                return match.group(1).upper()
    return None


def orcid_on_page(page):
    ''' The ORCID iD a GitHub profile page shows as the account holder's own.
        That is the iD connected in the profile settings ("Display your ORCID
        iD"), which no GitHub API returns, or one added as a social link.
        Keyword arguments:
          page: the HTML of a profile page
        Returns:
          Bare ORCID iD, or None when the page shows none, or shows two
          different ones and so does not say which is theirs
    '''
    found = set()
    for tag in PAGE_LINK.findall(str(page or '')):
        if not PAGE_LINK_OWN.search(tag):
            continue
        match = PAGE_LINK_ORCID.search(tag)
        if match:
            found.add(match.group(1).upper())
    return found.pop() if len(found) == 1 else None


def name_tokens(text):
    ''' A name as lowercase words, accents folded away
        Keyword arguments:
          text: a name
        Returns:
          List of tokens
    '''
    text = unicodedata.normalize('NFKD', str(text or ''))
    text = ''.join(char for char in text if not unicodedata.combining(char))
    return [tok for tok in re.split(r'[\W_]+', text.casefold()) if tok]


def name_matches(profile_name, givens, families):
    ''' Is a GitHub profile name this person's name? The family name must be the
        end of the profile name and the first given name its start, so "Jane Q.
        Doe" is Jane Doe and "J. Doe" is nobody: an initial is not a name, and a
        wrong account on somebody's page is worse than a missing one.
        Keyword arguments:
          profile_name: the name on a GitHub profile
          givens: the person's given names, every variant on file
          families: the person's family names, every variant on file
        Returns:
          True or False
    '''
    return bool(profile_name_keys(profile_name) & name_keys(givens, families))


def name_keys(givens, families):
    ''' Every (first given name, family name) pair a person's name on file makes
        Keyword arguments:
          givens: the person's given names, every variant on file
          families: the person's family names, every variant on file
        Returns:
          Set of (first given-name token, tuple of family-name tokens)
    '''
    keys = set()
    for family in families or []:
        ftok = tuple(name_tokens(family))
        if not ftok:
            continue
        for given in givens or []:
            gtok = name_tokens(given)
            if gtok and len(gtok[0]) > 1:
                keys.add((gtok[0], ftok))
    return keys


def profile_name_keys(profile_name):
    ''' Every (first name, family name) pair a GitHub profile name can be read
        as: its first word, with each run of words at its end as the family name
        Keyword arguments:
          profile_name: the name on a GitHub profile
        Returns:
          Set of (first token, tuple of ending tokens)
    '''
    text = str(profile_name or '')
    if ',' in text:
        # "Doe, Jane"
        family, _, given = text.partition(',')
        text = f"{given} {family}"
    tokens = name_tokens(text)
    return {(tokens[0], tuple(tokens[-size:])) for size in range(1, len(tokens))}


def match_contributor(profile, credited, by_orcid):
    ''' The person a repository contributor is, when that can be told
        Keyword arguments:
          profile: {login, name, orcid} of the contributor's GitHub account
          credited: the people the repository's works credit, each a dict with
                    key, given, family and orcids
          by_orcid: {ORCID iD: person key} for the whole roster
        Returns:
          (source, person key), or None
    '''
    orcid = profile.get('orcid')
    if orcid and orcid in by_orcid:
        return 'profile', by_orcid[orcid]
    named = [person for person in credited
             if name_matches(profile.get('name'), person['given'], person['family'])]
    if orcid:
        # The profile carries an iD the roster does not hold. Somebody whose iD
        # we do hold is therefore a different person of the same name.
        named = [person for person in named if not person['orcids']]
    if len(named) != 1:
        return None
    return 'repository', named[0]['key']


def choose(candidates):
    ''' The account to store for one person: the one the strongest source names.
        Keyword arguments:
          candidates: list of (source, login, repository) found for the person
        Returns:
          (winner, rivals): the winning tuple or None, and the logins the
          strongest source names when it names more than one
    '''
    if not candidates:
        return None, []
    best = min(RANK[cand[0]] for cand in candidates)
    top = [cand for cand in candidates if RANK[cand[0]] == best]
    logins = sorted({cand[1].lower() for cand in top})
    if len(logins) > 1:
        return None, sorted({cand[1] for cand in top}, key=str.lower)
    # The same repository every run, so the stored record does not flip between
    # two repositories that both show the person.
    return sorted(top, key=lambda cand: (cand[2] or '').lower())[0], []


def settle(winners):
    ''' Take away an account that more than one person would be given. The
        person a stronger source names keeps it; between equals nobody does.
        Keyword arguments:
          winners: {person key: (source, login, repository)}
        Returns:
          (kept, shared): the winners that stand, and {login: [person keys]}
          for every account more than one person laid claim to
    '''
    claims = collections.defaultdict(list)
    for key, winner in winners.items():
        claims[winner[1].lower()].append(key)
    kept = dict(winners)
    shared = {}
    for login, keys in claims.items():
        if len(keys) < 2:
            continue
        best = min(RANK[winners[key][0]] for key in keys)
        strongest = [key for key in keys if RANK[winners[key][0]] == best]
        for key in keys:
            if len(strongest) > 1 or key not in strongest:
                del kept[key]
        shared[login] = sorted(keys)
    return kept, shared


def plan(stored, winner, conclusive, now):
    ''' What to do to one roster record
        Keyword arguments:
          stored: the record's github sub-document, or None
          winner: (source, login, repository) found for the person, or None
          conclusive: the sources whose route ran to the end for this person, so
                      that finding nothing means there is nothing
          now: the "found" date (YYYY-MM-DD) for an account not stored before
        Returns:
          ('set', sub-document), ('unset', None) or (None, None)
    '''
    stored = stored or None
    had = (stored or {}).get('source')
    if had == 'manual':
        return None, None
    if not winner:
        return ('unset', None) if stored and had in conclusive else (None, None)
    source, login, repository = winner
    if stored and RANK.get(had, len(RANK)) < RANK[source] and had not in conclusive:
        # What is stored came from a stronger source that could not be asked
        # this time. A weaker answer does not replace it.
        return None, None
    doc = {'login': login, 'source': source}
    if repository:
        doc['repository'] = repository
    if stored and all(stored.get(field) == doc.get(field)
                      for field in ('login', 'source', 'repository')):
        return None, None
    same = stored and str(stored.get('login') or '').lower() == login.lower()
    doc['found'] = stored['found'] if same and stored.get('found') else now
    return 'set', doc


# -----------------------------------------------------------------------------

def orcid_get(url):
    ''' GET from the ORCID public API, retrying with backoff on rate-limit
        responses (429/503) and transient timeouts.
        Keyword arguments:
          url: full request URL
        Returns:
          Parsed JSON dict on HTTP 200, else None. Never raises on HTTP status
          or JSON-decode errors.
    '''
    headers = {"Accept": "application/json"}
    for attempt in range(1, ORCID_MAX_RETRIES + 1):
        try:
            resp = requests.get(url, headers=headers, timeout=15)
        except TIMEOUT:
            LOGGER.warning(f"ORCID request timed out ({attempt}/{ORCID_MAX_RETRIES}): {url}")
            if attempt < ORCID_MAX_RETRIES:
                time.sleep(ORCID_BACKOFF * attempt)
            continue
        except requests.exceptions.RequestException as err:
            LOGGER.warning(f"ORCID request failed for {url}: {err}")
            return None
        if resp.status_code == 200:
            try:
                return resp.json()
            except ValueError:
                LOGGER.warning(f"ORCID returned non-JSON for {url}")
                return None
        if resp.status_code in (429, 503):
            retry_after = resp.headers.get('Retry-After', '')
            wait = int(retry_after) if retry_after.isdigit() else ORCID_BACKOFF * attempt
            LOGGER.warning(f"ORCID rate-limited ({resp.status_code}); waiting {wait}s "
                           f"({attempt}/{ORCID_MAX_RETRIES})")
            if attempt < ORCID_MAX_RETRIES:
                time.sleep(wait)
            continue
        # Deprecated (301), not found (404), deactivated/locked (409), etc.
        LOGGER.debug(f"ORCID {resp.status_code} for {url}")
        return None
    LOGGER.warning(f"ORCID request gave up after {ORCID_MAX_RETRIES} attempts: {url}")
    return None


def github_down(reason):
    ''' Stop asking GitHub for the rest of the run
        Keyword arguments:
          reason: why
        Returns:
          Never; raises GitHubDown
    '''
    if not GITHUB['down']:
        LOGGER.warning(f"GitHub will not be asked again in this run: {reason}")
    GITHUB['down'] = reason
    raise GitHubDown(reason)


def github_limited(resp, attempt):
    ''' Deal with an answer that is GitHub saying "too many requests"
        Keyword arguments:
          resp: the response
          attempt: which attempt at the request this was
        Returns:
          True when the request should be made again (the wait is already over),
          False when the answer is not about a rate limit
        Raises:
          GitHubDown when the limit cannot be waited out
    '''
    if resp.status_code not in (403, 429):
        return False
    if resp.headers.get('X-RateLimit-Remaining') == '0':
        github_down("rate limit reached")
    retry_after = resp.headers.get('Retry-After', '')
    if not retry_after and 'rate limit' not in resp.text.lower():
        return False
    # Told to slow down. Wait it out when that is short.
    wait = int(retry_after) if retry_after.isdigit() else GITHUB_BACKOFF * attempt
    if wait > GITHUB_MAX_WAIT or attempt == GITHUB_MAX_RETRIES:
        github_down("secondary rate limit")
    time.sleep(wait)
    return True


def github_get(path, params=None):
    ''' GET from the GitHub REST API.
        "Nothing there" and "could not find out" are kept apart, because the
        first may remove a stored account and the second must not.
        Keyword arguments:
          path: path under api.github.com
          params: optional query parameters
        Returns:
          Decoded JSON, or None when GitHub has nothing to give at that path (a
          404, an empty repository, a refusal that is about that one item)
        Raises:
          GitHubDown when the answer is unknown: rate limit reached, token
          refused, or no usable answer after the retries
    '''
    if GITHUB['down']:
        raise GitHubDown(GITHUB['down'])
    for attempt in range(1, GITHUB_MAX_RETRIES + 1):
        try:
            resp = GITHUB['session'].get(f"{GITHUB_API}{path}", params=params, timeout=15)
        except requests.exceptions.RequestException as err:
            LOGGER.warning(f"GitHub request failed ({attempt}/{GITHUB_MAX_RETRIES}) for "
                           f"{path}: {type(err).__name__}")
            if attempt < GITHUB_MAX_RETRIES:
                time.sleep(GITHUB_BACKOFF * attempt)
            continue
        COUNT['github_requests'] += 1
        if resp.status_code == 200:
            try:
                return resp.json()
            except ValueError:
                LOGGER.warning(f"GitHub returned non-JSON for {path}")
                continue
        if resp.status_code == 204:
            # An empty repository has no contributors
            return None
        if github_limited(resp, attempt):
            continue
        if resp.status_code == 401:
            github_down("the token was refused")
        if resp.status_code >= 500:
            LOGGER.warning(f"GitHub {resp.status_code} ({attempt}/{GITHUB_MAX_RETRIES}) "
                           f"for {path}")
            if attempt < GITHUB_MAX_RETRIES:
                time.sleep(GITHUB_BACKOFF * attempt)
            continue
        if resp.status_code != 404:
            # A refusal about this one item (a blocked repository, a contributor
            # list too long to serve). It will be the same answer tomorrow.
            LOGGER.warning(f"GitHub {resp.status_code} for {path}")
            COUNT['github_refused'] += 1
        return None
    return github_down(f"no answer for {path}")


def github_page(login):
    ''' An account's public profile page on github.com.
        The website is not the API: it has no stated rate limit and promises
        nothing about its markup. So pages are asked for slowly (PAGE_PAUSE),
        and this is best effort: a page that cannot be had after the retries
        ends the reading of pages for the run - the accounts are then matched
        on what the API gives, and the run counts as cut short.
        Keyword arguments:
          login: GitHub login
        Returns:
          The page's HTML, or None when the account has no page or pages are
          not being read
    '''
    if GITHUB['pages_down']:
        return None
    reason = "no answer"
    for attempt in range(1, GITHUB_MAX_RETRIES + 1):
        try:
            resp = GITHUB['pages'].get(f"{GITHUB_SITE}/{login}", timeout=20)
        except requests.exceptions.RequestException as err:
            reason = type(err).__name__
            if attempt < GITHUB_MAX_RETRIES:
                time.sleep(GITHUB_BACKOFF * attempt)
            continue
        COUNT['page_requests'] += 1
        if resp.status_code in (200, 404):
            if PAGE_PAUSE:
                time.sleep(PAGE_PAUSE)
            return resp.text if resp.status_code == 200 else None
        reason = f"HTTP {resp.status_code}"
        if resp.status_code != 429 and resp.status_code < 500:
            break
        retry_after = resp.headers.get('Retry-After', '')
        if retry_after.isdigit():
            wait = int(retry_after)
        else:
            wait = (PAGE_BACKOFF if resp.status_code == 429 else GITHUB_BACKOFF) * attempt
        if wait > GITHUB_MAX_WAIT:
            break
        if attempt < GITHUB_MAX_RETRIES:
            time.sleep(wait)
    GITHUB['pages_down'] = f"{reason} for the profile page of {login}"
    LOGGER.warning(f"GitHub profile pages will not be read again in this run: "
                   f"{GITHUB['pages_down']}")
    return None


def load_roster():
    ''' Read the roster, one entry per person
        Keyword arguments:
          None
        Returns:
          {person key: {key, records, given, family, orcids, eid, name, userId}}
    '''
    people = {}
    try:
        rows = DB['dis'].orcid.find({}, {"given": 1, "family": 1, "orcid": 1, "employeeId": 1,
                                         "userIdO365": 1, "github": 1})
        for row in rows:
            key = person_key(row)
            person = people.setdefault(key, {"key": key, "records": [], "given": [],
                                             "family": [], "orcids": [],
                                             "eid": row.get('employeeId'), "userId": None})
            person['records'].append(row)
            person['given'].extend(as_list(row.get('given')))
            person['family'].extend(as_list(row.get('family')))
            if row.get('orcid'):
                person['orcids'].append(str(row['orcid']).strip())
            person['userId'] = person['userId'] or row.get('userIdO365')
    except Exception as err:
        terminate_program(err)
    for person in people.values():
        person['name'] = ' '.join(part for part in ((person['given'] or [''])[0],
                                                    (person['family'] or [''])[0]) if part) \
                         or person['key']
    return people


def orcid_route(people, candidates, conclusive):
    ''' Accounts that people link from their own ORCID records
        Keyword arguments:
          people: the roster, from load_roster
          candidates: {person key: [(source, login, repository)]}, added to
          conclusive: {person key: set of sources}; "orcid" is taken out for a
                      person whose record or whose account could not be read
        Returns:
          None
    '''
    todo = sorted((oid, key) for key, person in people.items() for oid in person['orcids'])
    for oid, key in tqdm(todo, desc="Reading ORCID records"):
        data = orcid_get(f"{CONFIG['orcid']['base']}{oid}/person")
        if data is None:
            COUNT['orcid_unavailable'] += 1
            conclusive[key].discard('orcid')
            continue
        COUNT['orcid_read'] += 1
        for login in github_logins(data):
            COUNT['orcid_links'] += 1
            # A link is to an account's page whether that account is a person's
            # or a lab's organization. Only the first is theirs.
            try:
                user = github_get(f"/users/{login}")
            except GitHubDown:
                conclusive[key].discard('orcid')
                continue
            if not user:
                LOGGER.warning(f"{oid} links GitHub account {login}, which does not exist")
                COUNT['orcid_link_gone'] += 1
            elif user.get('type') != 'User':
                COUNT['orcid_link_not_person'] += 1
            else:
                candidates[key].append(('orcid', user.get('login') or login, None))


def works_by_repository():
    ''' The GitHub repositories that works on file name, and the people those
        works credit
        Keyword arguments:
          None
        Returns:
          {lowercase owner/repo: {name, eids, works}}
    '''
    repos = {}
    payload = {"relatedIdentifiers.relatedIdentifier": {"$regex": "github\\.com",
                                                        "$options": "i"},
               "jrc_author": {"$exists": True}}
    try:
        rows = DB['dis'].dois.find(payload, {"jrc_author": 1,
                                             "relatedIdentifiers.relatedIdentifier": 1})
        for row in rows:
            names = {repository_of(rel.get('relatedIdentifier'))
                     for rel in row.get('relatedIdentifiers') or [] if isinstance(rel, dict)}
            for name in names - {None}:
                repo = repos.setdefault(name.lower(), {"name": name, "eids": set(), "works": 0})
                repo['eids'].update(as_list(row.get('jrc_author')))
                repo['works'] += 1
    except Exception as err:
        terminate_program(err)
    return repos


def contributor_profile(login, profiles, names):
    ''' A GitHub account's name and ORCID iD, asked for once per run
        Keyword arguments:
          login: GitHub login
          profiles: cache, {lowercase login: profile}
          names: name_keys of everybody on the roster
        Returns:
          {login, name, orcid}
    '''
    if login.lower() not in profiles:
        user = github_get(f"/users/{login}") or {}
        accounts = github_get(f"/users/{login}/social_accounts") or []
        COUNT['profiles_read'] += 1
        # The API first, and the page only for what the API does not have: an
        # iD connected in the profile settings is shown on the page alone. And
        # the page only for an account whose profile name is the name of
        # somebody on the roster. The website serves pages to an anonymous
        # client a few at a time, far too slowly to read one for each of several
        # hundred contributors, and most of them are nobody we know. What this
        # gives up is a roster member's account under a name that is not theirs.
        orcid = orcid_of(accounts)
        if not orcid and profile_name_keys(user.get('name')) & names:
            orcid = orcid_on_page(github_page(user.get('login') or login))
        if orcid:
            COUNT['profile_orcids'] += 1
        profiles[login.lower()] = {"login": user.get('login') or login,
                                   "name": user.get('name'),
                                   "orcid": orcid}
    return profiles[login.lower()]


def read_repository(repo, people, index, profiles, candidates):
    ''' Tie the contributors of one repository to people
        Keyword arguments:
          repo: an entry from works_by_repository
          people: the roster, from load_roster
          index: {"orcid": {iD: person key}, "eid": {employeeId: person key},
                  "names": name_keys of everybody on the roster}
          profiles: contributor_profile's cache
          candidates: {person key: [(source, login, repository)]}, added to
        Returns:
          None
    '''
    info = github_get(f"/repos/{repo['name']}")
    if not info:
        COUNT['repositories_missing'] += 1
        return
    if info.get('private') is not False:
        # The token may be able to see a private repository. Who works in it is
        # not ours to show.
        COUNT['repositories_private'] += 1
        return
    full = info.get('full_name') or repo['name']
    contributors = github_get(f"/repos/{full}/contributors", {"per_page": CONTRIBUTORS}) or []
    COUNT['repositories_read'] += 1
    credited = [people[key] for key in sorted({index['eid'][eid] for eid in repo['eids']
                                               if eid in index['eid']})]
    for entry in contributors:
        if not isinstance(entry, dict) or entry.get('type') != 'User' or not entry.get('login'):
            continue
        profile = contributor_profile(entry['login'], profiles, index['names'])
        match = match_contributor(profile, credited, index['orcid'])
        if match:
            candidates[match[1]].append((match[0], profile['login'], full))


def repository_route(people, candidates):
    ''' Accounts found among the contributors of the repositories that works
        on file name
        Keyword arguments:
          people: the roster, from load_roster
          candidates: {person key: [(source, login, repository)]}, added to
        Returns:
          True when every repository was read to the end
    '''
    index = {"orcid": {oid: key for key, person in people.items() for oid in person['orcids']},
             "eid": {person['eid']: key for key, person in people.items() if person['eid']},
             "names": set().union(*(name_keys(person['given'], person['family'])
                                    for person in people.values()))}
    repos = works_by_repository()
    COUNT['repositories'] = len(repos)
    profiles = {}
    try:
        for slug in tqdm(sorted(repos), desc="Reading repository contributors"):
            read_repository(repos[slug], people, index, profiles, candidates)
    except GitHubDown as err:
        LOGGER.warning(f"Repositories were not all read ({err}); no account found that way "
                       "will be removed in this run")
        return False
    # A profile page that could not be read may have shown an ORCID iD. What
    # was found stands, but nothing is taken away on the strength of this run.
    return not GITHUB['pages_down']


def pick_accounts(people, candidates):
    ''' The one account each person is given, and the people for whom the
        evidence does not settle on one
        Keyword arguments:
          people: the roster, from load_roster
          candidates: {person key: [(source, login, repository)]}
        Returns:
          (kept, undecided): {person key: (source, login, repository)}, and
          the set of person keys left undecided
    '''
    winners = {}
    undecided = set()
    for key, found in candidates.items():
        winner, rivals = choose(found)
        if winner:
            winners[key] = winner
        elif rivals:
            undecided.add(key)
            RIVALS.append({"name": people[key]['name'], "userId": people[key]['userId'],
                           "logins": rivals})
    kept, shared = settle(winners)
    undecided.update(set(winners) - set(kept))
    for keys in (shared[login] for login in sorted(shared)):
        SHARED.append({"login": winners[keys[0]][1],
                       "names": [people[key]['name'] for key in keys],
                       "kept": next((people[key]['name'] for key in keys if key in kept), None)})
    for winner in kept.values():
        COUNT[f"found_{winner[0]}"] += 1
    COUNT['found'] = len(kept)
    return kept, undecided


def decide(people, candidates, conclusive):
    ''' Turn what was found into changes to roster records
        Keyword arguments:
          people: the roster, from load_roster
          candidates: {person key: [(source, login, repository)]}
          conclusive: {person key: set of sources that ran to the end}
        Returns:
          List of (record, action, sub-document)
    '''
    pinned = set()
    for key, person in people.items():
        by_hand = sum(1 for rec in person['records']
                      if (rec.get('github') or {}).get('source') == 'manual')
        if by_hand:
            pinned.add(key)
            COUNT['manual'] += by_hand
    # Somebody whose account was set by hand is settled. What the routes found
    # for them is not weighed, so the two accounts that made a person undecided
    # stop being reported once one of them is pinned.
    kept, undecided = pick_accounts(people, {key: found for key, found in candidates.items()
                                             if key not in pinned})
    todo = []
    # A date as text, like hireDate: the record is handed around as JSON, and a
    # nested datetime is one more thing for every reader of it to get right.
    now = datetime.now().strftime('%Y-%m-%d')
    for key, person in sorted(people.items()):
        if key in undecided or key in pinned:
            # The evidence disagrees with itself, or a person decided. Whatever
            # is stored stays.
            continue
        for rec in person['records']:
            stored = rec.get('github') or None
            action, doc = plan(stored, kept.get(key), conclusive[key], now)
            if action:
                note_change(person, stored, action, doc)
                todo.append((rec, action, doc))
    return todo


def note_change(person, stored, action, doc):
    ''' Count a change and keep it for the report
        Keyword arguments:
          person: the person, from load_roster
          stored: the record's github sub-document, or None
          action: "set" or "unset"
          doc: the sub-document to store, or None
        Returns:
          None
    '''
    was = (stored or {}).get('login')
    if action == 'unset':
        change = 'removed'
    else:
        change = 'changed' if was else 'added'
    COUNT[change] += 1
    CHANGES.append({"name": person['name'], "userId": person['userId'],
                    "change": change, "was": was, "before": stored or {},
                    "login": (doc or {}).get('login'),
                    "source": (doc or stored).get('source'),
                    "repository": (doc or stored).get('repository')})


def write_changes(todo):
    ''' Write the changes to the roster
        Keyword arguments:
          todo: list of (record, action, sub-document) from decide
        Returns:
          None
    '''
    coll = DB['dis'].orcid
    for rec, action, doc in todo:
        try:
            if action == 'set':
                coll.update_one({"_id": rec['_id']}, {"$set": {"github": doc}})
            else:
                coll.update_one({"_id": rec['_id']}, {"$unset": {"github": ""}})
            COUNT['written'] += 1
        except Exception as err:
            terminate_program(err)


def html_table(headings, rows, empty):
    ''' Build a zebra-striped table for the email. No per-cell border-radius and
        no margin on the table itself: Outlook's Word engine leaks tags as text
        around both. A trailing spacer row absorbs the last-row-before-</table>
        boundary.
        Keyword arguments:
          headings: column headings
          rows: list of rows, each a list of cells already made safe for HTML
          empty: message when there are no rows
        Returns:
          HTML table, or a plain message if empty
    '''
    if not rows:
        return f'<div style="color:{EMAIL_GRAY};font-size:13px;">{html.escape(empty)}</div>'
    trs = []
    for i, cells in enumerate(rows):
        bgattr = f' bgcolor="{EMAIL_STRIPE_BG}"' if i % 2 == 0 else ''
        bg = f'background-color:{EMAIL_STRIPE_BG};' if i % 2 == 0 else ''
        trs.append(f'<tr{bgattr} style="{bg}">'
                   + ''.join(f'<td style="padding:8px 10px;">{cell}</td>' for cell in cells)
                   + '</tr>')
    trs.append(f'<tr><td colspan="{len(headings)}" style="height:1px;line-height:1px;'
               'font-size:1px;">&nbsp;</td></tr>')
    head = ''.join(f'<td style="padding:6px 10px;">{html.escape(heading)}</td>'
                   for heading in headings)
    return ('<table role="presentation" width="100%" cellpadding="0" cellspacing="0" '
            'style="border-collapse:collapse;font-size:12.5px;">'
            f'<tr style="color:{EMAIL_GRAY};font-size:10.5px;text-transform:uppercase;'
            f'letter-spacing:.03em;">{head}</tr>' + ''.join(trs) + '</table>')


def html_person(entry):
    ''' A person's name for the email, linked to their page when that is known
        Keyword arguments:
          entry: dict with name and userId
        Returns:
          HTML
    '''
    name = html.escape(entry['name'])
    if not entry.get('userId'):
        return name
    return (f"<a href='https://dis.int.janelia.org/userui/{html.escape(entry['userId'])}' "
            f"style='color:{EMAIL_NAVY};text-decoration:none;font-weight:600;'>{name}</a>")


def html_login(login):
    ''' A GitHub login for the email, linked to the account
        Keyword arguments:
          login: GitHub login, or None
        Returns:
          HTML
    '''
    if not login:
        return ''
    login = html.escape(login)
    return (f"<a href='https://github.com/{login}' "
            f"style='color:{EMAIL_NAVY};text-decoration:none;'>{login}</a>")


def how_found(entry):
    ''' How an account was tied to a person, in words
        Keyword arguments:
          entry: dict with source and repository
        Returns:
          Text
    '''
    words = SOURCE_WORDS.get(entry.get('source'), str(entry.get('source') or ''))
    return f"{words} ({entry['repository']})" if entry.get('repository') else words


def other_account(entry):
    ''' Whether a change put a different account on the record
        Keyword arguments:
          entry: a change, from note_change
        Returns:
          True when the record held another login before
    '''
    return (entry['change'] == 'changed'
            and str(entry['was'] or '').lower() != str(entry['login'] or '').lower())


def how_changed(entry):
    ''' How an account was tied to a person and, when the account is the one
        already stored, how it was tied to them before. Without that, a record
        that only moved from a name match to an ORCID iD reads as no change.
        Keyword arguments:
          entry: a change, from note_change
        Returns:
          Text
    '''
    words = how_found(entry)
    if entry['change'] != 'changed' or other_account(entry):
        return words
    return f"{words}; was: {how_found(entry['before'])}"


def summary_rows(complete):
    ''' The run's counts, for the console and the email
        Keyword arguments:
          complete: True when every repository was read
        Returns:
          List of (label, value)
    '''
    return [
        ("ORCID records read", f"{COUNT['orcid_read']:,}"),
        ("ORCID records unavailable", f"{COUNT['orcid_unavailable']:,}"),
        ("GitHub links on ORCID records", f"{COUNT['orcid_links']:,}"),
        ("  to an account that is gone", f"{COUNT['orcid_link_gone']:,}"),
        ("  to an organization", f"{COUNT['orcid_link_not_person']:,}"),
        ("Repositories named by works", f"{COUNT['repositories']:,}"),
        ("Repositories read", f"{COUNT['repositories_read']:,}"
                              + ("" if complete or GITHUB['pages_down']
                                 else " (run cut short)")),
        ("Repositories gone", f"{COUNT['repositories_missing']:,}"),
        ("Repositories private", f"{COUNT['repositories_private']:,}"),
        ("Contributor profiles read", f"{COUNT['profiles_read']:,}"),
        ("  profile pages read", f"{COUNT['page_requests']:,}"
                                 + (" (stopped early)" if GITHUB['pages_down'] else "")),
        ("  showing an ORCID iD", f"{COUNT['profile_orcids']:,}"),
        ("GitHub requests", f"{COUNT['github_requests']:,}"),
        ("People with an account found", f"{COUNT['found']:,}"),
        ("  linked from their ORCID record", f"{COUNT['found_orcid']:,}"),
        ("  ORCID iD on the GitHub profile", f"{COUNT['found_profile']:,}"),
        ("  name matches a contributor", f"{COUNT['found_repository']:,}"),
        ("Two accounts for one person", f"{len(RIVALS):,}"),
        ("One account for two people", f"{len(SHARED):,}"),
        ("Set by hand (left alone)", f"{COUNT['manual']:,}"),
        ("Accounts added", f"{COUNT['added']:,}"),
        ("Accounts changed", f"{COUNT['changed']:,}"),
        ("Accounts removed", f"{COUNT['removed']:,}"),
    ]


def generate_email(complete):
    ''' Generate and send the HTML run-summary email.
        Keyword arguments:
          complete: True when every repository was read
        Returns:
          None
    '''
    run_data = JRC.get_run_data(__file__, __version__).strip()
    run_data += f" &middot; manifold: {ARG.MANIFOLD}"
    mode_label = 'WRITE' if ARG.WRITE else 'DRY RUN'
    mode_tone = 'good' if ARG.WRITE else 'warn'
    unsure = len(RIVALS) + len(SHARED)
    kpis = ''.join([
        JE.kpi_card(f"{COUNT['found']:,}", "People with an account", width='25%'),
        JE.kpi_card(f"{COUNT['added']:,}", "Added",
                    'good' if COUNT['added'] else 'neutral', '25%'),
        JE.kpi_card(f"{COUNT['changed'] + COUNT['removed']:,}", "Changed or removed",
                    'warn' if COUNT['changed'] + COUNT['removed'] else 'neutral', '25%'),
        JE.kpi_card(f"{unsure:,}", "Left undecided", 'warn' if unsure else 'neutral', '25%'),
    ])
    metrics = [[html.escape(label).replace('  ', '&nbsp;&nbsp;&nbsp;'), html.escape(value)]
               for label, value in summary_rows(complete)]
    body = JE.body_row(JE.section_header("&#128202; Run Summary")
                       + html_table(["Measure", "Count"], metrics, ""))
    rows = []
    for entry in CHANGES:
        account = html_login(entry['login'] or entry['was'])
        if other_account(entry):
            account += f" (was {html.escape(entry['was'])})"
        rows.append([html_person(entry), account, html.escape(how_changed(entry)),
                     html.escape(entry['change'])])
    body += JE.body_row(JE.section_header(f"&#9989; Changes ({len(CHANGES):,})")
                        + html_table(["Person", "Account", "How it was found", "Change"],
                                     rows, "Nothing changed."))
    if RIVALS:
        # Shown only when there are any: a standing empty section trains the
        # reader to skip the part of the mail that matters when it is not empty.
        rows = [[html_person(entry), ', '.join(html_login(login) for login in entry['logins'])]
                for entry in RIVALS]
        body += JE.body_row(JE.section_header(f"&#9888; Two accounts for one person "
                                              f"({len(RIVALS):,})")
                            + html_table(["Person", "Accounts"], rows, ""))
    if SHARED:
        rows = [[html_login(entry['login']), html.escape(', '.join(entry['names'])),
                 html.escape(entry['kept'] or 'nobody')] for entry in SHARED]
        body += JE.body_row(JE.section_header(f"&#9888; One account for two people "
                                              f"({len(SHARED):,})")
                            + html_table(["Account", "People", "Kept for"], rows, ""))
    msg = JE.render(os.path.basename(__file__), __version__, run_data,
                    mode_label, mode_tone, kpis, body)
    # To the developer only: the mail pairs people with accounts, some of them by
    # inference, and the pairs that need a decision need it from one person.
    try:
        LOGGER.info(f"Sending email to {DIS['developer']}")
        JRC.send_email(msg, DIS['sender'], DIS['developer'], "GitHub accounts on the roster",
                       mime='html')
    except Exception as err:
        print(str(err))
        traceback.print_exc()
        terminate_program(err)


def postprocessing(complete):
    ''' Report the run
        Keyword arguments:
          complete: True when every repository was read
        Returns:
          None
    '''
    for entry in CHANGES:
        account = entry['login'] or entry['was']
        was = f" (was {entry['was']})" if other_account(entry) else ''
        print(f"{entry['change']:8} {entry['name']}: {account}{was} - {how_changed(entry)}")
    for entry in RIVALS:
        print(f"undecided {entry['name']}: two accounts, {', '.join(entry['logins'])}")
    for entry in SHARED:
        print(f"undecided {entry['login']}: claimed for {', '.join(entry['names'])}; "
              f"kept for {entry['kept'] or 'nobody'}")
    for label, value in summary_rows(complete):
        print(f"{label + ':':36}{value}")
    if not ARG.WRITE:
        print("Dry run: nothing was written")
    if ARG.TEST or (ARG.WRITE and CHANGES):
        generate_email(complete)


def sync_github_accounts():
    ''' Find GitHub accounts and store them on the roster
        Keyword arguments:
          None
        Returns:
          None
    '''
    people = load_roster()
    LOGGER.info(f"People on the roster: {len(people):,}")
    candidates = collections.defaultdict(list)
    conclusive = {key: {'orcid'} for key in people}
    orcid_route(people, candidates, conclusive)
    complete = repository_route(people, candidates)
    if complete:
        for sources in conclusive.values():
            sources.update(('profile', 'repository'))
    todo = decide(people, candidates, conclusive)
    if ARG.WRITE:
        write_changes(todo)
    postprocessing(complete)


# -----------------------------------------------------------------------------

if __name__ == '__main__':
    PARSER = argparse.ArgumentParser(
        description="Find the GitHub accounts of people in the orcid collection")
    PARSER.add_argument('--manifold', dest='MANIFOLD', action='store',
                        default='prod', choices=['dev', 'prod'],
                        help='MongoDB manifold (dev, prod)')
    PARSER.add_argument('--test', dest='TEST', action='store_true',
                        default=False, help='Send email to developer')
    PARSER.add_argument('--write', dest='WRITE', action='store_true',
                        default=False, help='Write to database/config system')
    PARSER.add_argument('--verbose', dest='VERBOSE', action='store_true',
                        default=False, help='Flag, Chatty')
    PARSER.add_argument('--debug', dest='DEBUG', action='store_true',
                        default=False, help='Flag, Very chatty')
    ARG = PARSER.parse_args()
    LOGGER = JRC.setup_logging(ARG)
    LOGGER.info(f"Started run (version {__version__})")
    try:
        DIS = JRC.simplenamespace_to_dict(JRC.get_config("dis"))
    except Exception as err:
        terminate_program(err)
    initialize_program()
    CONFIG = configparser.ConfigParser()
    # config.ini lives beside this script; read by absolute path so the run
    # doesn't depend on the current working directory, and fail loudly if the
    # file is missing (ConfigParser.read() silently no-ops otherwise).
    CFGPATH = os.path.join(os.path.dirname(os.path.realpath(__file__)), 'config.ini')
    if not CONFIG.read(CFGPATH):
        terminate_program(f"Could not read config file {CFGPATH}")
    sync_github_accounts()
    terminate_program()
