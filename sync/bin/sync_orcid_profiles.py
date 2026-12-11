''' sync_orcid_profiles.py
    Store, on each roster record (the orcid collection), the profiles its owner
    lists on their public ORCID record, where the "Also on" logos of a person
    page read them.

    Three sites are read, each from the part of the ORCID record that holds it:

      scopus          Other IDs: a Scopus Author ID. Scopus puts it on the
                      ORCID record itself, once the person has signed in to
                      both, so it is not something anybody typed.
      google_scholar  Websites & social links: a link to a Google Scholar
                      profile (scholar.google.com/citations?user=...).
      researchgate    Websites & social links: a link to a ResearchGate profile
                      (researchgate.net/profile/...).

    Nothing is looked up at those sites. Neither Google Scholar nor
    ResearchGate has an API, and both bar reading their pages by program. What
    this program takes is the person's own statement, on a record only they
    can edit, that the profile is theirs.

    Only what the record shows to everyone is read. Each entry on an ORCID
    record has its own visibility, and one set to "Trusted parties" or "Only
    me" is not in the public record: its owner sees it when signed in, and
    this program does not.

    What is stored on the roster record:

      profiles: {scopus: [...], google_scholar: [...], researchgate: [...]}

    Identifiers only - the author ID, the Scholar user, the ResearchGate
    profile name - and never the link as it was typed. The page builds the
    link from the identifier, after checking its shape again. A site with no
    profile has no key, and a person with none has no profiles field.

    The answer is worked out afresh on every run. A profile that is no longer
    on the ORCID record is removed from the roster record. A record that ORCID
    could not be asked about is left as it is, so an outage removes nothing.

    Nothing is written without --write.

    An HTML summary email is sent to the developer when --test is supplied, or
    when --write is supplied and something changed.
'''

__version__ = '1.0.0'

import argparse
import collections
import configparser
import html
from operator import attrgetter
import os
import re
import sys
import time
import traceback
from urllib.parse import parse_qs, urlsplit
import requests
from tqdm import tqdm
import jrc_common.jrc_common as JRC
import jrc_email.jrc_email as JE

# pylint: disable=broad-exception-caught,logging-fstring-interpolation

# Database
DB = {}
# Counters
COUNT = collections.defaultdict(lambda: 0, {})
# Global variables
ARG = CONFIG = DIS = LOGGER = None
# ORCID rate-limit handling (~24 req/s, bursts -> 503, plus daily quotas)
ORCID_MAX_RETRIES = 4
ORCID_BACKOFF = 2
TIMEOUT = (requests.exceptions.ConnectTimeout, requests.exceptions.ReadTimeout,
           requests.exceptions.Timeout)
# The sites, in the order they are reported: the key stored on the roster
# record, and the name people know the site by.
SITES = {'scopus': 'Scopus', 'google_scholar': 'Google Scholar', 'researchgate': 'ResearchGate'}
# The shape of an identifier on each site. Anything else is not stored. The
# person page holds copies of these three, because it is deployed apart from
# this program, and tests/test_orcid_profiles.py fails when they drift.
SHAPE = {'scopus': re.compile(r'^\d{5,15}$'),
         'google_scholar': re.compile(r'^[A-Za-z0-9_-]{12}$'),
         'researchgate': re.compile(r'^[A-Za-z0-9_-]{1,100}$')}
# Where a profile is, given its identifier. Used for the email only: the page
# builds its own links.
PROFILE_URL = {'scopus': 'https://www.scopus.com/authid/detail.uri?authorId={}',
               'google_scholar': 'https://scholar.google.com/citations?user={}',
               'researchgate': 'https://www.researchgate.net/profile/{}'}
# The "Other IDs" type that Scopus writes
SCOPUS_TYPE = 'scopus author id'
# scholar.google.com, and the national hosts some people copy their link from
# (scholar.google.ca, scholar.google.co.uk)
SCHOLAR_HOST = re.compile(r'^scholar\.google\.[a-z]{2,3}(?:\.[a-z]{2})?$')
# What the run found, for the console and the summary email
CHANGES = []
# Palette for the email tables that jrc_email does not cover. Inline styles
# only, for reliable rendering in older Outlook.
EMAIL_NAVY = '#1f3a5f'
EMAIL_GRAY = '#5b6b7c'
EMAIL_STRIPE_BG = '#f7f9fb'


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
    ''' Initialize the database connection
        Keyword arguments:
          None
        Returns:
          None
    '''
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
# Reading what an ORCID record says. No network or database below this line
# until the next one: these are the rules, and they are tested on their own.

def as_list(value):
    ''' A value as a list
        Keyword arguments:
          value: a list, a single value, or nothing
        Returns:
          List
    '''
    if value is None or value == '':
        return []
    return value if isinstance(value, list) else [value]


def link_parts(url):
    ''' The parts of a link as somebody typed it, with or without "https://"
        Keyword arguments:
          url: the link
        Returns:
          (host without "www.", path, query as {name: [values]}); the host is
          empty when the text is not a link
    '''
    text = str(url or '').strip()
    if not text:
        return '', '', {}
    if '://' not in text:
        text = 'https://' + text
    try:
        parts = urlsplit(text)
        host = (parts.hostname or '').lower()
    except ValueError:
        return '', '', {}
    if host.startswith('www.'):
        host = host[4:]
    return host, parts.path, parse_qs(parts.query)


def website_profile(url):
    ''' The profile a website link points to
        Keyword arguments:
          url: a link from "Websites & social links"
        Returns:
          (site key, identifier). Both None for a link to somewhere else. A
          site key with no identifier is a link to the site that is not a
          profile: a search, a paper, a lab's page.
    '''
    host, path, query = link_parts(url)
    if SCHOLAR_HOST.match(host):
        user = (query.get('user') or [''])[0].strip()
        if path.rstrip('/') == '/citations' and SHAPE['google_scholar'].match(user):
            return 'google_scholar', user
        return 'google_scholar', None
    if host == 'researchgate.net':
        segments = [segment for segment in path.split('/') if segment]
        if len(segments) > 1 and segments[0].lower() == 'profile' \
           and SHAPE['researchgate'].match(segments[1]):
            return 'researchgate', segments[1]
        return 'researchgate', None
    return None, None


def scopus_id(item):
    ''' The author ID in one "Other IDs" entry
        Keyword arguments:
          item: an external-identifier from an ORCID record
        Returns:
          (is a Scopus entry, author ID or None)
    '''
    if not isinstance(item, dict) \
       or str(item.get('external-id-type') or '').strip().lower() != SCOPUS_TYPE:
        return False, None
    value = str(item.get('external-id-value') or '').strip()
    return True, value if SHAPE['scopus'].match(value) else None


def profiles_of(person):
    ''' The profiles an ORCID record lists
        Keyword arguments:
          person: the /person part of an ORCID record
        Returns:
          (profiles, skipped): {site key: [identifier, ...]} in the order of
          the ORCID record, with no key for a site that has none; and the site
          keys of entries that name a site without being a usable profile, one
          per entry
    '''
    found = collections.defaultdict(list)
    skipped = []

    def keep(site, identifier):
        if site and identifier:
            if identifier not in found[site]:
                found[site].append(identifier)
        elif site:
            skipped.append(site)

    person = person if isinstance(person, dict) else {}
    for item in as_list((person.get('external-identifiers') or {}).get('external-identifier')):
        is_scopus, identifier = scopus_id(item)
        keep('scopus' if is_scopus else None, identifier)
    for item in as_list((person.get('researcher-urls') or {}).get('researcher-url')):
        if isinstance(item, dict):
            keep(*website_profile((item.get('url') or {}).get('value')))
    return {site: found[site] for site in SITES if found.get(site)}, skipped


def canonical(profiles):
    ''' Profiles in a form that compares equal whatever order ORCID lists them
        in, so that a reordering there is not a change here
        Keyword arguments:
          profiles: {site key: [identifier, ...]}, or anything else
        Returns:
          {site key: sorted identifiers}, without empty sites
    '''
    if not isinstance(profiles, dict):
        return {}
    out = {}
    for site, held in profiles.items():
        identifiers = sorted(str(identifier) for identifier in as_list(held) if identifier)
        if identifiers:
            out[site] = identifiers
    return out


def plan(stored, found):
    ''' What to do to one roster record
        Keyword arguments:
          stored: the record's profiles sub-document, or None
          found: the profiles its ORCID record lists now
        Returns:
          ('set', sub-document), ('unset', None) or (None, None)
    '''
    if canonical(stored) == canonical(found):
        return None, None
    if not canonical(found):
        return 'unset', None
    return 'set', found


def describe(stored, found):
    ''' What changed between two sets of profiles, in words
        Keyword arguments:
          stored: the profiles the roster record held
          found: the profiles its ORCID record lists now
        Returns:
          Text such as "Scopus added; ResearchGate removed"
    '''
    before, after = canonical(stored), canonical(found)
    words = []
    for site, name in SITES.items():
        if site in after and site not in before:
            words.append(f"{name} added")
        elif site in before and site not in after:
            words.append(f"{name} removed")
        elif before.get(site) != after.get(site):
            words.append(f"{name} changed")
    # A key this program does not know, left on the record by hand or by an
    # older version. It goes when the record is next written, so it is said.
    words.extend(f"{site} removed" for site in before if site not in SITES)
    return '; '.join(words)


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


def load_records():
    ''' The roster records that hold an ORCID iD
        Keyword arguments:
          None
        Returns:
          List of records, in iD order
    '''
    try:
        rows = DB['dis'].orcid.find({"orcid": {"$exists": True, "$nin": [None, ""]}},
                                    {"orcid": 1, "given": 1, "family": 1, "userIdO365": 1,
                                     "profiles": 1})
        return sorted(rows, key=lambda row: str(row['orcid']))
    except Exception as err:
        terminate_program(err)
    return []


def note_change(rec, action, found):
    ''' Count a change and keep it for the report
        Keyword arguments:
          rec: the roster record
          action: "set" or "unset"
          found: the profiles its ORCID record lists now
        Returns:
          None
    '''
    stored = rec.get('profiles')
    if action == 'unset':
        change = 'removed'
    else:
        change = 'changed' if canonical(stored) else 'added'
    COUNT[change] += 1
    name = f"{(as_list(rec.get('given')) or ['?'])[0]} {(as_list(rec.get('family')) or ['?'])[0]}"
    CHANGES.append({"name": name, "userId": rec.get('userIdO365'), "change": change,
                    "what": describe(stored, found), "profiles": found})


def decide(records):
    ''' Read each person's ORCID record and work out the changes
        Keyword arguments:
          records: roster records, from load_records
        Returns:
          List of (record, action, sub-document)
    '''
    todo = []
    for rec in tqdm(records, desc="Reading ORCID records"):
        data = orcid_get(f"{CONFIG['orcid']['base']}{str(rec['orcid']).strip()}/person")
        if data is None:
            # Unknown, which is not the same as none: the record is left alone.
            COUNT['orcid_unavailable'] += 1
            continue
        COUNT['orcid_read'] += 1
        found, skipped = profiles_of(data)
        for site in skipped:
            COUNT[f"skipped_{site}"] += 1
        for site in found:
            COUNT[f"found_{site}"] += 1
        if found:
            COUNT['found'] += 1
        action, doc = plan(rec.get('profiles'), found)
        if action:
            note_change(rec, action, found)
            todo.append((rec, action, doc))
    return todo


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
                coll.update_one({"_id": rec['_id']}, {"$set": {"profiles": doc}})
            else:
                coll.update_one({"_id": rec['_id']}, {"$unset": {"profiles": ""}})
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


def html_profiles(profiles):
    ''' The profiles a person has now, each linked, for the email
        Keyword arguments:
          profiles: {site key: [identifier, ...]}
        Returns:
          HTML
    '''
    links = []
    for site, name in SITES.items():
        for identifier in as_list((profiles or {}).get(site)):
            url = PROFILE_URL[site].format(html.escape(str(identifier), quote=True))
            links.append(f"<a href='{url}' style='color:{EMAIL_NAVY};text-decoration:none;'>"
                         f"{html.escape(name)}</a>")
    return ', '.join(links) or '&mdash;'


def summary_rows():
    ''' The run's counts, for the console and the email
        Keyword arguments:
          None
        Returns:
          List of (label, value)
    '''
    rows = [("ORCID records read", f"{COUNT['orcid_read']:,}"),
            ("ORCID records unavailable", f"{COUNT['orcid_unavailable']:,}"),
            ("People with a profile", f"{COUNT['found']:,}")]
    rows.extend((f"  {name}", f"{COUNT[f'found_{site}']:,}") for site, name in SITES.items())
    skipped = sum(COUNT[f"skipped_{site}"] for site in SITES)
    rows.extend([("Entries that are not a profile", f"{skipped:,}"),
                 ("Added", f"{COUNT['added']:,}"),
                 ("Changed", f"{COUNT['changed']:,}"),
                 ("Removed", f"{COUNT['removed']:,}"),
                 ("Records written", f"{COUNT['written']:,}")])
    return rows


def generate_email():
    ''' Generate and send the HTML run-summary email.
        Keyword arguments:
          None
        Returns:
          None
    '''
    run_data = JRC.get_run_data(__file__, __version__).strip()
    run_data += f" &middot; manifold: {ARG.MANIFOLD}"
    mode_label = 'WRITE' if ARG.WRITE else 'DRY RUN'
    mode_tone = 'good' if ARG.WRITE else 'warn'
    gone = COUNT['changed'] + COUNT['removed']
    kpis = ''.join([
        JE.kpi_card(f"{COUNT['found']:,}", "People with a profile", width='25%'),
        JE.kpi_card(f"{COUNT['added']:,}", "Added",
                    'good' if COUNT['added'] else 'neutral', '25%'),
        JE.kpi_card(f"{gone:,}", "Changed or removed", 'warn' if gone else 'neutral', '25%'),
        JE.kpi_card(f"{COUNT['orcid_unavailable']:,}", "ORCID records unavailable",
                    'warn' if COUNT['orcid_unavailable'] else 'neutral', '25%'),
    ])
    metrics = [[html.escape(label).replace('  ', '&nbsp;&nbsp;&nbsp;'), html.escape(value)]
               for label, value in summary_rows()]
    body = JE.body_row(JE.section_header("&#128202; Run Summary")
                       + html_table(["Measure", "Count"], metrics, ""))
    rows = [[html_person(entry), html_profiles(entry['profiles']), html.escape(entry['what']),
             html.escape(entry['change'])] for entry in CHANGES]
    body += JE.body_row(JE.section_header(f"&#9989; Changes ({len(CHANGES):,})")
                        + html_table(["Person", "Profiles now", "What changed", "Change"],
                                     rows, "Nothing changed."))
    msg = JE.render(os.path.basename(__file__), __version__, run_data,
                    mode_label, mode_tone, kpis, body)
    try:
        LOGGER.info(f"Sending email to {DIS['developer']}")
        JRC.send_email(msg, DIS['sender'], DIS['developer'], "ORCID profile links on the roster",
                       mime='html')
    except Exception as err:
        print(str(err))
        traceback.print_exc()
        terminate_program(err)


def postprocessing():
    ''' Report the run
        Keyword arguments:
          None
        Returns:
          None
    '''
    for entry in CHANGES:
        print(f"{entry['change']:8} {entry['name']}: {entry['what']}")
    for label, value in summary_rows():
        print(f"{label + ':':36}{value}")
    if not ARG.WRITE:
        print("Dry run: nothing was written")
    if ARG.TEST or (ARG.WRITE and CHANGES):
        generate_email()


def sync_orcid_profiles():
    ''' Read the profiles on ORCID records and store them on the roster
        Keyword arguments:
          None
        Returns:
          None
    '''
    records = load_records()
    LOGGER.info(f"Roster records with an ORCID iD: {len(records):,}")
    todo = decide(records)
    if ARG.WRITE:
        write_changes(todo)
    postprocessing()


# -----------------------------------------------------------------------------

if __name__ == '__main__':
    PARSER = argparse.ArgumentParser(
        description="Store the profiles people list on their ORCID record in the orcid collection")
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
    sync_orcid_profiles()
    terminate_program()
