''' sync_cost_centers.py
    Keep the cost_center collection in step with the list of cost centers on
    the Janelia configuration system (config/cost_centers), for the "Cost
    centers" section of the Curate tab on a DOI page. The page reads the
    collection and never the configuration system: the web application is
    deployed apart from it and does not depend on it.

    A cost center a curator adds there becomes a tag on the DOI: an entry in
    jrc_tag under the cost center's name, of type "cost_center", carrying its
    code. This program never writes to a DOI. It does read the DOIs' cost
    center tags, to report any that still go by a name the cost center has
    since lost.

    Only the cost centers at Janelia Research Campus are kept, the inactive
    ones included, so that a cost center on an old DOI still has a name after
    it is closed. What is stored for each:

      code        the cost center's code (CC50040): the key. Names change.
      name        its name on the list, with stray spaces removed
      active      True or False, always present
      left_out    {why[, name]}, only for a cost center that a DOI should not
                  be tagged with. "why" is one of:
                    tbd      the name says "TBD": a placeholder, for labs or
                             people who are not named yet ("TBD Labs_Biology")
                    ignored  the cost center has the name of an organization
                             on the ignore list (to_ignore, type "group"): one
                             whose people are not taken into the roster, so
                             its work is not what DOIs are tagged for
                    name     the cost center has the name of a supervisory
                             organization ("Media Prep")
                    lab      the cost center is named for the person who heads
                             a lab ("Robert Smith", for Bob Smith Lab)
                    project  the cost center has a name the project map holds,
                             a project's own or another name for it ("Widget
                             Atlas", for the project Widget Atlas Team)
                  "name" is the organization or project, for the last four.
                  For "name", "lab" and "project" it is a tag already, and
                  says what the cost center would. Names are compared without
                  case, spaces or punctuation. An organization may be both on
                  the ignore list and a supervisory organization we hold:
                  "ignored" is said first, so that nobody is sent to a tag for
                  it.
      updated     when this program last changed the entry

    A cost center is taken to be a lab's when its name, less what follows the
    person's name (" - Janelia", a note in parentheses), either is a lab's
    name without the word "Lab" or is a name the roster holds for a person
    whose group is a lab. Both tests are needed: the lab may use a nickname
    the cost center does not (Bob and Robert), and the roster may not hold
    the form of a name the lab and the cost center both use.

    The Curate tab offers a cost center that is active and has no left_out.

    Unlike sync_suporg_to_mongo.py, which only adds, this program also follows
    a change of name or status. A cost center that is no longer on the list is
    made inactive and never deleted. Should the list come back far shorter
    than the collection, or the organizations or lab heads not be readable,
    the run stops without writing: half a list must not close the rest.

    Nothing is written without --write.

    An HTML summary email is sent to the developer when --test is supplied, or
    when --write is supplied and something changed.
'''

__version__ = '1.1.0'

import argparse
import collections
from datetime import datetime
import html
from operator import attrgetter
import os
import re
import sys
import traceback
import unicodedata
import jrc_common.jrc_common as JRC
import jrc_email.jrc_email as JE

# pylint: disable=broad-exception-caught,logging-fstring-interpolation

# Database
DB = {}
# Counters
COUNT = collections.defaultdict(lambda: 0, {})
# Global variables
ARG = DIS = LOGGER = None
# The configuration that holds the list, and how a Janelia cost center and an
# active one are told on it
CONFIG_NAME = 'cost_centers'
LOCATION = 'Janelia Research Campus'
ACTIVE = 'A'
# The list must hold at least this share of the cost centers the collection
# does, or it is taken to be damaged and nothing is written
FEWEST = 0.5
# What may be written between a person's name and "Janelia" in a cost center's
# name: a hyphen, a dash, or the mark a dash turns into when the list is
# stored in the wrong character set
DASH = '-–—¿'
# A cost center with this word in its name is a placeholder. An underscore
# ends a word here ("Labs_TBD"), which \b would not allow.
PLACEHOLDER = re.compile(r'(?<![a-z0-9])tbd(?![a-z0-9])', re.IGNORECASE)
# The type of a jrc_tag entry that is a cost center, as the Curate tab writes
# it (COST_CENTER_TYPE in the web application)
COST_CENTER_TYPE = 'cost_center'
# The most rows of changes the email lists
EMAIL_ROWS = 100
# What the run found, for the console and the summary email
CHANGES = []
# Cost center tags on DOIs that go by a name the cost center no longer has
OLD_NAMES = []
# Palette for the email tables that jrc_email does not cover. Inline styles
# only, for reliable rendering in older Outlook.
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
# The rules. No network or database below this line until the next one: these
# are tested on their own.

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


def tidy(text):
    ''' Text with single spaces and none at either end
        Keyword arguments:
          text: a name as the list gives it
        Returns:
          The name as it is stored
    '''
    return re.sub(r'\s+', ' ', str(text or '')).strip()


def plain(text):
    ''' Text for comparing names: lower case, no accents, single spaces
        Keyword arguments:
          text: a name
        Returns:
          The name in that form
    '''
    text = unicodedata.normalize('NFKD', str(text or ''))
    return tidy(''.join(char for char in text if not unicodedata.combining(char))).lower()


def squash(text):
    ''' Text for telling whether two names are the same name: letters and
        digits only, so that "Fly Light" is "FlyLight" and "Stem Cell & Primary
        Culture" is "Stem Cell and Primary Culture"
        Keyword arguments:
          text: a name
        Returns:
          The name in that form
    '''
    return re.sub(r'[^a-z0-9]', '', plain(text).replace('&', ' and '))


def person_part(name):
    ''' A cost center's name less what may follow a person's name in it
        Keyword arguments:
          name: cost center name
        Returns:
          The rest, in the form plain() gives
    '''
    name = re.sub(rf'\s*[{DASH}]\s*janelia\b.*$', '', tidy(name), flags=re.IGNORECASE)
    return plain(re.sub(r'\s*\([^)]*\)\s*$', '', name))


def janelia_centers(config):
    ''' The cost centers at Janelia, from the list
        Keyword arguments:
          config: the configuration: {code: {organization, location, status, ...}}
        Returns:
          {code: {name, active}}
    '''
    found = {}
    for code, rec in (config or {}).items():
        if not isinstance(rec, dict) or rec.get('location') != LOCATION:
            continue
        code, name = tidy(code), tidy(rec.get('organization'))
        if code and name:
            found[code] = {"name": name, "active": rec.get('status') == ACTIVE}
    return found


def lab_heads(rows):
    ''' The names the roster holds for the people who head a lab
        Keyword arguments:
          rows: roster records that have a group
        Returns:
          {name in the form plain() gives: the lab}. A given name is also taken
          without what follows its first word, since a cost center leaves out
          a middle name.
    '''
    heads = {}
    for row in rows:
        lab = tidy(row.get('group'))
        if not lab.endswith(' Lab'):
            continue
        for given in as_list(row.get('given')):
            for family in as_list(row.get('family')):
                for form in (f"{given} {family}", f"{tidy(given).split(' ')[0]} {family}"):
                    if plain(form):
                        heads.setdefault(plain(form), lab)
    return heads


def name_index(suporgs, heads, ignored=(), projects=()):
    ''' What a cost center's name is compared with
        Keyword arguments:
          suporgs: the names of the supervisory organizations, active or not
          heads: from lab_heads
          ignored: the names of the organizations on the ignore list
          projects: the project map, as (name, project) pairs
        Returns:
          {names: {squashed name: organization}, labs: {the person a lab is
           named for: lab}, heads: from lab_heads, ignored: {squashed name:
           organization}, projects: {squashed name: project}}. A project is
          found by its own name and by every other name the map holds for it.
    '''
    names, labs, skipped, mapped = {}, {}, {}, {}
    for org in sorted(tidy(name) for name in ignored if tidy(name)):
        skipped.setdefault(squash(org), org)
    for name, project in sorted((tidy(name), tidy(project)) for name, project in projects):
        if project:
            mapped.setdefault(squash(project), project)
            if name:
                mapped.setdefault(squash(name), project)
    for suporg in sorted(tidy(name) for name in suporgs if tidy(name)):
        names.setdefault(squash(suporg), suporg)
        if suporg.endswith(' Lab') and plain(suporg[:-4]):
            labs.setdefault(plain(suporg[:-4]), suporg)
    return {"names": names, "labs": labs, "heads": heads, "ignored": skipped,
            "projects": mapped}


def left_out(name, index):
    ''' Why a DOI should not be tagged with a cost center
        Keyword arguments:
          name: cost center name
          index: from name_index
        Returns:
          {why: "tbd"}, or {why: "ignored", name: the organization on the
          ignore list}, or {why: "name", "project" or "lab", name: the
          supervisory organization or project that says what the cost center
          would}, or None
    '''
    if PLACEHOLDER.search(name):
        return {"why": 'tbd'}
    skipped = index['ignored'].get(squash(name))
    if skipped:
        return {"why": 'ignored', "name": skipped}
    same = index['names'].get(squash(name))
    if same:
        return {"why": 'name', "name": same}
    person = person_part(name)
    lab = index['labs'].get(person) or index['heads'].get(person)
    if lab:
        return {"why": 'lab', "name": lab}
    # After the lab: the project map also holds a lab head's name as another
    # name for the lab, and "the cost center of the lab" says more.
    project = index.get('projects', {}).get(squash(name))
    if project:
        return {"why": 'project', "name": project}
    return None


def wanted(centers, index):
    ''' What the collection should hold
        Keyword arguments:
          centers: from janelia_centers
          index: from name_index
        Returns:
          {code: {code, name, active[, left_out]}}
    '''
    target = {}
    for code, rec in centers.items():
        doc = {"code": code, "name": rec['name'], "active": bool(rec['active'])}
        mark = left_out(rec['name'], index)
        if mark:
            doc['left_out'] = mark
        target[code] = doc
    return target


def left_out_words(mark):
    ''' Why a cost center is not offered, in words
        Keyword arguments:
          mark: a left_out sub-document, or None
        Returns:
          Text, empty when it is offered
    '''
    if not mark:
        return ''
    if mark.get('why') == 'tbd':
        return 'a placeholder (TBD)'
    if mark.get('why') == 'ignored':
        return f"has the name of {mark.get('name')}, which is on the ignore list"
    if mark.get('why') == 'lab':
        return f"the cost center of {mark.get('name')}"
    if mark.get('why') == 'project':
        return f"a name for the project {mark.get('name')}"
    return f"has the name of {mark.get('name')}"


def plan(stored, target):
    ''' What to do to the collection
        Keyword arguments:
          stored: what the collection holds: {code: document}
          target: what it should hold, from wanted
        Returns:
          List of (code, name, action, change, words): action is "add" (the
          cost center is new to the collection; change is the document), or
          "change" or "retire" (change is {set: {...}, unset: [...]}); words
          say what happened
    '''
    todo = []
    for code in sorted(target):
        want, have = target[code], stored.get(code)
        if have is None:
            # "New" is new to the collection, which holds every cost center
            # at Janelia; whether it is offered for tagging is said apart.
            words = 'new' + ('' if want['active'] else '; inactive')
            if want.get('left_out'):
                words += f"; not offered for tagging: {left_out_words(want['left_out'])}"
            elif want['active']:
                words += '; offered for tagging'
            todo.append((code, want['name'], 'add', dict(want), words))
            continue
        fields, drop, words = {}, [], []
        if have.get('name') != want['name']:
            fields['name'] = want['name']
            words.append(f"renamed from \"{have.get('name')}\"")
        if bool(have.get('active')) != want['active'] or 'active' not in have:
            fields['active'] = want['active']
            words.append('now active' if want['active'] else 'now inactive')
        if (have.get('left_out') or None) != want.get('left_out'):
            if want.get('left_out'):
                fields['left_out'] = want['left_out']
                words.append("not offered for tagging: "
                             f"{left_out_words(want['left_out'])}")
            else:
                drop.append('left_out')
                words.append(f"no longer {left_out_words(have.get('left_out'))}")
        if fields or drop:
            todo.append((code, want['name'], 'change', {"set": fields, "unset": drop},
                         '; '.join(words)))
    for code in sorted(stored):
        if code not in target and stored[code].get('active'):
            todo.append((code, stored[code].get('name') or '', 'retire',
                         {"set": {"active": False}, "unset": []},
                         'no longer on the list; now inactive'))
    return todo


def offered(target):
    ''' The cost centers the Curate tab would offer
        Keyword arguments:
          target: from wanted
        Returns:
          List of codes
    '''
    return sorted(code for code, doc in target.items()
                  if doc['active'] and not doc.get('left_out'))


def old_names(in_use, target):
    ''' The cost center tags on DOIs that go by a name the cost center has lost

        A tag is its name: the DOI page, the tag page and every count go by
        it. A cost center renamed on the list is renamed in the collection,
        but the DOIs tagged before then keep the old name, apart from the
        ones tagged after. The tag carries the code, which is how they are
        found here. Nothing is changed: a curator removes the tag and adds it
        again.
        Keyword arguments:
          in_use: list of (code, name, DOIs) for the cost center tags on DOIs
          target: from wanted
        Returns:
          List of (code, the name now, the name on the DOIs, DOIs), by code
    '''
    return sorted((code, target[code]['name'], name, count) for code, name, count in in_use
                  if code in target and name != target[code]['name'])


# -----------------------------------------------------------------------------

def read_list():
    ''' The list of cost centers
        Keyword arguments:
          None
        Returns:
          {code: {organization, location, status, ...}}
    '''
    try:
        return JRC.simplenamespace_to_dict(JRC.get_config(CONFIG_NAME))
    except Exception as err:
        terminate_program(err)
    return {}


def read_database():
    ''' What the database holds that the rules need
        Keyword arguments:
          None
        Returns:
          (supervisory organization names, roster records with a group, the
           names of the organizations on the ignore list, the cost_center
           collection as {code: document}, the project map as (name, project)
           pairs)
    '''
    try:
        suporgs = [row['name'] for row in DB['dis'].suporg.find({}, {"name": 1})
                   if row.get('name')]
        # The same entries add_people_to_orcid.py and sync_suporg_to_mongo.py
        # pass over. An empty list is not a failure: nothing is ignored then.
        ignored = [row['key'] for row in DB['dis'].to_ignore.find({"type": "group"},
                                                                  {"key": 1})
                   if row.get('key')]
        rows = list(DB['dis'].orcid.find({"group": {"$exists": True, "$nin": [None, ""]}},
                                         {"given": 1, "family": 1, "group": 1}))
        stored = {row['code']: row for row in DB['dis'].cost_center.find({})
                  if row.get('code')}
        # Every row, the retired ones too: a retired name still becomes its
        # project's tag when the DOI sync meets it. An empty map is not a
        # failure: no cost center has a project's name then.
        projects = [(row.get('name'), row.get('project'))
                    for row in DB['dis'].project_map.find({}, {"name": 1, "project": 1})]
    except Exception as err:
        terminate_program(err)
    return suporgs, rows, ignored, stored, projects


def read_tags():
    ''' The cost center tags the DOIs carry
        Keyword arguments:
          None
        Returns:
          List of (code, name, DOIs)
    '''
    pipeline = [{"$match": {"jrc_tag.type": COST_CENTER_TYPE}},
                {"$unwind": "$jrc_tag"},
                {"$match": {"jrc_tag.type": COST_CENTER_TYPE}},
                {"$group": {"_id": {"code": "$jrc_tag.code.code", "name": "$jrc_tag.name"},
                            "count": {"$sum": 1}}}]
    try:
        return [(row['_id'].get('code') or '', row['_id'].get('name') or '', row['count'])
                for row in DB['dis'].dois.aggregate(pipeline)]
    except Exception as err:
        terminate_program(err)
    return []


def write_changes(todo):
    ''' Write the changes to the collection
        Keyword arguments:
          todo: from plan
        Returns:
          None
    '''
    coll = DB['dis'].cost_center
    now = datetime.now()
    try:
        coll.create_index("code", unique=True)
        for code, _, action, change, _ in todo:
            if action == 'add':
                coll.insert_one({**change, "updated": now})
            else:
                update = {"$set": {**change['set'], "updated": now}}
                if change['unset']:
                    update['$unset'] = {field: "" for field in change['unset']}
                coll.update_one({"code": code}, update)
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


def summary_rows():
    ''' The run's counts, for the console and the email
        Keyword arguments:
          None
        Returns:
          List of (label, value)
    '''
    return [("Cost centers on the list", f"{COUNT['listed']:,}"),
            (f"At {LOCATION}", f"{COUNT['janelia']:,}"),
            ("  Active", f"{COUNT['active']:,}"),
            ("  Active, a placeholder (TBD)", f"{COUNT['tbd']:,}"),
            ("  Active, with an ignored organization's name", f"{COUNT['ignored']:,}"),
            ("  Active, the cost center of a lab", f"{COUNT['lab']:,}"),
            ("  Active, with an organization's name", f"{COUNT['name']:,}"),
            ("  Active, with a project's name", f"{COUNT['project']:,}"),
            ("  Offered for tagging", f"{COUNT['offered']:,}"),
            ("New in the collection", f"{COUNT['add']:,}"),
            ("Changed", f"{COUNT['change']:,}"),
            ("No longer on the list", f"{COUNT['retire']:,}"),
            ("Entries written", f"{COUNT['written']:,}"),
            ("Cost center tags on DOIs", f"{COUNT['tags']:,}"),
            ("  Under a name since changed", f"{COUNT['old_name']:,}")]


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
    kpis = ''.join([
        JE.kpi_card(f"{COUNT['janelia']:,}", "Janelia cost centers", width='25%'),
        JE.kpi_card(f"{COUNT['active']:,}", "Active", width='25%'),
        JE.kpi_card(f"{COUNT['offered']:,}", "Offered for tagging", width='25%'),
        JE.kpi_card(f"{len(CHANGES):,}", "Changes", 'good' if CHANGES else 'neutral', '25%'),
    ])
    metrics = [[html.escape(label).replace('  ', '&nbsp;&nbsp;&nbsp;'), html.escape(value)]
               for label, value in summary_rows()]
    body = JE.body_row(JE.section_header("&#128202; Run Summary")
                       + html_table(["Measure", "Count"], metrics, ""))
    rows = [[html.escape(code), html.escape(name), html.escape(words)]
            for code, name, _, _, words in CHANGES[:EMAIL_ROWS]]
    more = len(CHANGES) - len(rows)
    if more > 0:
        rows.append(['', f"and {more:,} more", ''])
    body += JE.body_row(JE.section_header(f"&#9989; Changes ({len(CHANGES):,})")
                        + html_table(["Code", "Cost center", "What changed"], rows,
                                     "Nothing changed."))
    if OLD_NAMES:
        rows = [[html.escape(code), html.escape(now), html.escape(was), f"{count:,}"]
                for code, now, was, count in OLD_NAMES[:EMAIL_ROWS]]
        body += JE.body_row(JE.section_header("&#9888;&#65039; Tags under an old name "
                                              f"({len(OLD_NAMES):,})")
                            + html_table(["Code", "Name now", "Name on the DOIs", "DOIs"],
                                         rows, ""))
    msg = JE.render(os.path.basename(__file__), __version__, run_data,
                    mode_label, mode_tone, kpis, body)
    try:
        LOGGER.info(f"Sending email to {DIS['developer']}")
        JRC.send_email(msg, DIS['sender'], DIS['developer'], "Cost centers", mime='html')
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
    for code, name, _, _, words in CHANGES:
        print(f"{code:10} {name}: {words}")
    for code, now, was, count in OLD_NAMES:
        print(f"{code:10} {now}: {count:,} DOI{'' if count == 1 else 's'} tagged under "
              f"the old name \"{was}\"; remove the tag and add it again on the Curate tab")
    for label, value in summary_rows():
        print(f"{label + ':':48}{value}")
    if not ARG.WRITE:
        print("Dry run: nothing was written")
    if ARG.TEST or (ARG.WRITE and CHANGES):
        generate_email()


def sync_cost_centers():
    ''' Bring the cost_center collection in step with the list
        Keyword arguments:
          None
        Returns:
          None
    '''
    listed = read_list()
    COUNT['listed'] = len(listed)
    centers = janelia_centers(listed)
    suporgs, rows, ignored, stored, projects = read_database()
    heads = lab_heads(rows)
    if not centers or len(centers) < len(stored) * FEWEST:
        terminate_program(f"The list holds {len(centers):,} cost centers at {LOCATION} and "
                          f"the collection {len(stored):,}: the list looks damaged, so "
                          "nothing was written")
    if not suporgs or not heads:
        terminate_program("No supervisory organizations or no lab heads could be read, so "
                          "which cost centers to leave out cannot be decided; nothing was "
                          "written")
    target = wanted(centers, name_index(suporgs, heads, ignored, projects))
    COUNT['janelia'] = len(target)
    for doc in target.values():
        if doc['active']:
            COUNT['active'] += 1
            if doc.get('left_out'):
                COUNT[doc['left_out']['why']] += 1
    COUNT['offered'] = len(offered(target))
    todo = plan(stored, target)
    for entry in todo:
        COUNT[entry[2]] += 1
    CHANGES.extend(todo)
    in_use = read_tags()
    COUNT['tags'] = sum(count for _, _, count in in_use)
    OLD_NAMES.extend(old_names(in_use, target))
    COUNT['old_name'] = sum(count for _, _, _, count in OLD_NAMES)
    if ARG.WRITE:
        write_changes(todo)
    postprocessing()


# -----------------------------------------------------------------------------

if __name__ == '__main__':
    PARSER = argparse.ArgumentParser(
        description="Keep the cost_center collection in step with the list of cost centers")
    PARSER.add_argument('--manifold', dest='MANIFOLD', action='store',
                        default='prod', choices=['dev', 'prod'],
                        help='MongoDB manifold (dev, prod)')
    PARSER.add_argument('--test', dest='TEST', action='store_true',
                        default=False, help='Send email to developer')
    PARSER.add_argument('--write', dest='WRITE', action='store_true',
                        default=False, help='Write to database')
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
    sync_cost_centers()
    terminate_program()
