""" update_tags.py
    Update tags for selected DOIs
"""

__version__ = '9.2.0'

import argparse
import collections
from datetime import datetime, timedelta
import json
from operator import attrgetter
import os
import sys
from colorama import Fore, Back, Style
import inquirer
from inquirer.themes import BlueComposure
from tqdm import tqdm
import jrc_common.jrc_common as JRC
import doi_common.doi_common as DL
import jrc_email.jrc_email as JE

# pylint: disable=broad-exception-caught,logging-fstring-interpolation, logging-not-lazy, too-many-branches

# Parameters
ARG = DIS = LOGGER = None
# Database
DB = {}
PROJECT = {}
SUPORG = {}
MSG = []
# The type of a jrc_tag entry that is a cost center. Those are added and
# removed on the Curate tab of the web application (its COST_CENTER_TYPE), not
# here: this program tags by author, and no author has a cost center.
COST_CENTER_TYPE = 'cost_center'
# Counters
COUNT = collections.defaultdict(lambda: 0, {})

def terminate_program(msg=None):
    ''' Terminate the program gracefully
        Keyword arguments:
          msg: error message
        Returns:
          None
    '''
    if msg:
        if not isinstance(msg, str):
            msg = f"An exception of type {type(msg).__name__} occurred. Arguments:\n{msg.args}"
        LOGGER.critical(msg)
    sys.exit(-1 if msg else 0)


def initialize_program():
    ''' Intialize the program
        Keyword arguments:
          None
        Returns:
          None
    '''
    # Database
    try:
        dbconfig = JRC.get_config("databases")
    except Exception as err:
        terminate_program(err)
    dbs = ['dis']
    for source in dbs:
        dbo = attrgetter(f"{source}.{ARG.MANIFOLD}.write")(dbconfig)
        LOGGER.info("Connecting to %s %s on %s as %s", dbo.name, ARG.MANIFOLD, dbo.host, dbo.user)
        try:
            DB[source] = JRC.connect_database(dbo)
        except Exception as err:
            terminate_program(err)
    try:
        rows = DB['dis'].project_map.find({})
    except Exception as err:
        terminate_program(err)
    for row in rows:
        PROJECT[row['name']] = row['project']
    try:
        orgs = DL.get_supervisory_orgs(coll=DB['dis'].suporg)
    except Exception as err:
        terminate_program(err)
    for key, val in orgs.items():
        SUPORG[key] = val


def get_dois():
    ''' Get a list of DOIs to process. This will be one of four things:
        - a single DOI from ARG.DOI
        - a list of DOIs from ARG.FILE
        Keyword arguments:
          None
        Returns:
          List of DOIs
    '''
    if ARG.DOI:
        return [ARG.DOI]
    if ARG.FILE:
        try:
            dois = []
            linenum = 0
            with open(ARG.FILE.name, 'r', encoding='utf-8') as file:
                for line in file:
                    linenum += 1
                    dois.append(line.strip())
            return dois
        except UnicodeDecodeError as err:
            terminate_program(f"Error reading file {ARG.FILE.name} line ({linenum}): {err}")
        except Exception as err:
            terminate_program(err)
    week_ago = (datetime.today() - timedelta(days=ARG.DAYS))
    payload = {"jrc_inserted": {"$gte": week_ago}, "jrc_obtained_from": ARG.SOURCE}
    if ARG.AUTO:
        payload["jrc_newsletter"] = {"$exists": False}
    try:
        cnt = DB['dis'].dois.count_documents(payload)
        rows = DB['dis'].dois.find(payload).sort([("jrc_inserted", -1),
                                                  ("jrc_publishing_date", -1)])
    except Exception as err:
        terminate_program(err)
    LOGGER.info(f"Found {cnt} DOIs from the last {ARG.DAYS} day{'' if ARG.DAYS == 1 else 's'}" \
                + f" from {ARG.SOURCE}")
    dois = []
    for row in rows:
        dois.append(row['doi'])
    return dois

CURRENT_AFFILIATIONS = {}

def get_current_affiliations(auth):
    """ Get the current affiliations for an author
        Keyword arguments:
          auth: author record
        Returns:
          list of current affiliations
    """
    eid = auth.get('employeeId')
    if not eid:
        return []
    if eid in CURRENT_AFFILIATIONS:
        return CURRENT_AFFILIATIONS[eid]
    try:
        person = JRC.call_people_by_id(eid)
    except Exception as err:
        # A People-service hiccup must not abort the whole tagging run. Degrade to
        # "no current affiliations" for this author (so only Lab tags auto-apply),
        # and don't cache the failure so a later author can still succeed if the
        # service recovers.
        LOGGER.warning(f"Could not fetch People record for {eid}: {err}")
        return []
    if not person:
        return []
    # affiliations may be absent OR present-but-null; guard so .append below is safe.
    affiliations = person.get('affiliations') or []
    for team in person.get('managedTeams') or []:
        name = team.get('supOrgName')
        if name and name not in affiliations:
            affiliations.append(name)
    CURRENT_AFFILIATIONS[eid] = affiliations
    return affiliations


def append_tags(auth, janelians, atags):
    """ Update "janelians" and "atags" lists
        Keyword arguments:
          auth: author record
          janelians: list of Janelia author names
          atags: list of tags
        Returns:
          None
    """
    if auth['janelian']:
        janelians.append(f"{auth['given']} {auth['family']}")
    if 'group' in auth:
        if auth['group'] not in atags:
            atags.append(auth['group'])
    if 'managedTeams' in auth:
        for tag in auth['managedTeams']:
            if tag.get('supOrgSubType') != 'Lab' and tag.get('supOrgName') not in atags:
                atags.append(tag.get('supOrgName'))
    current_affiliations = []
    if ARG.AUTO:
        current_affiliations = get_current_affiliations(auth)
    for tag in auth.get('tags', []):
        if tag in atags:
            continue
        if ARG.AUTO:
            # An affiliation tag auto-applies only if it is a current, active
            # supervisory organization. A Lab is NOT applied from an author's
            # affiliation list - a lab is tagged only when an author's own group
            # is that lab (added above via auth['group']).
            if tag in current_affiliations and is_active_suporg(tag):
                atags.append(tag)
        elif tag in DIS['default_tags']:
            atags.append(tag)
    if 'name' in auth:
        if auth['name'] not in PROJECT:
            LOGGER.warning(f"Project {auth['name']} is not defined")
        elif PROJECT[auth['name']] and PROJECT[auth['name']] not in atags:
            atags.append(PROJECT[auth['name']])


def get_tags(authors):
    """ Get tags from a list of authors
        Keyword arguments:
          authors: list of detailed authors
        Returns:
          tags: list of tags
          janelians: list of Janelia author names
          tagauth: dict of authors by tag
    """
    tags = []
    janelians = []
    tagauth = {}
    for auth in authors:
        atags = []
        append_tags(auth, janelians, atags)
        if ARG.AUTO and not atags:
            continue
        for tag in atags:
            if tag == 'Group Leader/Lab Head':
                continue
            if tag not in tags:
                tags.append(tag)
            if tag not in tagauth:
                tagauth[tag] = []
            if 'family' in auth and auth['family'] not in tagauth[tag]:
                tagauth[tag].append(auth['family'])
                tagauth[tag].sort()
    return tags, janelians, tagauth


def get_tag_choices(tags, tagauth, rec):
    """ Get tag choices for checklist prompt
        Keyword arguments:
          tags: list of tags
          tagauth: dict of authors by tag
          rec: DOI record
        Returns:
          tagd: dict of tags by tag name
          current: list of current tags
    """
    tags.sort()
    tagd = {}
    current = []
    tagnames = []
    if 'jrc_tag' in rec:
        tagnames = [etag['name'] for etag in rec['jrc_tag']]
    for tag in tags:
        alert = ""
        if tag not in SUPORG:
            if ARG.AUTO:
                # A Lab tag always applies, even without a suporg record
                if not tag.endswith(' Lab'):
                    continue
            else:
                alert = f" {Fore.RED}{Back.BLACK}(not a supervisory organization){Style.RESET_ALL}"
        newtag = f"{tag} ({', '.join(tagauth[tag])}) {alert}"
        if tag in tagnames:
            current.append(newtag)
        tagd[newtag] = tag
    return tagd, current


def get_suporg_code(name):
    ''' Get the code for a supervisory organization
        Keyword arguments:
          name: name of the organization
        Returns:
          Code for the organization
    '''
    if name in SUPORG:
        return SUPORG[name]
    return None


def is_active_suporg(name):
    ''' Determine if a name is an active supervisory organization
        Keyword arguments:
          name: name of the organization
        Returns:
          True if name is in the suporg collection and marked active
    '''
    return bool(SUPORG.get(name, {}).get('active'))


def add_non_author_tags(payload):
    """ Add suporg tags to a DOI's payload
        Keyword arguments:
          payload: DOI payload
        Returns:
          None
    """
    orgs = DL.get_supervisory_orgs(coll=DB['dis'].suporg)
    if 'jrc_tag' in payload:
        tags = [tag['name'] for tag in payload['jrc_tag']]
        for tag in tags:
            if tag in orgs:
                del orgs[tag]
    quest = [(inquirer.Checkbox('checklist', carousel=True,
                                message='Select additional tags',
                                choices=sorted(orgs.keys())))]
    try:
        ans = inquirer.prompt(quest, theme=BlueComposure())
    except KeyboardInterrupt:
        terminate_program("User cancelled program")
    tags = []
    for tag in ans['checklist']:
        code = orgs[tag]
        tagtype = 'suporg'
        tags.append({"name": tag, "code": code, "type": tagtype})
    if not tags:
        return
    if 'jrc_tag' not in payload:
        payload['jrc_tag'] = []
    payload['jrc_tag'].extend(tags)


def process_tags(ans, tagd):
    """ Process the tags from the prompt
        Keyword arguments:
          ans: prompt answers
          tagd: dict of tags by tag name
        Returns:
          payload: DOI payload
    """
    payload = {}
    if 'checklist' in ans:
        tags = []
        for tag in ans['checklist']:
            code = get_suporg_code(tagd[tag])
            tagtype = 'suporg' if code else 'affiliation'
            tags.append({"name": tagd[tag], "code": code, "type": tagtype})
        if tags:
            payload["jrc_tag"] = tags
    # Additional tags
    if 'additional' in ans and ans['additional'] == 'Yes':
        add_non_author_tags(payload)
    return payload


def keep_cost_centers(rec, payload):
    """ Carry a DOI's cost center tags into the tag list about to be written

        This program replaces the whole jrc_tag list with the tags chosen for
        the DOI's authors, each built from its name: a supervisory
        organization's code when the name is one, else type "affiliation"
        with no code. A cost center tag is neither. It was put on the DOI by a
        curator, cannot be chosen here, and built from its name it would lose
        its code and its type - so it is kept exactly as stored, whatever was
        chosen. A chosen tag of the same name gives way to it: tags go by
        name, and the name is on the DOI already.
        Keyword arguments:
          rec: DOI record
          payload: DOI payload; its jrc_tag list is changed in place
        Returns:
          None
    """
    kept = [tag for tag in rec.get('jrc_tag') or []
            if isinstance(tag, dict) and tag.get('type') == COST_CENTER_TYPE]
    if not kept or 'jrc_tag' not in payload:
        return
    names = {tag.get('name') for tag in kept}
    payload['jrc_tag'] = [tag for tag in payload['jrc_tag'] if tag['name'] not in names] + kept


def tag_single_doi(rec, jrc_term):
    """ Tag a single DOI
        Keyword arguments:
          rec: DOI record
          jrc_term: field to update ("jrc_tag" or "jrc_acknowledge")
        Returns:
          None
    """
    new_tag = []
    if jrc_term in rec:
        for tag in rec[jrc_term]:
            if ARG.ACKNOWLEDGE and ARG.ACKNOWLEDGE == tag['name']:
                LOGGER.warning(f"Acknowledgement {ARG.ACKNOWLEDGE} " \
                               + f"already exists for DOI {rec['doi']}")
                return
            if ARG.TAG and ARG.TAG == tag['name']:
                LOGGER.warning(f"Tag {ARG.TAG} already exists for DOI {rec['doi']}")
                return
            new_tag.append(tag)
    if ARG.ACKNOWLEDGE:
        code = get_suporg_code(ARG.ACKNOWLEDGE)
        tagtype = 'suporg' if code else 'acknowledgement'
        new_tag.append({"name": ARG.ACKNOWLEDGE, "code": code, "type": tagtype})
    else:
        code = get_suporg_code(ARG.TAG)
        tagtype = 'suporg' if code else 'affiliation'
        new_tag.append({"name": ARG.TAG, "code": code, "type": tagtype})
    if ARG.WRITE:
        coll = DB['dis'].dois
        result = coll.update_one({"doi": rec['doi']}, {"$set": {jrc_term: new_tag}})
        if hasattr(result, 'matched_count') and result.matched_count:
            COUNT['updated'] += 1
            if jrc_term == 'jrc_tag':
                COUNT['tags_added'] += 1
    else:
        if ARG.VERBOSE:
            print(f"{rec['doi']}\n{json.dumps(new_tag, indent=2)}")
        COUNT['updated'] += 1
        if jrc_term == 'jrc_tag':
            COUNT['tags_added'] += 1


def update_single_doi(rec):
    """ Update tags for a single DOI
        Keyword arguments:
          rec: DOI record
        Returns:
          None
    """
    authors = DL.get_author_details(rec, DB['dis'].orcid)
    tags, janelians, tagauth = get_tags(authors)
    if not tags:
        LOGGER.warning(f"No tags for DOI {rec['doi']}")
    tagd, current = get_tag_choices(tags, tagauth, rec)
    today = datetime.today().strftime('%Y-%m-%d')
    if ARG.AUTO:
        if not tagd:
            return
        ans = {}
        if tagd:
            ans = {'checklist': []}
        for key in tagd:
            ans['checklist'].append(key)
        ans['newsletter'] = 'No'
    else:
        print(f"DOI: {rec['doi']}")
        print(f"{DL.get_title(rec)}")
        print('Janelia authors:', ', '.join(janelians))
        if 'jrc_newsletter' in rec and rec['jrc_newsletter']:
            print(f"{Fore.LIGHTYELLOW_EX}{Back.BLACK}DOI has newsletter date of " \
                  + f"{rec['jrc_newsletter']}{Style.RESET_ALL}")
        quest = []
        try:
            if tagd:
                quest.append(inquirer.Checkbox('checklist', carousel=True,
                                               message='Select tags',
                                               choices=tagd, default=current))
            quest.append(inquirer.List('additional',
                                       message="Would you like to add any additional tags?",
                                       choices=['Yes', 'No'], default='No'))
            quest.append(inquirer.List('newsletter',
                                       message=f"Set jrc_newsletter to {today}",
                                       choices=['Yes', 'No']))
            ans = inquirer.prompt(quest, theme=BlueComposure())
        except KeyboardInterrupt:
            terminate_program("User cancelled program")
        if not ans:
            return
    if ARG.AUTO and rec.get('jrc_tag'):
        for tag in rec.get('jrc_tag', []):
            if f"{tag['name']}" not in tagd.values():
                ans['checklist'].append(f"{tag['name']} ")
                tagd[f"{tag['name']} "] = tag['name']
    payload = process_tags(ans, tagd)
    keep_cost_centers(rec, payload)
    # Newsletter
    if ans.get('newsletter') == 'Yes':
        payload['jrc_newsletter'] = today
    COUNT['selected'] += 1
    if not payload:
        return
    # Tally tags newly added to this DOI (present in the new jrc_tag list but not
    # already on the record); for --auto, note the new ones in the email line too.
    added = []
    if 'jrc_tag' in payload:
        existing_names = {etag['name'] for etag in rec.get('jrc_tag', [])}
        added = [tag['name'] for tag in payload['jrc_tag']
                 if tag['name'] not in existing_names]
    COUNT['tags_added'] += len(added)
    if ARG.AUTO and added:
        MSG.append((rec['doi'], ", ".join(added)))
    if ARG.WRITE:
        coll = DB['dis'].dois
        #if not tags:
        #   result = coll.update_one({"doi": rec['doi']}, {"$unset": {"jrc_tag":1}})
        result = coll.update_one({"doi": rec['doi']}, {"$set": payload})
        if hasattr(result, 'matched_count') and result.matched_count:
            COUNT['updated'] += 1
    else:
        if ARG.VERBOSE:
            print(f"*************** {rec['doi']} ***************\n{json.dumps(payload, indent=2)}")
        COUNT['updated'] += 1


def send_email():
    ''' Send the HTML run-summary email in the jrc_email house style: a header
        banner, a KPI stat-tile row, and a card listing each auto-tagged DOI with
        the tag(s) that were added to it. Recipient is the developer for --test,
        the receivers list otherwise.
        Keyword arguments:
          None
        Returns:
          None
    '''
    run_data = JRC.get_run_data(__file__, __version__).strip()
    mode_label = 'TEST' if ARG.TEST else 'LIVE'
    mode_tone = 'warn' if ARG.TEST else 'good'
    kpis = ''.join([
        JE.kpi_card(f"{COUNT['specified']:,}", "DOIs read", width='25%'),
        JE.kpi_card(f"{COUNT['selected']:,}", "Selected", width='25%'),
        JE.kpi_card(f"{COUNT['updated']:,}", "Updated", 'good', '25%'),
        JE.kpi_card(f"{COUNT['tags_added']:,}", "New tags", 'good', '25%'),
    ])
    body = ""
    if MSG:
        body = JE.body_row(
            JE.section_header(f"&#127991; Tags added ({COUNT['tags_added']:,})")
            + JE.doi_card("Auto-tagged DOIs", MSG, 'good', second_header='Tag(s) added'))
    msg = JE.render(os.path.basename(__file__), __version__, run_data,
                    mode_label, mode_tone, kpis, body)
    email = DIS['developer'] if ARG.TEST else DIS['receivers']
    JRC.send_email(msg, DIS['sender'], email, "Automatically tagged DOIs", mime='html')


def update_tags():
    """ Update tags for specified DOIs
        Keyword arguments:
          None
        Returns:
          None
    """
    LOGGER.info(f"Started run (version {__version__})")
    dois = get_dois()
    if not dois:
        terminate_program("No DOIs were found")
    coll = DB['dis'].dois
    for odoi in tqdm(dois):
        COUNT['specified'] += 1
        doi = odoi.lower().strip()
        try:
            rec = coll.find_one({"doi": doi})
        except Exception as err:
            terminate_program(err)
        if not rec:
            LOGGER.warning(f"DOI {doi} not found")
            COUNT['notfound'] += 1
            continue
        if ARG.TAG or ARG.ACKNOWLEDGE:
            tag_single_doi(rec, 'jrc_acknowledge' if ARG.ACKNOWLEDGE else 'jrc_tag')
        else:
            update_single_doi(rec)
    print(f"DOIs specified:           {COUNT['specified']}")
    if not ARG.AUTO:
        print(f"DOIs not found:           {COUNT['notfound']}")
    print(f"DOIs selected for update: {COUNT['selected']}")
    print(f"DOIs updated:             {COUNT['updated']}")
    print(f"New tags added:           {COUNT['tags_added']}")
    if ARG.AUTO and COUNT['updated'] and (ARG.TEST or ARG.WRITE):
        send_email()
    if not ARG.WRITE and not ARG.AUTO:
        LOGGER.warning("Dry run successful, no updates were made")

# -----------------------------------------------------------------------------

if __name__ == '__main__':
    PARSER = argparse.ArgumentParser(description="Update tags")
    PARSER.add_argument('--doi', dest='DOI', action='store',
                        help='Single DOI to process')
    PARSER.add_argument('--file', dest='FILE', action='store',
                        type=argparse.FileType("r", encoding="ascii"),
                        help='File of DOIs to process')
    MEG = PARSER.add_mutually_exclusive_group()
    MEG.add_argument('--tag', dest='TAG', action='store',
                     help='Tag to apply to all specified DOIs')
    MEG.add_argument('--acknowledge', dest='ACKNOWLEDGE', action='store',
                     help='Acknowledgement to apply to all specified DOIs')
    PARSER.add_argument('--days', dest='DAYS', action='store', type=int,
                        default=7, help='Number of days to go back for DOIs')
    PARSER.add_argument('--source', dest='SOURCE', action='store',
                        default='crossref', choices=['crossref', 'datacite'],
                        help='Source of DOIs (crossref or datacite)')
    PARSER.add_argument('--manifold', dest='MANIFOLD', action='store',
                        default='prod', choices=['dev', 'prod'],
                        help='MongoDB manifold (dev, prod)')
    PARSER.add_argument('--auto', dest='AUTO', action='store_true',
                        default=False, help='Auto assign tags')
    PARSER.add_argument('--test', dest='TEST', action='store_true',
                        default=False, help='Flag, Send email to developer only')
    PARSER.add_argument('--write', dest='WRITE', action='store_true',
                        default=False, help='Write to database/config system')
    PARSER.add_argument('--verbose', dest='VERBOSE', action='store_true',
                        default=False, help='Flag, Chatty')
    PARSER.add_argument('--debug', dest='DEBUG', action='store_true',
                        default=False, help='Flag, Very chatty')
    ARG = PARSER.parse_args()
    LOGGER = JRC.setup_logging(ARG)
    if ARG.TAG and not ARG.FILE:
        terminate_program("The --tag parm only works with --file")
    if ARG.ACKNOWLEDGE and not ARG.FILE:
        terminate_program("The --acknowledge parm only works with --file")
    initialize_program()
    DIS = JRC.simplenamespace_to_dict(JRC.get_config("dis"))
    ARG.SOURCE = 'Crossref' if ARG.SOURCE.lower() == 'crossref' else 'DataCite'
    update_tags()
    terminate_program()
