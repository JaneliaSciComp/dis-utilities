# dis-utilities:sync

## Programs for automated synchronization of dis database from external sources

| Name                       | Description                                            | Run frequency          |
| -------------------------- | ------------------------------------------------------ | ---------------------- |
| add_people_to_orcid.py | Sync new entries in the People system to the orcid table | |
| backfill_funders.py | Populate *jrc_funder*/*jrc_funder_ids* on DOI records loaded before funders were parsed | One-off; see [Funders](#funders) |
| email_authors.py | Email information on newly-curated DOIs to authors | [Every Monday morning](https://jenkins.int.janelia.org/view/DIS/job/DIS-sync-dis-email_authors/)
| email_orcids.py | Email Janelians that don't have an ORCID to encourage them to get one | |
| find_unloaded_relations.py | Find referenced DOIs that are not in the database, skipping those on the ignore list or held in *external_dois* | [Immediately following a scheduled run of *update_dois.py*](https://jenkins.int.janelia.org/view/DIS/job/DIS-sync-find_unloaded/) |
| group_search.py | Find resources authored by group (lab) heads | |
| pull_arxiv.py  | Produce a list of aRxiv DOIs eligible for insertion | [Every morning](https://jenkins.int.janelia.org/view/DIS/job/DIS-sync-pull_arxiv/) |
| pull_bioRxiv.py| Produce a list of bioRxiv DOIs eligible for insertion | [Every morning](https://jenkins.int.janelia.org/view/DIS/job/DIS-sync-pull_bioarxiv/) |
| pull_figshare.py | Produce a list of figshare DOIs eligible for insertion | [Every morning](https://jenkins.int.janelia.org/view/DIS/job/DIS-sync-pull_figshare/) |
| pull_oa.py | Produce a list of OA.Works DOIs eligible for insertion | [Every morning](https://jenkins.int.janelia.org/view/DIS/job/DIS-sync-pull_oa/) |
| pull_protocolsio.py| Produce a list of protocols.io DOIs eligible for insertion | [Every morning](https://jenkins.int.janelia.org/view/DIS/job/DIS-sync-pull_protocolsio/) |
| sync_cost_centers.py | Keep the cost_center table in step with the list of cost centers on the Configuration system, for tagging DOIs; see [Cost centers](#cost-centers) | |
| sync_github_accounts.py | Find the GitHub accounts of people in the orcid table and store them there; see [GitHub accounts](#github-accounts) | |
| sync_orcid_profiles.py | Copy the Scopus, Google Scholar and ResearchGate profiles people list on their ORCID record to the orcid table; see [Profiles listed on ORCID records](#profiles-listed-on-orcid-records) | |
| sync_pmid_to_dois.py | Add PubMed IDs to DOIs that don't have them | [Every morning](https://jenkins.int.janelia.org/view/DIS/job/DIS-sync-pmids/) |
| sync_suporg_to_org_group.py | Sync organization structures to the org_group table | |
| update_dois.py | Synchronize DOI information from Crossref/DataCite | [Every morning](https://jenkins.int.janelia.org/view/DIS/job/DIS-sync-dis-update_dois/) |
| update_janelians_from_people.py | Sync record updates in the People system to the orcid table | |
| update_orcid.py | Synchronize ORCID names and IDs | [Every morning](https://jenkins.int.janelia.org/view/DIS/job/DIS-sync-dis-update_orcid/) |
| update_preprints.py | Update preprint relations | [Immediately following a scheduled run of *update_dois.py*](https://jenkins.int.janelia.org/view/DIS/job/DIS-sync-dis-update_preprints/) |

Of the above programs, only *update_dois.py*, *update_orcid.py*, and *update_preprints.py* update the database directly. The "*pull*" programs and *find_unloaded_relations.py* pass information to *update_dois.py* via text files.

Those programs write their text file on every run, whatever flags are given, because the scheduled job that follows reads it. In them, `--test` and `--write` control only where the run-summary email goes: `--test` sends it to the developer, `--write` to the receivers list, and neither flag sends nothing at all. `find_unloaded_relations.py` writes *unloaded_relations.txt*, emptying it when there is nothing to load so that a previous run's list is never read a second time.

## Development setup

First, create a Python virtual environment:

    cd sync/bin
    python3 -m venv my_venv

Enter the virtual environment and install necessary libraries:

    source my_venv/bin/activate
    my_venv/bin/pip install -r requirements.txt

Programs can now be run in the virtual environment:

    my_venv/bin/python3 update_dois.py --verbose

## Making latest codebase available to Jenkins

Simply update the VERSION in update_gcr.sh then run it. This requires access to gcloud and
the "sandbox-220614" project space.


## Dependencies

1. The libraries specified in requirements.txt need to be installed.
2. The [Configuration system](https://github.com/JaneliaSciComp/configurator) must be accessible. The following configurations are used:
    - cost_centers
    - databases
    - dis
    - dois
    - em_dois
    - releases
    - rest_services
3. The following keys must be present in the run environment:
    - CONFIG_SERVER_URL: base URL for Configuration system
    - GITHUB_TOKEN: GitHub token, for *sync_github_accounts.py* (public data only, so it needs no scopes)
    - PEOPLE_API_KEY: API key for HHMI People system
    - PROTOCOLS_API_TOKEN: API key for protocols.io
4. The *config.ini* file must have the latest URL bases and suffixes for Crossref, DataCite, FigShare, and ORCID.

## ORCID

### Processing

Data from ORCID is synchronized to the orcid collection in the dis MongoDB database. Names from ORCID entries that have one of the following affiliations are eligible for inclusion:

- "Janelia Research Campus"
- "Janelia Farm Research Campus"
- Janelia identifier from Research Organization Registry (ROR)

Author names are also pulled from author records in the dois collection in the dis database. Author names must have an ORCID specified in the resource's author record, and an affiliation containing "Janelia". After a list of Janelia authors is populated, correlate each entry with the People database. If the author name is found, HHMI data (username, HHMI affiliations, etc.) will be added to the record. Also added will be:

- Group leadership (reserved for Janelia Group Leaders)
- Group membership (HHMI affiliations)
- Name combinations (with/without middle name, punctuation, and/or accents)

Processed records will be inserted/updated. Janelia employees from the orcid
collection are then backchecked against the HHMI People database. If the user
is no longer in the People database, their orcid record is then given alumni
status. Results of a typical run are below:
```
    Records read from MongoDB:dois: 753
    Records read from ORCID:        561
    ORCIDs inserted:                0
    ORCIDs updated:                 657
    ORCIDs set to alumni:           0
```

### GitHub accounts

*sync_github_accounts.py* finds the GitHub account of each person in the orcid collection and stores it on their record, where a person page reads it for the GitHub logo under "Also on". An account is tied to a person in one of three ways, strongest first:

| Source | What ties the account to the person |
| ------ | ----------------------------------- |
| orcid | Their public ORCID record links the GitHub profile |
| profile | They contributed to a GitHub repository that a work in the dois collection names, and their GitHub profile shows an ORCID iD the orcid collection holds: one connected in the GitHub profile settings ("Display your ORCID iD"), or added as a social link |
| repository | They contributed to such a repository, and their GitHub profile name matches exactly one of the people the repository's works credit (*jrc_author*) |

The record gains one field:
```
    "github": {"login": "octocat", "source": "orcid", "found": "2026-12-10"}
```
For the profile and repository sources it also holds the repository the account was found in.

The answer is worked out afresh on every run. An account that is no longer found is removed, but only when the route that found it ran to the end, so an outage at ORCID or GitHub removes nothing. Where the evidence points two ways (two accounts for one person, or one account for two people), nothing is stored and the case is reported. Only public repositories are read.

GitHub's API does not carry an ORCID iD connected in the profile settings, so the program reads it from the profile page on github.com. It does so without the token, one page every 2.5 seconds, and only for a contributor whose profile name matches somebody in the orcid collection and whose social links show no iD. If github.com stops serving pages, the page reads end for that run and nothing found that way is removed.

A fourth source, manual, is never written or changed by the program. Set it by hand in the orcid collection to pin an account, or to keep one off a person's page:
```
    "github": {"login": "octocat", "source": "manual"}
    "github": {"login": "", "source": "manual"}
```
This is also how somebody reported with two accounts is settled: once one of them is set by hand, the program stops reporting the person as undecided.

Nothing is written without `--write`. A summary email goes to the developer with `--test`, or with `--write` when something changed. A run makes about 1,000 requests to ORCID and 1,400 to GitHub's API, reads about 90 GitHub profile pages, and takes about ten minutes.

### Profiles listed on ORCID records

*sync_orcid_profiles.py* copies three kinds of profile from each person's public ORCID record to their record in the orcid collection, where a person page reads them for the logos under "Also on":

| Site | Where it is on the ORCID record | What is kept |
| ---- | ------------------------------- | ------------ |
| Scopus | Other IDs: a Scopus Author ID, which Scopus writes to the ORCID record itself once the person has signed in to both | The author ID |
| Google Scholar | Websites & social links: a link to a profile (scholar.google.com/citations?user=...) | The user in the link |
| ResearchGate | Websites & social links: a link to a profile (researchgate.net/profile/...) | The profile name in the link |

The record gains one field, holding identifiers only and never a link as it was typed:
```
    "profiles": {"scopus": ["2000000002"], "google_scholar": ["abcDEF123_-x"], "researchgate": ["Jane-Doe-3"]}
```
A site the person does not list has no key, and somebody who lists none has no profiles field. Where a person lists more than one profile on a site (Scopus sometimes splits an author across two IDs), all are kept and the person page links the first.

None of the three sites is asked anything: Google Scholar and ResearchGate have no API and bar reading their pages by program. The ORCID record is the person's own statement that the profile is theirs, and it is the only evidence used. A link to one of the sites that is not a profile (a search, a paper, a lab's page) is counted in the summary and not stored.

Only what the ORCID record shows to everyone is read. Each entry on an ORCID record has its own visibility, and an identifier or link set to "Trusted parties" or "Only me" is not in the public record: its owner sees it when signed in, and this program does not. To have such a profile picked up, the person sets that entry's visibility to "Everyone".

The ORCID record is the source, so there is no setting by hand: a profile that is no longer on the ORCID record is removed from the orcid collection on the next run, and to add or correct one a person edits their ORCID record. A record that ORCID could not be asked about is left as it is, so an outage removes nothing.

Nothing is written without `--write`. A summary email goes to the developer with `--test`, or with `--write` when something changed. A run makes about 1,000 requests to ORCID and takes about a minute and a half. It needs no token.

## Cost centers

*sync_cost_centers.py* keeps the cost_center collection in step with the *cost_centers* configuration, which is where the current list of cost centers always is. The "Cost centers" section of the Curate tab on a DOI page reads the collection to offer cost centers for tagging; the web application never asks the Configuration system itself.

A cost center a curator adds there is a tag like any other: an entry in *jrc_tag* under the cost center's name, shown on the DOI's Author tags tab, on its own tag page and in the tag counts. It has the three keys every entry has, with the type "cost_center" and the cost center's code where a supervisory organization's would be:
```
    {"name": "Shared Instrument Fund", "code": {"code": "CC10010", "active": true}, "type": "cost_center"}
```
Only the Curate tab adds or removes one. The programs that write a DOI's whole tag list (*update_tags.py*, *convert_tag_codes.py*) carry such an entry over as it is.

**Who sees the code.** A cost center's name is shown to everyone, like any tag's. Its code is shown to curators and administrators only. For every other reader of the web application, signed in or not, the code is left off the tag's page, the Processing tab and the Tag metrics page (whose "Cost centers" tab lists the cost centers on DOIs), and is null in API answers; a filter a caller writes for */doi/custom* or */doiui/custom* that asks about a tag's code passes over cost centers, and one that cannot be answered that way (a negation, a position in the list, `$where`) is refused. The same readers are the only ones shown a person's cost center code on a People record (*/peoplerec*), as a page or as JSON; the cost center's name is there for everyone. A program that reads *jrc_tag* straight from the database gets the codes: anything it shows or sends to people who are not curators should give a cost center's name and not its code.

Only cost centers at Janelia Research Campus are kept, the inactive ones included, so that a cost center on an old DOI still has a name after it is closed. An entry looks like this:
```
    {"code": "CC10010", "name": "Shared Instrument Fund", "active": true, "updated": ...}
    {"code": "CC10020", "name": "Jane Doe", "active": true,
     "left_out": {"why": "lab", "name": "Jane Doe Lab"}, "updated": ...}
```
The code is the key: names change, and the program follows them. `left_out` marks a cost center that a DOI should not be tagged with, and says why:

| why | The cost center... | Example |
| --- | ------------------ | ------- |
| tbd | is a placeholder, for labs or people who are not named yet: its name has the word "TBD" | "TBD Labs_Biology" |
| ignored | has the name of an organization on the ignore list (*to_ignore*, type "group"), whose people *add_people_to_orcid.py* does not take into the orcid collection | "Campus Guests" |
| name | has the name of a supervisory organization | "Fly Light" and FlyLight |
| lab | is named for the person who heads a lab: its name, less a trailing " - Janelia" or a note in parentheses, is either the lab's name without "Lab" or a name the orcid collection holds for a person whose group is a lab | "Jane Doe - Janelia" and Jane Doe Lab |
| project | has a name the project map (*project_map*) holds: a project's own, or another name for it | "Widget Atlas" and the project Widget Atlas Team |

The tests are made in that order, and names are compared without case, spaces or punctuation throughout. `name` in `left_out` is the organization or project, for all but "tbd". For "name", "lab" and "project" it is a supervisory organization or a project, which is a tag in *jrc_tag* already and says what the cost center would; it leaves the cost center out whether or not the organization is still active or the project still in use. A tag goes by its name, so two things with one name would be one tag. An organization may be on the ignore list and a supervisory organization we hold as well: "ignored" is said first, so that a curator is not pointed to a tag for it. A cost center that names a person with a title ("Project Team Fellow - Jane Doe") or a person who heads no lab is not left out. The Curate tab offers the cost centers that are active and not left out.

Unlike *sync_suporg_to_mongo.py*, which only adds, this program also applies a change of name or status. A cost center that is no longer on the list is made inactive and never deleted. The program never writes to a DOI. It does read the DOIs' cost center tags, because a tag keeps the name the cost center had when it was added: when a cost center is renamed, the run reports how many DOIs still carry the old name, found by the code in the tag, so that a curator can remove the tag and add it again. The run stops without writing when the list comes back with fewer than half the cost centers the collection holds, or when the supervisory organizations or the lab heads cannot be read. An empty ignore list or project map does not stop it.

Nothing is written without `--write`; a run without it connects with the read-only database account. A summary email goes to the developer with `--test`, or with `--write` when something changed. A run makes one request to the Configuration system and takes a few seconds.

The run lists each change, and says for a new cost center whether it is offered:
```
    CC10010    Shared Instrument Fund: new; offered for tagging
    CC10020    Jane Doe: new; not offered for tagging: the cost center of Jane Doe Lab
    CC10010    Shared Instrumentation: renamed from "Shared Instrument Fund"
    CC10010    Shared Instrumentation: 3 DOIs tagged under the old name "Shared Instrument Fund"; remove the tag and add it again on the Curate tab
```
"New" means new to the collection, which holds every cost center at Janelia. Results of a typical run:
```
    Cost centers on the list:                       1,335
    At Janelia Research Campus:                     420
      Active:                                       253
      Active, a placeholder (TBD):                  9
      Active, with an ignored organization's name:  5
      Active, the cost center of a lab:             51
      Active, with an organization's name:          33
      Active, with a project's name:                1
      Offered for tagging:                          154
    New in the collection:                          0
    Changed:                                        0
    No longer on the list:                          0
    Entries written:                                0
    Cost center tags on DOIs:                       0
      Under a name since changed:                   0
```

## DOIs

### Crossref/DataCite processing 
DOIs are synchronized from Crossref and DataCite to the dois collection in the
dis MongoDB database. DOIs are also drawn from the following sources (in the
event than an update is needed):
- FLYF2 database
- ALPS releases
- EM datasets
- MongoDB dois collection
As noted above, DOIs are also from from Crossref and DataCite:
- Crossref: DOIs where at least one author has an affiliation containing "Janelia"
- DataCite: DOIs where at least one author has an affiliation containing "Janeli
a", and DOIs starting with 10.25378
New DOIs are inserted, and DOIs that have been updated (according to the
record from Crossref or DataCite) after the stored update date (in the dois
collection) are reprocessed. Results of a typical run are below:
```
    DOIs fetched from Crossref:      1,278
    DOIs fetched from DataCite:      3,231
    DOIs specified:                  6,725
    DOIs found in Crossref:          3,416
    DOIs found in DataCite:          3,282
    DOIs with no author:             0
    DOIs not found:                  0
    Duplicate DOIs:                  29
    DOIs not needing updates:        6,693
    DOIs inserted:                   3
    DOIs updated:                    2
    Elapsed time: 0:05:51.688400
    DOI calls to Crossref: 2,140
    DOI calls to DataCite: 51
```
Any newly-inserted DOIs are emailed to DIS staff.

### FlyCore processing 
A list of DOIs is retrieved from the FLYF2 database using the
[FlyCore responder](https://informatics-prod.int.janelia.org/cgi-bin/flycore_responder.cgi?request=doilist).
These are then added to the doi_data table in the FlyBoy database. Results of
a typical run are below:
```
    DOIs specified:                  110
    DOIs found in Crossref:          105
    DOIs found in DataCite:          1
    DOIs with no author:             0
    DOIs not found:                  4
    Duplicate DOIs:                  0
    DOIs not needing updates:        106
    DOIs found in FlyBoy:            105
    DOIs inserted/updated in FlyBoy: 0
    DOIs deleted from FlyBoy:        0
    DOIs inserted:                   0
    DOIs updated:                    0
    Elapsed time: 0:00:21.078572
    DOI calls to Crossref: 105
    DOI calls to DataCite: 1
```

### arXiv
Potentially relevant DOIs are found in the arXiv repository:
- At least one author has an affiliation containing "Janelia" or an ORCID in the orcid collection
New DOIs are inserted. Results of a typical run are below:
```
    DOIs read from arXiv:            10
    DOIs already in database:        4
    DOIs in DataCite (asserted):     0
    DOIs not in DataCite:            0
    DOIs with no Janelian authors:   5
    DOIs ready for processing:       0
    DOIs requiring review:           1
```
Any newly-inserted DOIs are emailed to DIS staff.

### bioRxiv
Potentially relevant DOIs are found in the bioRxiv repository:
- At least one author has an affiliation containing "Janelia" or an ORCID in the orcid collection
New DOIs are inserted. Results of a typical run are below:
```
    DOIs read from bioRxiv:          1,189
    DOIs already in database:        1
    DOIs not in Crossref (asserted): 0
    DOIs not in Crossref:            0
    DOIs with no Janelian authors:   1,037
    DOIs ready for processing:       0
    DOIs requiring review:           4
```
Any newly-inserted DOIs are emailed to DIS staff.

### figshare
Relevant DOIs are found in the figshare repository:
- Institution = 295
New DOIs are inserted. Results of a typical run are below:
```
    DOIs read from figshare:   1,563
    Janelia DOIs:              1,547
    DOIs already in database:  1,563
    DOIs ready for processing: 0
```
Any newly-inserted DOIs are emailed to DIS staff.

### OA.Works
DOIs are found in the OA.Works repository. **All** DOIs from this repository are relevant. There will be some without current 
Janelia authors; these are alumni.
New DOIs are inserted. Results of a typical run are below:
```
    DOIs read from OA:               2,470
    DOIs already in database:        2,277
    DOIs not in Crossref (asserted): 0
    DOIs not in Crossref:            0
    DOIs with no Janelian authors:   193
    DOIs ready for processing:       193
```
Any newly-inserted DOIs are emailed to DIS staff.

### protocols.io
Potentially relevant DOIs are found in the arXiv repository:
- At least one author has an affiliation containing "Janelia" or an ORCID in the orcid collection
New DOIs are inserted. Results of a typical run are below:
```
    DOIs read from protocols.io:     44
    DOIs already in database:        27
    DOIs not in Crossref:            0
    DOIs with no Janelian authors:   3
    DOIs with alumni authors:        11
    DOIs ready for processing:       0
    DOIs requiring review:           3
```
Any newly-inserted DOIs are emailed to DIS staff.

### Notifying authors of curated resources 
Resources (with the exception of DataCite datasets) that have been curated (jrc_newsletter date is set) are found,
and emails containing citations for their weekly publications are sent to Janelia authors.
Results of a typical run (with --verbose) are below:
```
    INFO:root:Connecting to DISMongoDB prod on dis.int.janelia.org as disAdmin
    INFO:root:Finding DOIs from the last 7 days (2024-09-05)
    INFO:root:DOIs found: 1
    INFO:root:Authors found: 4
    INFO:root:Email sent to Hiroshi Shiozaki (shiozakih@janelia.hhmi.org)
    INFO:root:Email sent to Joshua Lillvis (lillvisj@janelia.hhmi.org)
    INFO:root:Email sent to Barry Dickson (dicksonb@janelia.hhmi.org)
    INFO:root:Email sent to David Stern (sternd@janelia.hhmi.org)
```
A summary is emailed to DIS staff.

### Finding preprint relations 
MAtches between preprints and journal articles are searched for using all available DOIs in the dois collection. DOIs will
have a relationship set up if the following items match:
- First author name
- Last author name
- Title
Matches are made using [RapidFuzz](https://rapidfuzz.github.io/RapidFuzz/) token set ratio scoring with default processing
(removing all non alphanumeric characters, trimming whitespaces, and converting all characters to lower case).
The threshold score is 90%.
Results of a typical run (with --verbose) are below:
```
INFO:root:Connecting to DISMongoDB prod on dis.int.janelia.org as disAdmin
INFO:root:Getting DOIs
INFO:root:Primary DOIs: 2,681
INFO:root:Preprint DOIs: 888
Preprints: 100%|█████████████████████████████| 888/888 [00:06<00:00, 142.44it/s]
Write preprints: 100%|███████████████████| 526/526 [00:00<00:00, 2210625.15it/s]
Write primaries: 100%|███████████████████| 502/502 [00:00<00:00, 2344700.01it/s]
WARNING:root:Audit written to audit_2024-09-27T09:43:42.txt
WARNING:root:Title matches written to title_matches_2024-09-27T09:43:42.xlsx
WARNING:root:Missing DOIs written to missing_dois_2024-09-27T09:43:42.txt
Primary DOIs:                 2,681
Preprint DOIs:                888
Comparisons:                  2,380,728
Title matches:                460
Title/author matches:         431
Preprint DOIs with relations: 526
Primary DOIs with relations:  502
Preprint relations:           542
Primary relations:            542
```

### Funders
Both registrars record who paid for a paper, and they do not agree on how. Crossref deposits a
Crossref Funder Registry DOI in `funder[]`; DataCite deposits whatever the submitter chose in
`fundingReferences[]`, most often a ROR. Crossref has lately begun accepting a ROR too, carried in
the parallel `funder[].id[]` array alongside (or instead of) the Funder Registry DOI.

*update_dois.py* parses all of these into two fields as it loads a record, using *dis_funder_lib.py*.
No extra registrar call is made: the funder data is already in the metadata we fetched.

- **jrc_funder** is the detail a person reads — who funded the work, under which award numbers.
  A funder the registrar named without an identifier is kept with a null `id` rather than dropped:
  the funding is real, it just cannot be joined, and inventing an ID from the name would
  misattribute it.
- **jrc_funder_ids** is what a query uses. It holds every funder ID on the record *plus all of
  their ancestors*, flattened and deduplicated.

The rollup is the point of the second field. The registry is a tree — NINDS sits under NIH, which
sits under HHS — so a paper that names only NINDS has to answer a query for NIH. Storing the
ancestors on the record means one indexed term does that, with no `$graphLookup` at query time.
It is not a small correction: 529 records name NIH directly, and 803 are NIH-funded once the
institutes are rolled up.

Identifiers are normalized to the bare Funder Registry ID (`100000011`, not
`10.13039/100000011`), which is what the Crossref funders API takes. A ROR is crosswalked to one
through ROR's own `external_ids.fundref`.

#### The funder collection
Resolving a funder's ancestors, and crosswalking a ROR, both mean calling an API. Those answers
are cached in a **funder** collection:

```
{ id:        "100000065",
  name:      "National Institute of Neurological Disorders and Stroke",
  ancestors: ["100000016", "100000002"],   // HHS -> NIH
  ror:       "01s5ya894",                  // present when crosswalked
  updated:   ISODate(...) }
```

It holds public registry data and nothing about our DOIs, so it is entirely re-derivable: drop it
and the next run rebuilds it, at the cost of one API call per distinct funder. For that reason
*backfill_funders.py* populates it even on a dry run — warming the cache means the `--write` pass
does no network work at all. No DOI record is touched without `--write`.

Two things to know about it. Nothing refreshes an entry once cached, because the hierarchy
effectively never changes; if a funder is ever renamed or re-parented we would keep the stale copy,
and re-running the backfill will not fix that on its own. And a handful of entries hold only an
`id` and a `ror` — written by the crosswalk, which has no reason to fetch the funder's own record —
so a `/funder/<id>` page for one of those shows the ID in place of a name until something resolves
it.

Indexes: `jrc_funder_ids` and `jrc_funder.id` on *dois*, and a unique `id` on *funder*.
