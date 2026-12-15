''' dis_bibliography.py
    Format works as a bibliography in a citation style, from the Crossref and
    DataCite records DIS already holds.

    Nothing here asks a DOI registrar. Their formatters (doi_common.get_citation,
    behind the Copy citation button on a DOI's page) answer one DOI in one style per
    request and are rate limited, which suits one click and not a list of a hundred
    works. (My bibliography can add works DIS does not hold. It fetches their records
    itself, a bundle at a time, and hands them over in the shape of a held record.)

    The formatting is done by citeproc-py with the Citation Style Language style
    files in api/csl. Each work is formatted on its own, as the registrars do it,
    so the order of the list and its numbering stay the caller's.

    Where the result differs from a registrar's text it is mostly because this
    reads more of the record: a work's type (a chapter, a conference paper and a
    preprint are formatted as what they are), a consortium among the authors, a
    name suffix, an article number where there are no pages.

    What citeproc-py 0.12.3 gets wrong, and what is done about it here:
      - "Wan-chen" is initialized as "W.-. chen ." and "Han SJ" as "H. S.". The
        given name is tidied first (tidy_given), for the styles that use initials.
      - initialize="false" is ignored, so Chicago's given names came out as
        initials. The style is read without its style-wide initialize-with.
      - punctuation-in-quote is not done, so Chicago's period landed outside the
        closing quotation mark. It is moved inside afterwards.
      - text-case on a label is ignored, so APA's "(Ed.)" came out as "(ed.)". It
        is capitalized afterwards.
      - Chicago's "released" stood alone for software with a year and no day
        ("Zenodo, released."). It is dropped when no date follows it.
      - Chicago capitalizes the first letter of a publisher ("BioRxiv", "ArXiv").
        A publisher's name is marked to be left as it is (_nocase).
      - The delimiter of a date a style defines for a language is ignored, so the
        NLM date came out as "2024May17". It is written into the style as it is
        read (_locale_date_delimiters).
    One thing the registrars do as well, because the style files say so: Cell
    prints the DOI of a preprint, a data set or software twice in a row, and Nature
    that of an article with no volume both before the year and after it. The repeat
    is dropped (REPEATED_DOI).
    Still different from the registrars in Chicago: fewer words of a title are
    lower-cased ("Across"), the second half of a hyphenated word is ("Body-wide"),
    and quotation marks inside a quoted title stay double.
'''

import functools
import html
import io
import json
import os
import re
import warnings

try:
    from citeproc import (Citation, CitationItem, CitationStylesBibliography,
                          CitationStylesStyle, formatter)
    from citeproc import model as citeproc_model
    from citeproc.source.json import CiteProcJSON
except ImportError:
    # The page that uses this says so (BibError); the rest of the site still starts.
    CitationStylesStyle = citeproc_model = None

STYLE_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'csl')
# The styles offered: the key the Copy citation button uses -> the style file in api/csl
STYLES = {'apa': 'apa',
          'ama': 'american-medical-association',
          'nature': 'nature',
          'cell': 'cell',
          'chicago': 'chicago-author-date',
          # The Medical Library Association's style. The style repository lists it as
          # the Journal of the Medical Library Association, which is this National
          # Library of Medicine style under another name: numbered, every author named.
          'jmla': 'nlm-citation-sequence-brackets-no-et-al'}
# Styles that number their entries. A work formatted on its own is always number 1,
# which is dropped: the list's numbering is the caller's.
NUMBERED = ('ama', 'nature', 'cell', 'jmla')
# Styles that print given names in full
FULL_NAMES = ('chicago',)

# A registrar's type -> the CSL type a style formats it as. In CSL "article" is a
# preprint, and the styles print it as one ("Preprint at ..."), so it is kept for
# preprints. A type not listed here is a "document" (UNLISTED), which every style
# prints plainly: who, when, what, the publisher, the DOI.
# A Crossref peer-review (eLife's decision letters and author responses) is one of
# those: as a CSL "review" its own title came out as the work under review ("Review of
# Author response: ...").
CROSSREF_TYPES = {'journal-article': 'article-journal',
                  'posted-content': 'article',
                  'book-chapter': 'chapter',
                  'book-section': 'chapter',
                  'book-part': 'chapter',
                  'proceedings-article': 'paper-conference',
                  'book': 'book',
                  'monograph': 'book',
                  'edited-book': 'book',
                  'reference-book': 'book',
                  'report': 'report',
                  'dissertation': 'thesis',
                  'dataset': 'dataset'}
# By resourceTypeGeneral. A DataCite record's own types.citeproc is not used: it files
# software, video, books and collections as "article".
DATACITE_TYPES = {'Dataset': 'dataset',
                  'Software': 'software',
                  'ComputationalNotebook': 'software',
                  'Preprint': 'article',
                  'JournalArticle': 'article-journal',
                  'DataPaper': 'article-journal',
                  'ConferencePaper': 'paper-conference',
                  'ConferenceProceeding': 'paper-conference',
                  'Report': 'report',
                  'Dissertation': 'thesis',
                  'Book': 'book',
                  'BookChapter': 'chapter',
                  'Audiovisual': 'motion_picture',
                  'Image': 'graphic',
                  'Presentation': 'speech'}
UNLISTED = 'document'
# Markup the HTML formatter of citeproc-py writes. Anything else that looks like a
# tag in its output did not come from it (see _markup).
FORMATTER_TAGS = re.compile(r'</?(?:i|b|u|sup|sub)>'
                            r'|<span style="font-variant:small-caps;">|</span>')
# A DOI given a second time at the end of an entry: straight after the first (Cell), or
# after the year that follows the first (Nature)
REPEATED_DOI = re.compile(r'(https://doi\.org/(\S+))((?: \(\d{4}\))?) (?:https://doi\.org/|doi:)\2'
                          r'(?=\.?$)')
# A tag in a deposited title: <i>, </sub>, <mml:math ...>. Not "p < 0.05".
TITLE_TAG = re.compile(r'</?[A-Za-z][^<>]*>')
# citeproc-py's HTML formatter writes a work's text into its output as it stands: a
# "<" in a title arrives as a "<". So before a work goes in, its three markup
# characters are swapped for private-use characters that mean nothing to the
# formatter or to a browser, and afterwards those become entities in the HTML and the
# characters themselves in the text. What is markup in the output is then the
# formatter's own and nothing else.
GUARD = {ord('<'): '', ord('>'): '', ord('&'): ''}
GUARD_STRAY = re.compile('[-]')
UNGUARD = {'': ('&lt;', '<'), '': ('&gt;', '>'), '': ('&amp;', '&')}


class BibError(Exception):
    ''' Something the person asking can be told '''


def plain(text):
    ''' Deposited text without markup, entities or runs of white space
        Keyword arguments:
          text: a title or a name as deposited
        Returns:
          Plain text
    '''
    text = TITLE_TAG.sub('', str(text or ''))
    return re.sub(r'\s+', ' ', html.unescape(text)).strip()


def _first(value):
    ''' The first entry of a list, or the value itself
        Keyword arguments:
          value: list or scalar
        Returns:
          Scalar ('' for nothing)
    '''
    if isinstance(value, list):
        return value[0] if value else ''
    return value or ''


def tidy_given(given, family=''):
    ''' A given name citeproc-py can make initials from.
        It garbles a hyphenated name whose second part is lower case ("Wan-chen"
        became "W.-. chen ."), so the letter after a hyphen is capitalized. It
        takes a run of capitals for one name ("Han SJ" became "H. S."), so a run
        that is initials is spelled out: any two capitals, and three or four when
        they hold no vowel or stand beside another name ("Gregory SXE"). "WEI" on
        its own is left alone, and so is everything when the family name is in
        capitals too: that record is in capitals throughout.
        Keyword arguments:
          given: given name as deposited
          family: family name as deposited
        Returns:
          Given name
    '''
    given = re.sub(r'-(\w)', lambda found: '-' + found.group(1).upper(), given)
    if family.isupper():
        return given
    parts = given.split()

    def spell(found):
        run = found.group(0)
        if len(run) == 2 or len(parts) > 1 or not re.search('[AEIOUY]', run):
            return ' '.join(letter + '.' for letter in run)
        return run
    return re.sub(r'(?<![\w.])[A-Z]{2,4}(?![\w.])', spell, given)


def _person(given, family, suffix='', full=False):
    ''' One author for CSL-JSON
        Keyword arguments:
          given, family, suffix: the parts of the name as deposited
          full: the style prints given names in full, so they are left as they are
        Returns:
          dict
    '''
    name = {'family': plain(family)}
    given = plain(given)
    if given:
        name['given'] = given if full else tidy_given(given, name['family'])
    if suffix:
        name['suffix'] = plain(suffix)
    return name


def _crossref_people(people, full):
    ''' Crossref authors or editors for CSL-JSON. One with a name and no family
        name is an organization (a consortium, a project team).
        Keyword arguments:
          people: the record's author or editor list
          full: as for _person
        Returns:
          list of dict
    '''
    out = []
    for person in people or []:
        if person.get('family'):
            out.append(_person(person.get('given'), person['family'],
                               person.get('suffix'), full))
        elif person.get('name'):
            out.append({'literal': plain(person['name'])})
    return out


def _crossref_date(rec):
    ''' When a Crossref work came out, as CSL-JSON date parts
        Keyword arguments:
          rec: Crossref record
        Returns:
          dict, or None
    '''
    for field in ('issued', 'published', 'published-print', 'published-online', 'posted',
                  'created'):
        parts = (rec.get(field) or {}).get('date-parts') or [[]]
        if parts[0] and parts[0][0]:
            return {'date-parts': [[int(part) for part in parts[0][:3]]]}
    return None


def _crossref_item(rec, full, preprint):  # pylint: disable=too-many-branches
    ''' A Crossref record as a CSL-JSON item
        Keyword arguments:
          rec: Crossref record from the dois collection
          full: as for _person
          preprint: the record is a preprint, whatever its type says
        Returns:
          dict
    '''
    kind = rec.get('type')
    preprint = preprint or kind == 'posted-content' or rec.get('subtype') == 'preprint'
    item = {'id': rec['doi'], 'DOI': rec.get('DOI') or rec['doi'],
            'type': 'article' if preprint else CROSSREF_TYPES.get(kind, UNLISTED),
            'title': plain(_first(rec.get('title')))}
    for role in ('author', 'editor'):
        people = _crossref_people(rec.get(role), full)
        if people:
            item[role] = people
    titles = rec.get('container-title') or []
    if isinstance(titles, str):
        titles = [titles]
    titles = [plain(title) for title in titles if title]
    if titles:
        # For a chapter Crossref lists the series first and the book second. The book is
        # what the chapter is in; the series is left out (Cell runs the two together).
        item['container-title'] = titles[-1] if item['type'] == 'chapter' else titles[0]
    short = plain(_first(rec.get('short-container-title')))
    if short:
        item['container-title-short'] = short
    for field in ('volume', 'issue', 'page', 'publisher'):
        if rec.get(field):
            item[field] = str(rec[field])
    if not rec.get('page') and rec.get('article-number'):
        item['page'] = str(rec['article-number'])
    if preprint and rec.get('institution'):
        # The server (bioRxiv), where the publisher is its operator (openRxiv)
        server = (_first(rec['institution']) or {}).get('name')
        if server:
            item['publisher'] = plain(server)
    if rec.get('publisher-location'):
        item['publisher-place'] = plain(rec['publisher-location'])
    issued = _crossref_date(rec)
    if issued:
        item['issued'] = issued
    if rec.get('language'):
        item['language'] = str(rec['language'])
    if isinstance(rec.get('event'), dict) and rec['event'].get('name'):
        item['event'] = plain(rec['event']['name'])
    return item


def _datacite_people(people, full):
    ''' DataCite creators for CSL-JSON. A person deposited as one "Family, Given"
        string is split; an organization stays whole.
        Keyword arguments:
          people: the record's creators
          full: as for _person
        Returns:
          list of dict
    '''
    out = []
    for person in people or []:
        name = plain(person.get('name'))
        if person.get('familyName'):
            out.append(_person(person.get('givenName'), person['familyName'], full=full))
        elif person.get('nameType') == 'Personal' and ', ' in name:
            family, given = name.split(', ', 1)
            out.append(_person(given, family, full=full))
        elif name:
            out.append({'literal': name})
    return out


def _datacite_item(rec, full, preprint):
    ''' A DataCite record as a CSL-JSON item
        Keyword arguments:
          rec: DataCite record from the dois collection
          full: as for _person
          preprint: the record is a preprint, whatever its type says
        Returns:
          dict
    '''
    kind = DATACITE_TYPES.get((rec.get('types') or {}).get('resourceTypeGeneral'), UNLISTED)
    item = {'id': rec['doi'], 'DOI': rec['doi'],
            'type': 'article' if preprint else kind,
            'title': plain(_first([entry.get('title') for entry in rec.get('titles') or []]))}
    people = _datacite_people(rec.get('creators'), full)
    if people:
        item['author'] = people
    issued = [entry['date'] for entry in rec.get('dates') or []
              if entry.get('dateType') == 'Issued' and entry.get('date')]
    parts = [int(part) for part in re.split(r'[-T]', str(issued[0]))[:3]
             if part.isdigit()] if issued else []
    if not parts and str(rec.get('publicationYear') or '').isdigit():
        parts = [int(rec['publicationYear'])]
    if parts:
        item['issued'] = {'date-parts': [parts]}
    publisher = rec.get('publisher')
    if isinstance(publisher, dict):
        publisher = publisher.get('name')
    if publisher:
        item['publisher'] = plain(publisher)
    container = rec.get('container') or {}
    if container.get('title'):
        item['container-title'] = plain(container['title'])
        for field in ('volume', 'issue'):
            if container.get(field):
                item[field] = str(container[field])
        if container.get('firstPage'):
            item['page'] = '-'.join(str(page) for page in (container['firstPage'],
                                                           container.get('lastPage')) if page)
    if rec.get('version'):
        item['version'] = str(rec['version'])
    return item


def csl_item(rec, style='apa', preprint=False):
    ''' A record from the dois collection as a CSL-JSON item
        Keyword arguments:
          rec: Crossref or DataCite record (a Crossref one carries "DOI")
          style: key of STYLES: decides whether given names are tidied for initials
          preprint: the record is a preprint, whatever its type says
                    (doi_common.is_preprint knows the servers a registrar mistypes)
        Returns:
          dict
    '''
    full = style in FULL_NAMES
    item = _crossref_item(rec, full, preprint) if 'DOI' in rec \
        else _datacite_item(rec, full, preprint)
    if item.get('publisher'):
        # A publisher's name stays as the publisher writes it. Chicago capitalizes its
        # first letter: "BioRxiv", "ArXiv", "ELife Sciences Publications".
        item['_nocase'] = ['publisher']
    return item


# The macros of each style read by _style: id(the style's root element) -> (the root,
# {macro name: macro}). The root is held here, so its id belongs to no other object
# for as long as the entry is.
_MACROS = {}
# citeproc-py's own way to a macro, which _known_macro stands in front of
_SEARCH_FOR_MACRO = None


def _known_macro(element, name):
    ''' A macro of a style, by name. citeproc-py finds one by searching the whole
        style with XPath every time a macro is used, a few hundred times an entry in
        the longer styles: that search was more than half of the time an entry took.
        The macros of a style do not change once it is read, so those of a style read
        by _style are looked up here, and anything else is left to citeproc-py.
        Keyword arguments:
          element: the element of a style that uses the macro
          name: the macro's name
        Returns:
          The macro's element
    '''
    root = element.get_root()
    known = _MACROS.get(id(root))
    macro = known[1].get(name) if known and known[0] is root else None
    return macro if macro is not None else _SEARCH_FOR_MACRO(element, name)


if citeproc_model:
    _SEARCH_FOR_MACRO = citeproc_model.CitationStylesElement.get_macro
    citeproc_model.CitationStylesElement.get_macro = _known_macro


def _locale_date_delimiters(text):
    ''' A style with the delimiter of a date it defines for a language written out.
        A style can say how a date reads in a language, and what goes between its
        parts: NLM's English date is year, month, day with a space between them.
        citeproc-py joins the parts with the delimiter of the place in the style that
        asks for the date, which has none, so the date came out as "2024May17". Here
        the delimiter becomes a prefix of every part after the first (ahead of a
        prefix the part has already), which citeproc-py does print, and only when
        that part is there.
        Keyword arguments:
          text: a style file's text
        Returns:
          The text, changed only inside a locale's date that has a delimiter
    '''
    def date(found):
        first = True

        def part(tag):
            nonlocal first
            if first:
                first = False
                return tag.group(0)
            if ' prefix="' in tag.group(0):
                return tag.group(0).replace(' prefix="', f' prefix="{found.group(1)}', 1)
            return tag.group(0).replace('<date-part', f'<date-part prefix="{found.group(1)}"', 1)
        return re.sub(r'<date-part\b[^>]*>', part, found.group(0))

    def locale(found):
        return re.sub(r'<date\b[^>]*\sdelimiter="([^"]*)"[^>]*>.*?</date>', date,
                      found.group(0), flags=re.S)
    return re.sub(r'<locale\b.*?</locale>', locale, text, flags=re.S)


@functools.lru_cache(maxsize=None)
def _style(style):
    ''' A style, read from api/csl once
        Keyword arguments:
          style: key of STYLES
        Returns:
          CitationStylesStyle
    '''
    path = os.path.join(STYLE_DIR, f"{STYLES[style]}.csl")
    try:
        with open(path, encoding='utf-8') as handle:
            text = handle.read()
    except OSError as err:
        raise BibError(f"The {style} style file is missing") from err
    if style in FULL_NAMES:
        # The style asks for full names with initialize="false" on each name and
        # sets initialize-with for the whole style. citeproc-py ignores the first
        # and obeys the second, so the second is taken off the style's root tag.
        text = re.sub(r'<style\b[^>]*>',
                      lambda root: re.sub(r'\s+initialize-with="[^"]*"', '', root.group(0)),
                      text, count=1)
    text = _locale_date_delimiters(text)
    parsed = CitationStylesStyle(io.BytesIO(text.encode('utf-8')), validate=False)
    root = parsed.root
    macros = {}
    for macro in root.xpath_search('cs:macro'):
        # The first of a name, as citeproc-py's own search takes it
        macros.setdefault(macro.get('name'), macro)
    _MACROS[id(root)] = (root, macros)
    return parsed


def _guard(value):
    ''' An item's text with its markup characters stood in for (see GUARD)
        Keyword arguments:
          value: a CSL-JSON value: text, number, list or dict
        Returns:
          The same shape, guarded
    '''
    if isinstance(value, str):
        return GUARD_STRAY.sub('', value).translate(GUARD)
    if isinstance(value, list):
        return [_guard(entry) for entry in value]
    if isinstance(value, dict):
        return {key: _guard(entry) for key, entry in value.items()}
    return value


def _markup(text, style):
    ''' One formatted entry as HTML and as plain text
        Keyword arguments:
          text: what citeproc-py's HTML formatter made of a guarded item
          style: key of STYLES
        Returns:
          (HTML, plain text)
    '''
    text = re.sub(r'\s+', ' ', text).strip()
    if style in NUMBERED and text.startswith('1.'):
        text = text[2:].lstrip()
    if style in FULL_NAMES:
        text = re.sub(r'”([.,])', r'\1”', text)
        text = text.replace(', released.', '.')
    if style == 'apa':
        text = re.sub(r'\((eds?)\.\)', lambda found: f"({found.group(1).capitalize()}.)", text)
    text = REPEATED_DOI.sub(r'\1\3', text)
    # The formatter drops one of two periods that meet, but not when a closing tag
    # stands between them: Nature's italic "et al." came out as "et al..".
    text = re.sub(r'\.((?:</(?:i|b|u|sup|sub|span)>)+)\.', r'.\1', text)
    untagged = FORMATTER_TAGS.sub('', text)
    if '<' in untagged or '>' in untagged:
        # No text of the work's own can hold either character (they are guarded), and
        # this is not a tag the formatter writes. Show the entry as text, not as markup.
        untagged = re.sub(r'<[^<>]*>', '', untagged).replace('<', '').replace('>', '')
        text = html.escape(html.unescape(untagged), quote=False)
    bare = html.unescape(untagged)
    for mark, (entity, char) in UNGUARD.items():
        text, bare = text.replace(mark, entity), bare.replace(mark, char)
    return text, bare


def _render(style, item):
    ''' One item as a one-entry bibliography
        Keyword arguments:
          style: key of STYLES
          item: CSL-JSON item from csl_item
        Returns:
          HTML from citeproc-py, the item's own markup characters still guarded
    '''
    item = _guard(dict(item, id=str(item['id']).lower()))
    for field in item.pop('_nocase', ()):
        item[field] = f'<span class="nocase">{item[field]}</span>'
    bib = CitationStylesBibliography(_style(style), CiteProcJSON([item]), formatter.html)
    bib.register(Citation([CitationItem(item['id'])]))
    return ' '.join(str(entry) for entry in bib.bibliography())


@functools.lru_cache(maxsize=5000)
def _entry(style, item_json):
    ''' One formatted entry. Kept, because a list is asked for again each time a choice
        on the form is changed, and the longer styles take their time: APA and Chicago
        about 3 ms a work, the others about 1. Kept by each worker process on its own.
        Keyword arguments:
          style: key of STYLES
          item_json: CSL-JSON item as text
        Returns:
          (HTML, plain text)
    '''
    with warnings.catch_warnings():
        # citeproc-py warns about every key of an item it has no use for
        warnings.simplefilter('ignore')
        return _markup(_render(style, json.loads(item_json)), style)


def unformatted(rec):
    ''' A work as plain text in no particular style, for one a style could not
        format: who, when, what, where.
        Keyword arguments:
          rec: record from the dois collection
        Returns:
          Text
    '''
    item = csl_item(rec, FULL_NAMES[0])
    people = []
    for person in item.get('author') or item.get('editor') or []:
        people.append(person.get('literal')
                      or ' '.join(part for part in (person.get('given'), person.get('family'),
                                                    person.get('suffix')) if part))
    year = str(item['issued']['date-parts'][0][0]) if item.get('issued') else ''
    where = item.get('container-title') or item.get('publisher') or ''
    parts = [', '.join(people), f"({year})" if year else '', item.get('title'), where]
    return '. '.join(part for part in parts if part) + f". https://doi.org/{item['DOI']}"


def format_works(records, style, is_preprint=None):
    ''' Format works in a citation style, each on its own, in the order given
        Keyword arguments:
          records: records from the dois collection
          style: key of STYLES
          is_preprint: function that says whether a record is a preprint
                       (doi_common.is_preprint); without it the record's own type decides
        Returns:
          list of dict, one per record: doi, html, text, and styled (False for a
          work the style could not format, which is given as unformatted text)
    '''
    if style not in STYLES:
        raise BibError(f"{style} is not a style on offer")
    if CitationStylesStyle is None:
        raise BibError("The citation formatter (citeproc-py) is not installed on this server")
    out = []
    for rec in records:
        try:
            item = csl_item(rec, style, bool(is_preprint and is_preprint(rec)))
            marked, bare = _entry(style, json.dumps(item, sort_keys=True))
            if not bare:
                raise ValueError('nothing was formatted')
            out.append({'doi': rec['doi'], 'html': marked, 'text': bare, 'styled': True})
        except BibError:
            raise
        except Exception as err:  # pylint: disable=broad-exception-caught
            # One work a style cannot take must not cost the person their list
            print(f"Bibliography: {rec.get('doi')} not formatted as {style}: "
                  f"{type(err).__name__}")
            try:
                bare = unformatted(rec)
            except Exception:  # pylint: disable=broad-exception-caught
                bare = f"https://doi.org/{rec.get('doi')}"
            out.append({'doi': rec.get('doi'), 'html': html.escape(bare, quote=False),
                        'text': bare, 'styled': False})
    return out


def as_text(entries, numbered=False, first=1):
    ''' A formatted list as a text file: one work to a paragraph
        Keyword arguments:
          entries: format_works output
          numbered: number the works (for a style in NUMBERED, whose own "1." was dropped)
          first: the number of the first work, for a list that goes on from another
        Returns:
          Text
    '''
    texts = [f"{number}. {entry['text']}" if numbered else entry['text']
             for number, entry in enumerate(entries, first)]
    return '\n\n'.join(texts) + ('\n' if texts else '')
