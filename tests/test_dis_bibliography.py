''' Tests for api/dis_bibliography.py: works formatted as a bibliography in a
    citation style, from the Crossref and DataCite records DIS holds.

    The records here are made up; the shapes are the registrars'. What a style
    prints for them is written out in full, so a change in a style file or in
    citeproc-py shows as a difference to read, not as a surprise on the page.

    citeproc-py gets a handful of things wrong, and dis_bibliography works around
    each (its docstring lists them). Every one of those has a test here, so a
    release of the library that fixes or moves one is noticed.
'''

import os
import re

import pytest

# The formatter. A checkout without it skips this file instead of failing to collect.
pytest.importorskip('citeproc')

import dis_bibliography as B      # noqa: E402  pylint: disable=wrong-import-position

ARTICLE = {
    'doi': '10.1234/example.2024.001', 'DOI': '10.1234/Example.2024.001',
    'type': 'journal-article',
    'title': ['Mapping <i>Drosophila</i> circuits &amp; behavior'],
    'author': [{'given': 'Wan-chen', 'family': 'Lin'},
               {'given': 'Han SJ', 'family': 'Park'},
               {'given': 'Maria J.', 'family': 'Ortega', 'suffix': 'Jr'},
               {'name': 'The Example Consortium'}],
    'container-title': ['Journal of Examples'], 'short-container-title': ['J. Ex.'],
    'volume': '12', 'issue': '3', 'page': '100-110', 'publisher': 'Example Press',
    'published': {'date-parts': [[2024, 5, 17]]},
}
PREPRINT = {
    'doi': '10.1101/2023.01.02.522222', 'DOI': '10.1101/2023.01.02.522222',
    'type': 'posted-content', 'subtype': 'preprint',
    'title': ['A preprint about flies'],
    'author': [{'given': 'Ada', 'family': 'Quill'}, {'given': 'Bo', 'family': 'Reyes'}],
    'institution': [{'name': 'bioRxiv'}], 'publisher': 'openRxiv',
    'posted': {'date-parts': [[2023, 1, 3]]},
}
CHAPTER = {
    'doi': '10.1007/978-1-0716-0000-0_7', 'DOI': '10.1007/978-1-0716-0000-0_7',
    'type': 'book-chapter', 'title': ['Imaging whole brains'],
    'author': [{'given': 'Ada', 'family': 'Quill'}],
    'editor': [{'given': 'Cy', 'family': 'Marsh'}],
    # Crossref lists the series first and the book second
    'container-title': ['Methods in Examples', 'Whole-Brain Imaging'],
    'publisher': 'Example Nature', 'publisher-location': 'New York, NY', 'page': '101-120',
    'published': {'date-parts': [[2022]]},
}
DATASET = {
    'doi': '10.25378/janelia.1234567',
    'titles': [{'title': 'Light-sheet recordings of larval zebrafish'}],
    'creators': [{'name': 'Quill, Ada', 'givenName': 'Ada', 'familyName': 'Quill'},
                 {'name': 'Example Project Team', 'nameType': 'Organizational'}],
    'publisher': 'Janelia Research Campus', 'publicationYear': 2023,
    'types': {'resourceTypeGeneral': 'Dataset'},
    'dates': [{'date': '2023-04-05', 'dateType': 'Issued'}],
}
SOFTWARE = {
    'doi': '10.5281/zenodo.1234567',
    'titles': [{'title': 'flytracker'}],
    # One "Family, Given" string, as some repositories deposit a person
    'creators': [{'name': 'Reyes, Bo', 'nameType': 'Personal'}],
    'publisher': {'name': 'Zenodo'}, 'publicationYear': '2021',
    'types': {'resourceTypeGeneral': 'Software'}, 'version': '2.1.0',
}
# Text that would be markup, or run as script, on a page that did not escape it. Some
# of it is deposited as entities, which is how a registrar passes on a "<" in a title:
# read back, those are the characters themselves.
HOSTILE = {
    'doi': '10.1234/h', 'DOI': '10.1234/h', 'type': 'journal-article',
    'title': ['&lt;script&gt;alert(2)&lt;/script&gt; where p &lt; 0.05 &amp; <b>q</b> > 1'],
    'author': [{'given': 'Eve', 'family': "O'Hara <evil>"},
               {'given': 'A&lt;i&gt;', 'family': 'Mal&amp;lory'}],
    'container-title': ['J &lt;img src=x onerror=alert(1)&gt;'], 'volume': '1', 'page': '2',
    'published': {'date-parts': [[2020, 1, 1]]},
}

ARTICLE_TEXT = {
    'apa': 'Lin, W.-C., Park, H. S. J., Ortega, M. J., Jr, & The Example Consortium. (2024). '
           'Mapping Drosophila circuits & behavior. Journal of Examples, 12(3), 100–110. '
           'https://doi.org/10.1234/Example.2024.001',
    'ama': 'Lin WC, Park HSJ, Ortega MJ Jr, The Example Consortium. Mapping Drosophila '
           'circuits & behavior. J Ex. 2024;12(3):100-110. doi:10.1234/Example.2024.001',
    'nature': 'Lin, W.-C., Park, H. S. J., Ortega, M. J., Jr & The Example Consortium. '
              'Mapping Drosophila circuits & behavior. J. Ex. 12, 100–110 (2024).',
    'cell': 'Lin, W.-C., Park, H.S.J., Ortega, M.J., Jr, and The Example Consortium (2024). '
            'Mapping Drosophila circuits & behavior. J. Ex. 12, 100–110. '
            'https://doi.org/10.1234/Example.2024.001.',
    'chicago': 'Lin, Wan-chen, Han SJ Park, Maria J. Ortega Jr, and The Example Consortium. '
               '2024. “Mapping Drosophila Circuits & Behavior.” Journal of Examples 12 (3): '
               '100–110. https://doi.org/10.1234/Example.2024.001.',
    'jmla': 'Lin WC, Park HSJ, Ortega MJ Jr, The Example Consortium. Mapping Drosophila '
            'circuits & behavior. J Ex. 2024 May 17;12(3):100–10. doi:10.1234/Example.2024.001',
}


def one(rec, style, **more):
    ''' A record formatted on its own '''
    return B.format_works([rec], style, **more)[0]


def text(rec, style, **more):
    return one(rec, style, **more)['text']


# --- what each style prints ------------------------------------------------

@pytest.mark.parametrize('style', sorted(B.STYLES))
def test_each_style_formats_a_journal_article(style):
    out = one(ARTICLE, style)
    assert out['styled'] and out['doi'] == ARTICLE['doi']
    assert out['text'] == ARTICLE_TEXT[style]


def test_html_carries_the_italics_and_text_does_not():
    out = one(ARTICLE, 'apa')
    assert '<i>Journal of Examples</i>, <i>12</i>(3)' in out['html']
    assert '&amp; The Example Consortium' in out['html']
    assert '<' not in out['text']


def test_every_style_on_offer_has_its_file():
    for name in B.STYLES.values():
        assert os.path.isfile(os.path.join(B.STYLE_DIR, f"{name}.csl")), name


def test_a_style_file_is_under_the_license_the_readme_gives():
    for name in B.STYLES.values():
        with open(os.path.join(B.STYLE_DIR, f"{name}.csl"), encoding='utf-8') as handle:
            assert 'creativecommons.org/licenses/by-sa/3.0/' in handle.read(), name


@pytest.mark.parametrize('style', B.NUMBERED)
def test_a_numbered_style_gives_the_entry_without_its_number(style):
    # A work formatted on its own is always number 1: the list's numbering is the caller's
    assert not re.match(r'\d', text(ARTICLE, style))


def test_as_text_numbers_a_list_only_when_asked():
    entries = B.format_works([ARTICLE, DATASET], 'nature')
    plain = B.as_text(entries)
    assert plain == f"{entries[0]['text']}\n\n{entries[1]['text']}\n"
    assert B.as_text(entries, True) == f"1. {entries[0]['text']}\n\n2. {entries[1]['text']}\n"
    # A list that goes on from another
    assert B.as_text(entries, True, 41) == f"41. {entries[0]['text']}\n\n42. {entries[1]['text']}\n"
    assert B.as_text(entries, False, 41) == plain
    assert B.as_text([]) == ''


def test_works_stay_in_the_order_given():
    dois = [rec['doi'] for rec in (DATASET, ARTICLE, PREPRINT)]
    assert [out['doi'] for out in B.format_works([DATASET, ARTICLE, PREPRINT], 'apa')] == dois


# --- reading a record ------------------------------------------------------

def test_a_consortium_and_a_name_suffix_are_kept():
    item = B.csl_item(ARTICLE)
    assert item['author'][-1] == {'literal': 'The Example Consortium'}
    assert item['author'][2]['suffix'] == 'Jr'
    assert item['type'] == 'article-journal'
    # The DOI as the publisher wrote it, not the lower-case key DIS files it under
    assert item['DOI'] == '10.1234/Example.2024.001'


def test_title_markup_and_entities_are_read_as_text():
    assert B.csl_item(ARTICLE)['title'] == 'Mapping Drosophila circuits & behavior'
    assert B.plain('  <sub>2</sub>  p &lt; 0.05\n ') == '2 p < 0.05'
    assert B.plain(None) == ''


def test_an_article_number_stands_where_there_are_no_pages():
    rec = dict(ARTICLE, page=None, **{'article-number': 'e10234'})
    assert '12(3), e10234.' in text(rec, 'apa')
    assert '12, e10234 (2024)' in text(rec, 'nature')


def test_a_chapter_is_in_its_book_and_not_in_the_series():
    for style in B.STYLES:
        out = text(CHAPTER, style)
        assert 'Whole-Brain Imaging' in out, style
        assert 'Methods in Examples' not in out, style
    assert text(CHAPTER, 'apa') == ('Quill, A. (2022). Imaging whole brains. In C. Marsh (Ed.), '
                                    'Whole-Brain Imaging (pp. 101–120). Example Nature. '
                                    'https://doi.org/10.1007/978-1-0716-0000-0_7')


def test_a_preprint_names_its_server_not_the_servers_operator():
    assert text(PREPRINT, 'apa') == ('Quill, A., & Reyes, B. (2023). A preprint about flies. '
                                     'bioRxiv. https://doi.org/10.1101/2023.01.02.522222')
    for style in ('ama', 'cell', 'chicago'):
        assert 'bioRxiv' in text(PREPRINT, style), style
    for style in B.STYLES:
        assert 'openRxiv' not in text(PREPRINT, style), style


def test_a_preprint_the_registrar_filed_as_something_else_is_still_one():
    # doi_common.is_preprint knows the servers by their DOI prefix
    rec = dict(PREPRINT, type='journal-article', subtype=None)
    assert 'Preprint, bioRxiv' not in text(rec, 'chicago')
    assert 'Preprint, bioRxiv, January 3.' in text(rec, 'chicago', is_preprint=lambda rec: True)


def test_a_data_set_and_its_organization():
    assert text(DATASET, 'apa') == ('Quill, A., & Example Project Team. (2023). Light-sheet '
                                    'recordings of larval zebrafish [Data set]. Janelia Research '
                                    'Campus. https://doi.org/10.25378/janelia.1234567')
    item = B.csl_item(DATASET)
    assert item['author'] == [{'family': 'Quill', 'given': 'Ada'},
                              {'literal': 'Example Project Team'}]
    assert item['issued'] == {'date-parts': [[2023, 4, 5]]}


@pytest.mark.parametrize('general, citeproc', [
    ('Other', 'article'), ('Collection', 'article'), ('PhysicalObject', 'article'),
    ('Text', 'article-journal'), ('Poster', 'document'), ('Journal', 'article'),
    ('SomethingNew', None)])
def test_a_kind_of_work_with_no_type_of_its_own_is_not_called_a_preprint(general, citeproc):
    # DataCite's own citeproc type is "article" for most of these, which is what the
    # styles print as a preprint
    rec = dict(DATASET, types={'resourceTypeGeneral': general, 'citeproc': citeproc})
    assert B.csl_item(rec)['type'] == 'document'
    for style in B.STYLES:
        out = text(rec, style)
        assert 'Preprint' not in out and 'Data set' not in out, style
        assert 'Light-sheet' in out and '10.25378/janelia.1234567' in out, style
    assert text(rec, 'apa') == ('Quill, A., & Example Project Team. (2023, April 5). Light-sheet '
                                'recordings of larval zebrafish. Janelia Research Campus. '
                                'https://doi.org/10.25378/janelia.1234567')


def test_video_and_images_are_said_to_be_what_they_are():
    video = dict(DATASET, types={'resourceTypeGeneral': 'Audiovisual', 'citeproc': 'article'})
    assert '[Video recording]' in text(video, 'apa')
    image = dict(DATASET, types={'resourceTypeGeneral': 'Image', 'citeproc': 'graphic'})
    assert '[Graphic]' in text(image, 'apa')
    notebook = dict(SOFTWARE, types={'resourceTypeGeneral': 'ComputationalNotebook'})
    assert '[Computer software]' in text(notebook, 'apa')
    for rec in (video, image, notebook):
        for style in B.STYLES:
            assert 'Preprint' not in text(rec, style), style


def test_a_peer_review_is_listed_under_its_own_title():
    # eLife's decision letters and author responses. Not "Review of Author response:
    # ...", which is what a CSL review prints, and not a preprint.
    rec = {'doi': '10.7554/elife.12345.3.sa3', 'DOI': '10.7554/eLife.12345.3.sa3',
           'type': 'peer-review', 'title': ['Author response: A resource for fly neurons'],
           'author': [{'given': 'Ada', 'family': 'Quill'}],
           'publisher': 'eLife Sciences Publications, Ltd',
           'published': {'date-parts': [[2025, 1, 24]]}}
    assert B.csl_item(rec)['type'] == 'document'
    for style in B.STYLES:
        out = text(rec, style)
        assert 'Review of' not in out and 'Preprint' not in out, style
        assert 'Author response: A resource for fly neurons'.lower() in out.lower(), style
    assert text(rec, 'chicago') == ('Quill, Ada. 2025. “Author Response: A Resource for Fly '
                                    'Neurons.” eLife Sciences Publications, Ltd, January 24. '
                                    'https://doi.org/10.7554/eLife.12345.3.sa3.')
    for kind in ('component', 'grant', 'other', 'reference-entry', None):
        assert B.csl_item(dict(rec, type=kind))['type'] == 'document', kind


def test_software_with_a_person_deposited_as_one_string():
    assert text(SOFTWARE, 'apa') == ('Reyes, B. (2021). flytracker (Version 2.1.0) [Computer '
                                     'software]. Zenodo. https://doi.org/10.5281/zenodo.1234567')
    item = B.csl_item(SOFTWARE)
    assert item['author'] == [{'family': 'Reyes', 'given': 'Bo'}]
    assert item['issued'] == {'date-parts': [[2021]]} and item['publisher'] == 'Zenodo'


# --- what citeproc-py gets wrong, and what is done about it ------------------

@pytest.mark.parametrize('given, family, tidied', [
    ('Wan-chen', 'Lin', 'Wan-Chen'),            # was initialized as "W.-. chen ."
    ('Han SJ', 'Park', 'Han S. J.'),            # was "H. S."
    ('JJ', 'Lee', 'J. J.'),
    ('Gregory SXE', 'Jefferis', 'Gregory S. X. E.'),
    ('BRT', 'Lee', 'B. R. T.'),                 # no vowel: initials
    ('WEI', 'Zhang', 'WEI'),                    # a name in capitals, not initials
    ('WEI', 'ZHANG', 'WEI'),                    # the record is in capitals throughout
    ('Maria J.', 'Ortega', 'Maria J.'),
    ('Jean-Pierre', 'Roux', 'Jean-Pierre'),
])
def test_given_names_are_tidied_for_initials(given, family, tidied):
    assert B.tidy_given(given, family) == tidied


def test_initials_come_out_whole():
    for style in ('apa', 'nature'):
        assert text(ARTICLE, style).startswith('Lin, W.-C., Park, H. S. J., '), style
    assert text(ARTICLE, 'ama').startswith('Lin WC, Park HSJ, ')


def test_chicago_prints_given_names_in_full_as_deposited():
    out = text(ARTICLE, 'chicago')
    assert out.startswith('Lin, Wan-chen, Han SJ Park, Maria J. Ortega Jr, ')
    # The file is not edited: the style is read without its initialize-with
    with open(os.path.join(B.STYLE_DIR, 'chicago-author-date.csl'), encoding='utf-8') as handle:
        assert 'initialize-with=' in handle.read()


def test_chicago_puts_the_period_inside_the_closing_quotation_mark():
    out = text(ARTICLE, 'chicago')
    assert 'Behavior.” Journal' in out and '”.' not in out


def test_chicago_leaves_a_publishers_own_capitals_alone():
    assert 'Preprint, bioRxiv,' in text(PREPRINT, 'chicago')
    assert 'BioRxiv' not in text(PREPRINT, 'chicago')
    # A DataCite preprint, and a publisher that is not a preprint server
    arxiv = {'doi': '10.48550/arxiv.2101.00001', 'titles': [{'title': 'On flies'}],
             'creators': [{'givenName': 'Ada', 'familyName': 'Quill'}], 'publisher': 'arXiv',
             'publicationYear': 2021, 'types': {'resourceTypeGeneral': 'Preprint'}}
    assert 'Preprint, arXiv.' in text(arxiv, 'chicago')
    assert '” figshare, April 5.' in text(dict(DATASET, publisher='figshare'), 'chicago')
    # The mark is for the formatter and is not printed by any style
    for style in B.STYLES:
        assert 'nocase' not in one(dict(DATASET, publisher='figshare'), style)['html'], style


def test_chicago_does_not_leave_released_standing_alone():
    # Software with a year and no day: there is no release date to print
    assert text(SOFTWARE, 'chicago') == ('Reyes, Bo. 2021. Flytracker. V. 2.1.0. Zenodo. '
                                         'https://doi.org/10.5281/zenodo.1234567.')
    dated = dict(SOFTWARE, dates=[{'date': '2021-06-03', 'dateType': 'Issued'}])
    assert 'Zenodo, released June 3.' in text(dated, 'chicago')


def test_apa_capitalizes_the_editors_label():
    assert 'In C. Marsh (Ed.), ' in text(CHAPTER, 'apa')
    two = dict(CHAPTER, editor=CHAPTER['editor'] + [{'given': 'Di', 'family': 'Novak'}])
    assert '(Eds.), ' in text(two, 'apa')


def test_nature_does_not_end_et_al_with_two_periods():
    many = dict(ARTICLE, author=[{'given': f'A{n}', 'family': f'Author{n}'} for n in range(9)])
    out = one(many, 'nature')
    assert 'et al.' in out['text'] and 'et al..' not in out['text']
    assert 'et al.</i>.' not in out['html']


@pytest.mark.parametrize('rec, style, ending', [
    (PREPRINT, 'cell', 'Preprint at bioRxiv, https://doi.org/10.1101/2023.01.02.522222.'),
    (DATASET, 'cell', '(Janelia Research Campus). https://doi.org/10.25378/janelia.1234567.'),
    (SOFTWARE, 'cell', 'Version 2.1.0 (Zenodo). https://doi.org/10.5281/zenodo.1234567.'),
    # An article with no volume: Nature gives its DOI in the volume's place
    (dict(ARTICLE, volume=None, issue=None, page=None), 'nature',
     'J. Ex. https://doi.org/10.1234/Example.2024.001 (2024).'),
])
def test_a_doi_is_printed_once(rec, style, ending):
    out = text(rec, style)
    assert out.endswith(ending)
    assert out.lower().count(rec['doi'].lower()) == 1


# --- the Medical Library Association's style (JMLA) ----------------------------

@pytest.mark.parametrize('rec, whole', [
    (PREPRINT, 'Quill A, Reyes B. A preprint about flies. bioRxiv; 2023. '
               'doi:10.1101/2023.01.02.522222'),
    (CHAPTER, 'Quill A. Imaging whole brains. In: Marsh C, editor. Whole-Brain Imaging. '
              'New York, NY: Example Nature; 2022. p. 101–20. doi:10.1007/978-1-0716-0000-0_7'),
    (DATASET, 'Quill A, Example Project Team. Light-sheet recordings of larval zebrafish. '
              'Janelia Research Campus; 2023. doi:10.25378/janelia.1234567'),
    (SOFTWARE, 'Reyes B. flytracker. Zenodo; 2021. doi:10.5281/zenodo.1234567'),
    (dict(ARTICLE, page=None, **{'article-number': 'e10234'}),
     'Lin WC, Park HSJ, Ortega MJ Jr, The Example Consortium. Mapping Drosophila circuits & '
     'behavior. J Ex. 2024 May 17;12(3):e10234. doi:10.1234/Example.2024.001'),
])
def test_jmla_formats_each_kind_of_work(rec, whole):
    assert text(rec, 'jmla') == whole


def test_jmla_names_every_author():
    # The style the Association's journal uses is the one "with no et al."
    many = dict(ARTICLE, author=[{'given': 'Ada', 'family': f'Author{n}'} for n in range(40)])
    out = text(many, 'jmla')
    assert 'et al' not in out
    assert out.startswith('Author0 A, Author1 A, ') and ', Author39 A. Mapping' in out


def test_jmla_has_no_italics():
    out = one(ARTICLE, 'jmla')
    assert out['html'] == out['text'].replace('&', '&amp;')


@pytest.mark.parametrize('parts, printed', [
    ([2024, 5, 17], ' J Ex. 2024 May 17;12(3):100–10. '),
    ([2024, 5], ' J Ex. 2024 May;12(3):100–10. '),
    ([2024], ' J Ex. 2024;12(3):100–10. ')])
def test_jmla_puts_spaces_in_a_date(parts, printed):
    # Not "2024May17": see _locale_date_delimiters
    assert printed in text(dict(ARTICLE, published={'date-parts': [parts]}), 'jmla')


def test_the_delimiter_of_a_languages_date_is_written_onto_its_parts():
    # pylint: disable=protected-access
    asks = '<bibliography><date delimiter="-"><date-part name="year"/></date></bibliography>'
    style = ('<style><locale><date form="text" delimiter=" "><date-part name="year"/>'
             '<date-part name="month" form="short"/><date-part name="day" prefix=", "/></date>'
             '<date form="numeric"><date-part name="year"/><date-part name="month"/></date>'
             f'</locale>{asks}</style>')
    # The first part takes nothing, a part's own prefix follows the delimiter, and a
    # date with no delimiter, or outside a locale, is left as it is
    assert B._locale_date_delimiters(style) == (
        '<style><locale><date form="text" delimiter=" "><date-part name="year"/>'
        '<date-part prefix=" " name="month" form="short"/>'
        '<date-part name="day" prefix=" , "/></date>'
        '<date form="numeric"><date-part name="year"/><date-part name="month"/></date>'
        f'</locale>{asks}</style>')


def test_only_the_style_with_such_a_date_is_read_differently():
    # pylint: disable=protected-access
    changed = []
    for style, name in B.STYLES.items():
        with open(os.path.join(B.STYLE_DIR, f"{name}.csl"), encoding='utf-8') as handle:
            raw = handle.read()
        if B._locale_date_delimiters(raw) != raw:
            changed.append(style)
    assert changed == ['jmla']


# --- the faster way to a style's macros ----------------------------------------

def test_a_macro_is_found_without_searching_and_is_the_one_a_search_finds():
    # pylint: disable=protected-access
    assert B.citeproc_model.CitationStylesElement.get_macro is B._known_macro
    for style in B.STYLES:
        root = B._style(style).root
        names = [macro.get('name') for macro in root.xpath_search('cs:macro')]
        assert names, style
        for name in names:
            # Asked of an element inside the style, as the formatter asks
            asker = root.bibliography
            assert B._known_macro(asker, name) is B._SEARCH_FOR_MACRO(asker, name), (style, name)


def test_a_style_this_module_did_not_read_is_searched_as_before():
    # pylint: disable=protected-access
    path = os.path.join(B.STYLE_DIR, 'nature.csl')
    other = B.CitationStylesStyle(path, validate=False)
    assert id(other.root) not in B._MACROS
    name = other.root.xpath_search('cs:macro')[0].get('name')
    assert B._known_macro(other.root.bibliography, name).get('name') == name
    with pytest.raises(IndexError):
        B._known_macro(other.root.bibliography, 'no-such-macro')
    with pytest.raises(IndexError):
        B._known_macro(B._style('nature').root.bibliography, 'no-such-macro')


@pytest.mark.parametrize('style', sorted(B.STYLES))
def test_entries_are_the_same_with_and_without_the_faster_way(style, monkeypatch):
    # pylint: disable=protected-access
    works = [ARTICLE, PREPRINT, CHAPTER, DATASET, SOFTWARE, HOSTILE]
    B._entry.cache_clear()
    quick = B.format_works(works, style)
    monkeypatch.setattr(B.citeproc_model.CitationStylesElement, 'get_macro',
                        B._SEARCH_FOR_MACRO)
    B._entry.cache_clear()
    try:
        assert B.format_works(works, style) == quick
    finally:
        B._entry.cache_clear()
    assert all(entry['styled'] for entry in quick)


# --- what is in a record cannot become markup --------------------------------

@pytest.mark.parametrize('style', sorted(B.STYLES))
def test_text_from_a_record_is_never_markup_on_the_page(style):
    out = one(HOSTILE, style)
    assert out['styled']
    # Whatever is a tag in the HTML is one the formatter writes
    assert not re.search('[<>]', B.FORMATTER_TAGS.sub('', out['html']))
    assert '&lt;script&gt;alert(2)&lt;/script&gt;' in out['html']
    assert 'Mal&amp;lory' in out['html']
    # A deposited tag is dropped, with what it holds left as text
    assert 'evil' not in out['html'] and '<b>q' not in out['html'].lower()
    # The text is the characters themselves: it goes to the clipboard and into a file
    assert '<script>alert(2)</script>' in out['text'] and 'Mal&lory' in out['text']
    assert 'p < 0.05 & q > 1' in out['text'].lower()


@pytest.mark.parametrize('style', sorted(B.STYLES))
def test_the_stand_in_characters_never_reach_the_output(style):
    # The characters "<", ">" and "&" travel through the formatter as: a record that
    # already holds one must not have it turned into markup on the way out
    marks = ''.join(B.UNGUARD)
    assert len(marks) == 3 and all(0xE000 <= ord(mark) <= 0xF8FF for mark in marks)
    rec = dict(ARTICLE, title=[f'Odd {marks[0]}b{marks[1]} title {marks[2]}amp;'])
    out = one(rec, style)
    assert not set(marks) & set(out['html'] + out['text'])
    assert 'odd b title amp;' in out['text'].lower()
    assert '<b>b' not in out['html'].lower() and '&lt;' not in out['html']


def test_markup_the_formatter_did_not_write_is_shown_as_text(monkeypatch):
    # Should the formatter ever hand back a tag that is not one of its own
    monkeypatch.setattr(B, '_render', lambda style, item: 'A <a href="x">link</a> & <i>J</i>.')
    B._entry.cache_clear()                          # pylint: disable=protected-access
    try:
        out = one(dict(ARTICLE, doi='10.1234/unexpected'), 'apa')
    finally:
        B._entry.cache_clear()                      # pylint: disable=protected-access
    assert out['html'] == 'A link &amp; J.' and out['text'] == 'A link & J.'


# --- when something cannot be formatted ----------------------------------------

def test_a_work_a_style_cannot_take_is_listed_in_a_plain_form(monkeypatch, capsys):
    real = B._render                                # pylint: disable=protected-access

    def render(style, item):
        if item['id'] == HOSTILE['doi']:
            raise ValueError('secret detail')
        return real(style, item)
    monkeypatch.setattr(B, '_render', render)
    B._entry.cache_clear()                          # pylint: disable=protected-access
    try:
        good, bad = B.format_works([ARTICLE, HOSTILE], 'apa')   # pylint: disable=W0632
    finally:
        B._entry.cache_clear()                      # pylint: disable=protected-access
    assert good['styled'] and good['text'] == ARTICLE_TEXT['apa']
    assert not bad['styled'] and bad['doi'] == HOSTILE['doi']
    assert bad['text'] == ("Eve O'Hara, A<i> Mal&lory. (2020). <script>alert(2)</script> where "
                           "p < 0.05 & q > 1. J <img src=x onerror=alert(1)>. "
                           "https://doi.org/10.1234/h")
    assert '<' not in bad['html'] and '&lt;script&gt;' in bad['html']
    # Logged by the kind of error, without its text
    logged = capsys.readouterr().out
    assert '10.1234/h not formatted as apa: ValueError' in logged
    assert 'secret detail' not in logged


def test_a_record_too_broken_to_read_still_gets_a_line():
    out = one({'doi': '10.1234/broken', 'DOI': '10.1234/broken', 'author': 'not a list'}, 'apa')
    assert not out['styled'] and out['text'] == 'https://doi.org/10.1234/broken'


def test_a_style_not_on_offer_is_refused():
    with pytest.raises(B.BibError, match='not a style on offer'):
        B.format_works([ARTICLE], 'vancouver')


def test_a_server_without_the_formatter_says_so(monkeypatch):
    monkeypatch.setattr(B, 'CitationStylesStyle', None)
    with pytest.raises(B.BibError, match='citeproc-py'):
        B.format_works([ARTICLE], 'apa')


def test_a_missing_style_file_is_said_and_not_swallowed(monkeypatch, tmp_path):
    # Not a work that could not be formatted: nothing could be, so the page says why
    monkeypatch.setattr(B, 'STYLE_DIR', str(tmp_path))
    B._style.cache_clear()                          # pylint: disable=protected-access
    B._entry.cache_clear()                          # pylint: disable=protected-access
    try:
        with pytest.raises(B.BibError, match='style file is missing'):
            B.format_works([dict(ARTICLE, doi='10.1234/nostyle')], 'apa')
    finally:
        B._style.cache_clear()                      # pylint: disable=protected-access
        B._entry.cache_clear()                      # pylint: disable=protected-access
