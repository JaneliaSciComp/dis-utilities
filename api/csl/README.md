# Citation styles

The Citation Style Language (CSL) styles that `api/dis_bibliography.py` formats
works with, for the My bibliography page (`/bibliography`).

| File | Style | Key in `dis_bibliography.STYLES` |
| --- | --- | --- |
| `apa.csl` | American Psychological Association, 7th edition | `apa` |
| `american-medical-association.csl` | American Medical Association, 11th edition | `ama` |
| `nature.csl` | Nature | `nature` |
| `cell.csl` | Cell | `cell` |
| `chicago-author-date.csl` | Chicago Manual of Style, 18th edition (author-date) | `chicago` |
| `nlm-citation-sequence-brackets-no-et-al.csl` | National Library of Medicine, Citing Medicine 2nd edition (numbered, every author named) | `jmla` |

## The Medical Library Association's style

The page offers the last one as "JMLA (Medical Library Association)". The style
repository has no file of the Association's own: its entry for the Journal of the
Medical Library Association (`dependent/journal-of-the-medical-library-association.csl`)
is a dependent style, a pointer that names this National Library of Medicine style as
the one to format with. That entry dates from 2012, so if the Association's current
style manual and this page ever disagree, the manual is right and the pointer is what
to look at first.

## Where they come from

Copied unchanged on 2026-12-04 from the `master` branch of the official style
repository, <https://github.com/citation-style-language/styles>. citeproc-py, the
library that reads them, bundles its locale files but no styles, which is why they
are kept here.

To update one, replace the file with the current copy from that repository and run
`tests/test_dis_bibliography.py`: a style's output is checked there, so a change in
what a style prints shows up as a failing test to look at, not as a surprise on the
page.

To offer another style, add its file here, a key for it in
`dis_bibliography.STYLES`, and a label for that key in `dis_responder.py`: in
`CITATION_STYLE_LABELS` when the Copy citation button on a DOI's page offers the
style too (`doi_common.CITATION_STYLES`), otherwise in `BIB_OWN_STYLES`, as `jmla`
is. A style that numbers its entries also goes in `dis_bibliography.NUMBERED`.

## License

Each file states its own terms in its `<rights>` element: the Creative Commons
Attribution-ShareAlike 3.0 license, <https://creativecommons.org/licenses/by-sa/3.0/>.
The authors and contributors of a style are named in the file's `<info>` element.

The files are not edited here. The adjustments a style needs (Chicago's given names
and the spaces in the NLM style's dates, see `dis_bibliography._style`) are made when
the file is read, in memory.
