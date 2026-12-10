''' Buttons side by side that put one of several stacked views on screen.

    /datacite_dois holds the same records grouped three ways (by type, by type
    and subtype, by type and subtype and publisher), one table on screen at a
    time. A single button stepped through them and was labeled with the
    grouping on screen ("Grouped by Type"): it read as a heading, and the other
    two groupings went unfound. dis_html.view_choices shows every choice at
    once, with the one on screen marked.

    The helper is the real one. The page's use of it is read from the source, as
    the other page tests do: importing dis_responder needs Flask, a config file
    and a database.
'''

import re
from pathlib import Path

import dis_html as DH

ROOT = Path(__file__).resolve().parents[1]
RESPONDER = (ROOT / 'api' / 'dis_responder.py').read_text(encoding='utf-8')
JS = (ROOT / 'api' / 'static' / 'js' / 'dis.js').read_text(encoding='utf-8')
CSS = (ROOT / 'api' / 'static' / 'css' / 'main.css').read_text(encoding='utf-8')

VIEWS = [('Type', 'g-types'), ('Type/Subtype', 'g-typesub'),
         ('Type/Subtype/Publisher', 'g-details')]


def _block(start, end):
    seg = RESPONDER[RESPONDER.index(start):]
    return seg[:seg.index(end)]


PAGE = _block('def datacite_dois(', "@app.route('/datacite_dois/<string:dtype>")
PICK = JS[JS.index('function pickView('):]
PICK = PICK[:PICK.index("\n}\n") + 3]
ON_LOAD = JS[JS.index('// On load, put the view the address names'):]
ON_LOAD = ON_LOAD[:ON_LOAD.index("\n});") + 5]


def _buttons(html):
    return re.findall(r"<button ([^>]*)>([^<]*)</button>", html)


# --- the buttons -------------------------------------------------------------

def test_every_choice_is_a_button_in_the_order_given():
    buttons = _buttons(DH.view_choices(VIEWS))
    assert [name for _, name in buttons] == ['Type', 'Type/Subtype', 'Type/Subtype/Publisher']
    assert [re.search(r"data-view='([^']*)'", attrs).group(1) for attrs, _ in buttons] \
        == ['g-types', 'g-typesub', 'g-details']
    # type='button': inside a form these must not send it
    assert all("type='button'" in attrs for attrs, _ in buttons)


def test_the_first_choice_is_the_one_marked_as_on_screen():
    ''' The page renders the first view and hides the others, so the buttons
        must say the same before any script has run. '''
    first, *rest = _buttons(DH.view_choices(VIEWS))
    assert "class='btn btn-outline-warning active'" in first[0]
    assert "aria-pressed='true'" in first[0]
    for attrs, _ in rest:
        assert "class='btn btn-outline-warning'" in attrs
        assert "aria-pressed='false'" in attrs


def test_the_choices_are_one_labeled_group():
    html = DH.view_choices(VIEWS)
    assert html.startswith("<span class='view-choices'>"
                           "<span class='view-choices-label'>Group by</span>")
    assert "<span class='btn-group' role='group' aria-label='Group by'>" in html
    html = DH.view_choices(VIEWS, label='Show')
    assert "<span class='view-choices-label'>Show</span>" in html
    assert "aria-label='Show'" in html


def test_the_handler_reads_its_data_attribute_not_literals():
    ''' One copy of the view's id, in data-view; the onclick has nothing to
        quote for a JavaScript string. '''
    html = DH.view_choices([("it's", "v'1"), ('other', 'v2')])
    assert html.count("onclick='pickView(this)'") == 2
    assert "pickView('" not in html
    assert "data-view='v&#x27;1'" in html
    assert 'other.dataset.view' in PICK and 'btn.dataset.view' in PICK


def test_labels_are_escaped():
    html = DH.view_choices([("<b>x</b> & 'y'", 'v1'), ('z', 'v2')], label='<i>By</i>')
    assert '<b>x</b>' not in html and '<i>By</i>' not in html
    assert '&lt;b&gt;x&lt;/b&gt; &amp; &#x27;y&#x27;' in html
    assert "aria-label='&lt;i&gt;By&lt;/i&gt;'" in html


# --- the script ----------------------------------------------------------------

def test_the_script_shows_one_view_and_hides_the_others_of_its_group():
    ''' The other views are those of the buttons beside the one pressed, so two
        groups of choices on one page cannot hide each other's views. '''
    assert "btn.parentNode.querySelectorAll('button[data-view]')" in PICK
    assert "view.style.display = on ? '' : 'none';" in PICK
    assert "if (view) {" in PICK


def test_the_script_moves_the_mark_to_the_button_pressed():
    assert "other.classList.toggle('active', on);" in PICK
    assert "other.setAttribute('aria-pressed', on ? 'true' : 'false');" in PICK


def test_the_address_keeps_the_choice():
    ''' So the view survives a reload and coming back from a list of DOIs. It
        replaces the entry: choosing a view is not a page to go back to. '''
    assert "history.replaceState(null, '', '#' + btn.dataset.view);" in PICK
    assert 'pushState' not in JS
    keep = PICK[PICK.index('if (keep !== false)'):]
    assert 'try {' in keep and 'catch (e)' in keep


def test_the_view_the_address_names_is_put_on_screen_on_load():
    assert "document.addEventListener('DOMContentLoaded'" in ON_LOAD
    assert "if ('#' + btn.dataset.view === location.hash) { pickView(btn, false); }" in ON_LOAD


def test_the_button_that_stepped_through_the_views_is_gone():
    assert 'cycle_view' not in JS
    assert 'cycle_view' not in RESPONDER
    assert 'groupbtn' not in RESPONDER


def test_the_choices_have_their_styles():
    assert '.view-choices {' in CSS and '.view-choices-label {' in CSS
    label = CSS[CSS.index('.view-choices-label {'):]
    assert 'color: var(--muted-label);' in label[:label.index('}')]


# --- the page ------------------------------------------------------------------

def test_the_datacite_page_offers_its_three_groupings():
    call = re.search(r"view_choices\(\[(.*?)\]\)", PAGE, re.S).group(1)
    assert re.findall(r"\('([^']+)', '([^']+)'\)", call) == VIEWS


def test_the_page_shows_the_first_grouping_and_hides_the_others():
    ''' What the buttons say before a script runs has to be what is on screen. '''
    for num, (_, view) in enumerate(VIEWS):
        shown = f"<div id='{view}'>" in PAGE
        hidden = f"<div id='{view}' style='display:none'>" in PAGE
        assert (shown, hidden) == ((True, False) if num == 0 else (False, True)), view


def test_the_helper_is_imported_by_the_page_s_module():
    imports = RESPONDER[RESPONDER.index('from dis_html import ('):]
    assert 'view_choices' in imports[:imports.index(')')]
