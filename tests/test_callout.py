''' Tests for dis_html.callout: the message block that must not be read past. '''

import pytest

from dis_html import Safe, callout


def test_error_is_the_default_and_interrupts():
    html = callout('Enter a GitHub repository')
    assert isinstance(html, Safe)
    assert "class='callout callout-error' role='alert'" in html
    assert "fa-exclamation-triangle" in html
    assert "<span class='callout-label'>Error:</span> Enter a GitHub repository" in html
    assert "<ul>" not in html


def test_warning_lists_its_items_under_a_bold_heading():
    html = callout('The file was built, with 2 things to check', 'warning', ['one', 'two'])
    assert "class='callout callout-warning' role='status'" in html
    assert "fa-exclamation-circle" in html
    assert ("<span class='callout-label'>Warning: The file was built, with 2 things to check"
            "</span><ul><li>one</li><li>two</li></ul>") in html


@pytest.mark.parametrize("severity, icon, lead", [
    ('success', 'fa-check-circle', ''), ('info', 'fa-circle-info', 'Note:')])
def test_other_severities(severity, icon, lead):
    html = callout('Loaded', severity)
    assert f"callout-{severity}" in html and icon in html and "role='status'" in html
    assert (f"<span class='callout-label'>{lead}</span> Loaded" in html) if lead \
        else "<div class='callout-body'>Loaded</div>" in html


def test_label_can_be_replaced_or_dropped():
    assert "<span class='callout-label'>Not built:</span> why" in callout('why', label='Not built')
    assert "<div class='callout-body'>why</div>" in callout('why', label='')


def test_unknown_severity_is_an_error():
    assert "callout-error" in callout('x', 'nonsense')


def test_everything_shown_is_escaped():
    # Messages are routinely built from user input (a repository name, a pasted file)
    html = callout('<script>a</script>', 'warning', ['<img src=x onerror=1>'], label='<b>L</b>')
    assert '<script>' not in html and '<img' not in html and '<b>' not in html
    assert '&lt;script&gt;' in html and '&lt;img src=x onerror=1&gt;' in html
