/* Shared DIS helpers, loaded once in base.html.
   These are invoked from server-generated onclick= attributes (see dis_responder.py),
   so they must remain global. */

// POST a field/value (optionally a source) to the custom DOI view.
function nav_post(field, value, source = "") {
  let url = "/doiui/custom";
  let payload = '<input type="text" name="field" value="' + field + '" />' +
                '<input type="text" name="value" value="' + value + '" />';
  if (source) {
    payload = payload +
              '<input type="text" name="jrc_obtained_from" value="' + source + '" />';
  }
  const form = $('<form style="visibility:hidden" action="' + url + '" method="post">' +
                 payload + '</form>');
  $('body').append(form);
  form.submit();
}

// As nav_post, but scopes the custom DOI view to a single year (or "All").
function nav_post_year(field, value, year = "All") {
  let url = "/doiui/custom";
  const payload = '<input type="text" name="field" value="' + field + '" />' +
                  '<input type="text" name="value" value="' + value + '" />';
  if (year != 'All') {
    url = url + "/" + year;
  }
  const form = $('<form style="visibility:hidden" action="' + url + '" method="post">' +
                 payload + '</form>');
  $('body').append(form);
  form.submit();
}

// Shared row-filter state: table id -> Set of CSS classes to hide. A row is
// hidden if it carries any class in the set, so multiple filter buttons
// (e.g. the versioned-DOI toggle and the internal/external cycle) compose
// correctly on the same table.
const rowFilters = {};

function hiddenClasses(tid) {
  if (!rowFilters[tid]) {
    rowFilters[tid] = new Set();
  }
  return rowFilters[tid];
}

// Shared tag-chip filter state: table id -> the single required "tag-<slug>"
// class currently selected (or undefined if no tag chip is active). A row
// must carry this class (in addition to clearing the hiddenClasses check
// above) to stay visible - see filterByTag().
const requiredTag = {};

// Shared free-text filter state: table id -> lowercased query string. A row must
// also contain this substring in its text to stay visible - see filterByText().
const textFilters = {};

// Recompute row visibility in table tid from its hide set, then refresh the
// visible-row counter (span id counter, if given) and any per-class counters
// the page provides as elements with data-filter-count="<row class>".
function applyRowFilters(tid, counter) {
  const hidden = hiddenClasses(tid);
  const required = requiredTag[tid];
  const query = textFilters[tid];
  const classCounts = {};
  let visible = 0;
  $('#' + tid + ' > tbody > tr').each(function () {
    const classes = (this.className || '').split(/\s+/).filter(Boolean);
    const matchesText = !query || (this.textContent || '').toLowerCase().indexOf(query) !== -1;
    const show = matchesText && !classes.some(cls => hidden.has(cls)) &&
                 (!required || classes.includes(required));
    $(this).toggle(show);
    if (show) {
      visible += 1;
      classes.forEach(cls => { classCounts[cls] = (classCounts[cls] || 0) + 1; });
    }
  });
  if (counter) {
    $('#' + counter).text(visible.toLocaleString());
  }
  $('[data-filter-count]').each(function () {
    const cls = $(this).attr('data-filter-count');
    $(this).text((classCounts[cls] || 0).toLocaleString());
  });
}

// Free-text row filter: keep only rows whose text contains the input's value.
// Composes with the class/tag/toggle filters via applyRowFilters().
function filterByText(tid, input, counter) {
  textFilters[tid] = (input.value || '').trim().toLowerCase();
  applyRowFilters(tid, counter);
}

// Filter a class-tagged table: hide/show body rows of class `cls` in table
// `tid`, flip the button label (id btnId) between labelAfterHide/labelAfterShow,
// and recompute footer totals - every tfoot cell carrying
// data-sum-col="<0-based column>" is re-summed over the still-visible rows.
function filterTagTable(tid, btnId, cls, labelAfterHide, labelAfterShow) {
  const rows = $('#' + tid + ' > tbody > tr.' + cls);
  const hide = rows.filter(':visible').length > 0;
  rows.toggle(!hide);
  if (btnId && labelAfterHide && labelAfterShow) {
    $('#' + btnId).text(hide ? labelAfterHide : labelAfterShow);
  }
  $('#' + tid + ' tfoot [data-sum-col]').each(function () {
    const col = parseInt($(this).attr('data-sum-col'), 10);
    let sum = 0;
    $('#' + tid + ' > tbody > tr:visible').each(function () {
      const c = this.cells[col];
      if (c) {
        const n = parseInt((c.textContent || '').replace(/[^\d-]/g, ''), 10);
        if (!isNaN(n)) { sum += n; }
      }
    });
    $(this).text(sum.toLocaleString());
  });
}

// Tag-chip filter: clicking a chip shows only rows carrying its tag-<slug>
// class; clicking the active chip again clears the filter. Composes with
// toggler()/cycle_filter() via applyRowFilters(), so it works alongside the
// version/internal-external/journal-preprint filters on the same table.
function filterByTag(tid, chipEl, counter) {
  const cls = $(chipEl).data('tagclass');
  const wasActive = requiredTag[tid] === cls;
  $(chipEl).closest('p').find('.tag-chip').removeClass('active');
  if (wasActive) {
    delete requiredTag[tid];
  } else {
    requiredTag[tid] = cls;
    $(chipEl).addClass('active');
  }
  applyRowFilters(tid, counter);
}

// Toggle a set of rows (class fid) in table tid, updating the visible-row
// counter and the toggle button's label (button id fid + 'btn', if present).
function toggler(tid, fid, counter) {
  const hidden = hiddenClasses(tid);
  if (hidden.has(fid)) {
    hidden.delete(fid);
    $('#' + fid + 'btn').text('Filter versioned DOIs');
  } else {
    hidden.add(fid);
    $('#' + fid + 'btn').text('Show versioned DOIs');
  }
  applyRowFilters(tid, counter);
}

// Generic class toggle (like toggler, but with caller-supplied labels): hide/show
// rows of class `cls` in table `tid`, flipping button `btn`'s label between
// `whenHidden` (rows now hidden) and `whenShown` (rows now visible). Composes with the
// other filters via the shared hidden-class set + applyRowFilters.
function toggleClass(tid, cls, btn, whenHidden, whenShown, counter) {
  const hidden = hiddenClasses(tid);
  if (hidden.has(cls)) { hidden.delete(cls); $(btn).text(whenShown); }
  else { hidden.add(cls); $(btn).text(whenHidden); }
  applyRowFilters(tid, counter);
}

// Optional columns (dis_html.column_toggles): hide or show every cell of class
// `cls` in table `tid` to match the checkbox, and remember the reader's choices
// in localStorage as {class: shown} under the store name the page gave the
// checkbox (data-col-store; the table id unless the page named one, since
// several pages have a table called 'dois'), so a reader who never wants a
// column says so once. A column the reader has never touched keeps the server's
// default (the checkbox's rendered state), which is why the store holds choices
// rather than a hidden set. Browser storage is a per-viewer convenience here,
// nothing more: it can be absent or throw (private window, blocked site data),
// and then the page simply shows the server's defaults.
function columnStore(store) {
  try {
    const saved = JSON.parse(localStorage.getItem('cols:' + store) || '{}');
    return (saved && typeof saved === 'object' && !Array.isArray(saved)) ? saved : {};
  } catch (e) {
    return {};
  }
}

// An explicit display value both ways: a column that starts hidden is hidden by
// a stylesheet rule column_toggles emits (so it never flashes into view), and
// an empty inline style would fall back to that rule rather than show it.
function applyColumn(tid, cls, shown) {
  const table = document.getElementById(tid);
  if (!table) { return; }
  table.querySelectorAll('.' + cls).forEach(function (el) {
    el.style.display = shown ? 'table-cell' : 'none';
  });
}

// The checkbox's data attributes say which table, class and store it drives.
function toggleColumn(box) {
  const tid = box.dataset.colToggle;
  const cls = box.dataset.colClass;
  const store = box.dataset.colStore || tid;
  applyColumn(tid, cls, box.checked);
  const choices = columnStore(store);
  choices[cls] = box.checked;
  try {
    localStorage.setItem('cols:' + store, JSON.stringify(choices));
  } catch (e) { /* no storage: the choice lasts for this page only */ }
}

// On load, apply each table's remembered choices over the server's defaults and
// sync the boxes.
document.addEventListener('DOMContentLoaded', function () {
  document.querySelectorAll('input[data-col-toggle]').forEach(function (box) {
    const tid = box.dataset.colToggle;
    const cls = box.dataset.colClass;
    const choices = columnStore(box.dataset.colStore || tid);
    const shown = (cls in choices) ? Boolean(choices[cls]) : box.checked;
    box.checked = shown;
    applyColumn(tid, cls, shown);
  });
});

// Row selection (standard_ack_table's select= column): the header box ticks or
// clears every row the filters currently show - a hidden row is one the reader
// filtered out, so "select all" must not sweep it in - and the count of ticked
// rows is kept in any element with data-selected-count="<table id>".
function countSelected(tid) {
  const n = $('#' + tid + ' > tbody input[type=checkbox]:checked').length;
  $('[data-selected-count="' + tid + '"]').text(n.toLocaleString());
  // The header box mirrors the visible rows: checked when all are ticked,
  // indeterminate when some are, clear when none - so it always reads as
  // the state it would change.
  const visible = $('#' + tid + ' > tbody > tr:visible input[type=checkbox]');
  const ticked = visible.filter(':checked').length;
  $('#' + tid + ' > thead input[type=checkbox]').each(function () {
    this.checked = visible.length > 0 && ticked === visible.length;
    this.indeterminate = ticked > 0 && ticked < visible.length;
  });
}

// The header box lives in a <th>, and the site's tablesorter sorts on any
// header click and returns false from its handler - which also cancels the
// checkbox's own toggle, so without stopPropagation the box could never be
// seen checked and a second click could only select all again, never clear.
function selectVisibleRows(tid, box, event) {
  if (event) { event.stopPropagation(); }
  $('#' + tid + ' > tbody > tr:visible input[type=checkbox]').prop('checked', box.checked);
  countSelected(tid);
}

function clearSelected(tid) {
  $('#' + tid + ' > tbody input[type=checkbox]').prop('checked', false);
  countSelected(tid);
}

// Cycling filter: rotates a table's rows through "A & B" -> "A only" -> "B only".
// The button label shows the current view. Composes with toggler() via the
// shared hide set, and keeps the counter span (if given) up to date.
function cycle_filter(btn, tid, ca, cb, la, lb, counter) {
  const state = (parseInt($(btn).attr('data-state') || '0') + 1) % 3;
  $(btn).attr('data-state', state);
  const hidden = hiddenClasses(tid);
  hidden.delete(ca);
  hidden.delete(cb);
  if (state === 1) {
    hidden.add(cb);
    $(btn).text('Showing ' + la + ' only');
  } else if (state === 2) {
    hidden.add(ca);
    $(btn).text('Showing ' + lb + ' only');
  } else {
    $(btn).text('Showing ' + la + ' & ' + lb);
  }
  applyRowFilters(tid, counter);
}

// Live typeahead for the source_metrics tag pulldown: keep only the tag links
// whose text contains the query (case-insensitive), and toggle a "no matching
// tags" placeholder. Bound via oninput on the sticky search box; "All tags" and
// the current selection are unaffected.
function filterTagPulldown(input) {
  const q = (input.value || '').trim().toLowerCase();
  const menu = input.closest('.dropdown-menu');
  if (!menu) { return; }
  let shown = 0;
  menu.querySelectorAll('.tag-pulldown-item').forEach(function (a) {
    const match = (a.textContent || '').toLowerCase().indexOf(q) !== -1;
    a.style.display = match ? '' : 'none';
    if (match) { shown += 1; }
  });
  const empty = menu.querySelector('.tag-pulldown-empty');
  if (empty) { empty.style.display = shown ? 'none' : ''; }
}

// When a tag pulldown opens, clear any stale filter (so the full list is shown)
// and focus the search box so the user can type immediately.
$(document).on('shown.bs.dropdown', function (e) {
  const box = $(e.target).find('.tag-pulldown-search-box');
  if (box.length) {
    box.val('');
    filterTagPulldown(box[0]);
    box.trigger('focus');
  }
});

// Fetch a DOI's BibTeX from our /bibtex endpoint (which fronts
// doi_common.get_bibtex) and copy it to the clipboard. Going through the server
// keeps this independent of Crossref's CORS policy. The icon flips to a check
// mark on success; a DOI with no BibTeX reports rather than copying nothing.
async function copyBibtex(doi, btn) {
  const icon = btn ? btn.querySelector('i') : null;
  const original = icon ? icon.className : null;
  try {
    const resp = await fetch('/bibtex/' + encodeURI(doi));
    if (!resp.ok) { throw new Error('HTTP ' + resp.status); }
    const text = (await resp.text()).trim();
    if (!text) { throw new Error('empty response'); }
    await navigator.clipboard.writeText(text);
    if (icon) {
      icon.className = 'fas fa-check shadow';
      setTimeout(function () { icon.className = original; }, 1200);
    }
  } catch (err) {
    console.error('BibTeX copy failed for ' + doi + ':', err);
    alert('Could not get BibTeX for ' + doi);
  }
}

// Fetch a DOI formatted in a named citation style from our /citation/style
// endpoint (which fronts doi_common.get_citation) and copy it to the clipboard.
// Going through the server keeps this independent of the registrars' CORS
// policies, exactly as copyBibtex does. Fetching happens on click, not on page
// load, so a visit costs the rate-limited formatters nothing.
// Briefly report the outcome of a copy on a pulldown's toggle button, then put
// it back. The original label and classes are stashed on the element, so
// clicking a second style while a message is still showing cannot capture
// "Copied APA" as the text to restore. A failure turns the button red and
// lingers longer, since it has to be noticed rather than merely confirmed.
function flashToggle(group, html, failed) {
  const btn = group ? group.querySelector('.dropdown-toggle') : null;
  if (!btn) { return; }
  if (btn.dataset.restoreLabel === undefined) {
    btn.dataset.restoreLabel = btn.innerHTML;
    btn.dataset.restoreClass = btn.className;
  }
  clearTimeout(btn.flashTimer);
  btn.innerHTML = html;
  // Failure swaps green for red; success brightens the green instead of
  // replacing it, so the button reads as the same control either way.
  btn.className = failed
    ? btn.dataset.restoreClass.replace('btn-success', 'btn-danger')
    : btn.dataset.restoreClass + ' btn-copied';
  btn.flashTimer = setTimeout(function () {
    btn.innerHTML = btn.dataset.restoreLabel;
    btn.className = btn.dataset.restoreClass;
    delete btn.dataset.restoreLabel;
    delete btn.dataset.restoreClass;
  }, failed ? 2500 : 1500);
}

async function copyCitation(el) {
  // Both values come off the DOM, not from interpolated arguments - see the
  // comment on citation_style_pulldown for why.
  const style = el.dataset.citeStyle;
  const group = el.closest('[data-cite-doi]');
  const doi = group ? group.dataset.citeDoi : '';
  // Three outcomes, because they mean different things to whoever clicked.
  // "No citation available" is final - the formatter has nothing for this DOI,
  // and clicking again will not help. "Server unavailable" is worth retrying.
  // "Copy failed" is the default: the citation arrived and something local went
  // wrong, most often navigator.clipboard being undefined outside a secure
  // context. The console keeps the underlying error in every case.
  let failure = 'Copy failed';
  try {
    if (!doi || !style) { throw new Error('missing doi or style'); }
    let resp;
    try {
      resp = await fetch('/citation/style/' + encodeURIComponent(style) +
                         '/' + encodeURI(doi));
    } catch (netErr) {
      // fetch only rejects when the request never completed - DNS, refused
      // connection, offline. An HTTP error status resolves normally.
      failure = 'Server unavailable';
      throw netErr;
    }
    if (resp.status === 404) {
      // The endpoint answers 404 with an empty body when the formatter has no
      // citation for this DOI, and for a style it does not know. The styles come
      // from our own pulldown, so in practice this is the DOI.
      failure = 'No citation available';
      throw new Error('HTTP 404');
    }
    if (!resp.ok) {
      failure = 'Server unavailable';
      throw new Error('HTTP ' + resp.status);
    }
    const text = (await resp.text()).trim();
    if (!text) {
      failure = 'No citation available';
      throw new Error('empty response');
    }
    await navigator.clipboard.writeText(text);
    // Confirm on the toggle button, not on the item that was clicked: Bootstrap
    // closes the menu on click, so anything shown on the item is hidden before
    // it can be read. Name the style, since six items share one button. The
    // parenthetical is dropped ("APA (7th)" -> "APA") to keep the label from
    // growing much wider than "Copy citation".
    flashToggle(group, '<i class="fas fa-check"></i> Copied ' +
                (el.textContent || '').replace(/\s*\(.*\)\s*$/, '').trim());
  } catch (err) {
    // Reported on the button rather than through alert(): a modal dialog is a
    // jarring answer to a click whose success is a quiet inline flash, and it
    // has to be dismissed before anything else can be tried. The detail stays
    // in the console.
    console.error('Citation copy failed (' + failure + '):', err);
    flashToggle(group, '<i class="fas fa-times"></i> ' + failure, true);
  }
}

// Copy text to the clipboard.
async function copyText(textToCopy) {
  navigator.permissions.query({name: "clipboard-write"});
  try {
    await navigator.clipboard.writeText(textToCopy);
  } catch (err) {
    console.error('Failed to copy text: ', err);
  }
}

// ---------------------------------------------------------------------------
// "In the deposit" column: on-demand evidence check.
//
// The column is rendered from the stored Crossref/DataCite record alone, which
// is instant but understates - publishers routinely omit an affiliation that
// OpenAlex or PubMed holds. /author_evidence asks doi_common for the real
// answer (~0.6s per DOI), so it runs per row when the reader asks, and nothing
// it returns is stored: OpenAlex revises author lists, and a cached answer
// would quietly turn into an overstatement.
// ---------------------------------------------------------------------------

// Replace one cell's contents with a checked result. `notes` becomes the cell
// title so the reader can see WHY it changed ("Upgraded match to asserted using
// OpenAlex affiliation") without another round trip.
function renderEvidence(cell, data, checked) {
  const notes = data.notes || '';
  const title = notes ? ' title="' + notes.replace(/"/g, '&quot;') + '"' : '';
  // A result carries either a class (the maroon "nothing" chip) or a text color.
  const style = data.cls ? ' class="' + data.cls + '"'
                         : " style='color:" + data.color + ";'";
  const mark = checked ? " <span style='color:#8a9bab;' title='Checked against " +
                         "OpenAlex and PubMed just now'>&#10003;</span>" : '';
  cell.innerHTML = '<span' + style + title + '>' + data.label + '</span>' + mark;
}

// Check a single row. Returns a promise so checkAllEvidence can pace itself.
function checkEvidence(btn) {
  const cell = btn.closest('td');
  const pid = btn.getAttribute('data-pid');
  const doi = btn.getAttribute('data-doi');
  btn.disabled = true;
  btn.textContent = '...';
  return fetch('/author_evidence/' + encodeURIComponent(pid) + '/' + doi)
    .then(resp => resp.json().then(data => ({ok: resp.ok, data: data})))
    .then(res => {
      if (!res.ok) { throw new Error(res.data.error || 'check failed'); }
      renderEvidence(cell, res.data, true);
    })
    .catch(err => {
      btn.disabled = false;
      btn.textContent = 'retry';
      btn.classList.add('btn-outline-danger');
      btn.title = String(err.message || err);
    });
}

// Check every remaining row, a few at a time. Serial would be a minute on a
// long list and all-at-once would open a hundred sockets, so walk the queue
// with a small fixed number of workers and count down on the button.
function checkAllEvidence(btn, tid) {
  const queue = Array.prototype.slice.call(
    document.querySelectorAll('#' + tid + ' .evidence-check'));
  if (!queue.length) { return; }
  const total = queue.length;
  let done = 0;
  btn.disabled = true;
  const worker = function () {
    const next = queue.shift();
    if (!next) { return Promise.resolve(); }
    return checkEvidence(next).then(function () {
      done += 1;
      btn.textContent = 'Checking... ' + done + ' of ' + total;
      return worker();
    });
  };
  const workers = [];
  for (let i = 0; i < Math.min(5, total); i += 1) { workers.push(worker()); }
  Promise.all(workers).then(function () {
    btn.textContent = 'Checked ' + done + ' of ' + total;
  });
}

// Stacked views chosen from buttons side by side (dis_html.view_choices): the same
// records cut several ways, one view on screen at a time. A button's data-view is
// the id of its view, and the buttons beside it name the other views. `keep` is
// false when the page itself applies the choice the address already holds.
function pickView(btn, keep) {
  btn.parentNode.querySelectorAll('button[data-view]').forEach(function (other) {
    const on = other === btn;
    const view = document.getElementById(other.dataset.view);
    if (view) { view.style.display = on ? '' : 'none'; }
    other.classList.toggle('active', on);
    other.setAttribute('aria-pressed', on ? 'true' : 'false');
  });
  if (keep !== false) {
    // The address keeps the choice, so it survives a reload, coming back from a
    // list, and being sent to someone. replaceState, not a new entry: choosing a
    // view is not a page to go back to.
    try {
      history.replaceState(null, '', '#' + btn.dataset.view);
    } catch (e) { /* the choice lasts for this visit only */ }
  }
}

// On load, put the view the address names (#<view id>) on screen, if a button
// offers it. Anything else after the # is left alone.
document.addEventListener('DOMContentLoaded', function () {
  document.querySelectorAll('button[data-view]').forEach(function (btn) {
    if ('#' + btn.dataset.view === location.hash) { pickView(btn, false); }
  });
});
