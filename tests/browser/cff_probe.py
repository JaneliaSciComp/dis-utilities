#!/usr/bin/env python
''' Checks of the CITATION.cff builder that only a real browser can make.

    tests/test_cff_pages.py reads the builder's pages as text. It cannot see what a
    browser does with them, and three faults of the builder were of that kind:

      * A press on Build CITATION.cff was lost. Text appearing under the token field
        between mouse-down and mouse-up moved the button from under the pointer, and
        the browser dropped the click.
      * So was the first click on a checkbox or a link below the token field, straight
        after a token had been typed there: only the buttons that send the form were
        kept still. The first page and the page about an existing file both have
        such things below the token.
      * The token field was a password field, so a password manager could take the
        form for a sign-in and fill in a saved user name beside it. It is now a
        text field whose contents the stylesheet hides.

    A fourth thing is the browser's to say as well. A remembered token used to sit in
    the browser's storage just as it was typed, where any script on the site could
    read it, and was put back in the field from there. It is now in a cookie that no
    script can read, which opens only for the sign-in it was remembered for: so
    whether a page can get at the token, and what Chrome holds once it is forgotten
    or someone else has signed in, is asked of Chrome.

    This serves the real pages (the page tests' fake GitHub behind them, the site's
    own templates and stylesheet around them) to a headless Chrome on this machine,
    presses the form's buttons with real mouse events at several widths and timings,
    clicks what is below the token after typing one, reads the token field as Chrome
    renders it, and looks for the remembered token everywhere a page could find it.

    It is not part of the pytest run: it needs Chrome, takes a minute or so, and
    depends on timing. Run it by hand after changing the builder's forms or scripts:

        python tests/browser/cff_probe.py

    Options:
      --control          put the old behavior back in the served pages and pass only
                         if every check then fails, which shows they can still see
                         the faults they are here for
      --screenshots DIR  save pictures of the token field in DIR
      --chrome PATH      the Chrome or Chromium to use (or set CHROME), if it is not
                         in one of the usual places

    Needs the packages the page tests need, and the network: the site's templates
    take Bootstrap and jQuery from CDNs. macOS and Linux only.

    Exits 0 when every check passes, 1 when one fails, 2 when it could not run.
'''

import argparse
import base64
import fcntl
import importlib
import json
import logging
import os
import select
import shutil
import signal
import sys
import tempfile
import threading
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / 'tests'), str(ROOT / 'api')]

CHROMES = ('/Applications/Google Chrome.app/Contents/MacOS/Google Chrome',
           '/Applications/Chromium.app/Contents/MacOS/Chromium',
           'google-chrome', 'google-chrome-stable', 'chromium', 'chromium-browser')
REPO = 'o/r'                               # a repository the fake GitHub has
TYPED = 'github_pat_' + 'h' * 24           # a token typed by hand; not a real one
# The form's buttons that are pressed, by what they say: both sit below the token lines
BUTTONS = {'Build CITATION.cff': 'cff_build', 'Update CITATION.cff': 'cff_update'}

# Runs before anything else in every page: the count of forms that would have been
# sent. None is sent, so the page stays where it is and can be read afterwards.
COUNT_SUBMITS = '''
window.SUBMITTED = 0;
window.addEventListener('submit', function (e) {
  if (!e.defaultPrevented) { window.SUBMITTED++; }
  e.preventDefault();
});
'''
# A token as an earlier page remembered it, in the browser's storage. The page hands
# it to the server to be remembered in a cookie and takes it out, so every run starts
# with that move; put back before each later page, it is only taken out again.
REMEMBER = "try { localStorage.setItem('dis_cff_github_token', %s); } catch (e) {}"
VALID = "textContent.indexOf('The remembered token is valid') === 0"

# A fresh page whose remembered token has been checked: nothing is left to arrive
SETTLED = f'''document.readyState === 'complete' && window.SUBMITTED === 0
  && !!document.getElementById('repo') && document.getElementById('repo').value === ''
  && document.getElementById('cff_token_status').{VALID}'''

# The page has forgotten the token: Forget asks the server, so it takes a moment
FORGOTTEN = '''document.getElementById('cff_forget').style.display === 'none'
  && document.getElementById('cff_token').getAttribute('placeholder') === 'github_pat_...'
  && document.getElementById('cff_token_status').textContent === ""'''

# Everywhere a script on the page could look for the remembered token
REACH = '''(function (token) {
  var stored = null;
  try { stored = localStorage.getItem('dis_cff_github_token'); } catch (e) {}
  var field = document.getElementById('cff_token');
  return {field: field.value.length, says: field.getAttribute('placeholder'),
          ticked: document.getElementById('cff_remember').checked,
          inPage: document.documentElement.outerHTML.indexOf(token) !== -1,
          cookie: document.cookie.indexOf('dis_cff_token') !== -1, stored: stored !== null,
          sent: new FormData(field.form).get('token')};
})(%s)'''

LOOK = '''(function () {
  var box = document.getElementById('%s').getBoundingClientRect();
  return {top: box.top, left: box.left, width: box.width, height: box.height,
          sent: window.SUBMITTED, typed: document.getElementById('repo').value};
})()'''

# The page about an existing file, once its remembered token has been checked
SETTLED_FILE = f'''document.readyState === 'complete' && !!document.getElementById('cff_content')
  && document.getElementById('cff_token_status').{VALID}'''

# Sends the first page's form for the fake GitHub's o/full, as Update CITATION.cff
# does. submit() fires no submit event, so COUNT_SUBMITS does not stop it.
TO_FILE = '''(function () {
  var form = document.getElementById('cff_form');
  document.getElementById('repo').value = 'o/full';
  form.action = '/cff_update';
  form.submit();
  return true;
})()'''

# What sits below the token lines and is not one of the first page's buttons: the
# page it is on ('first', or the one about an existing 'file'), a selector for it,
# and what it is called here. The page about a file has its buttons there too.
BELOW_TOKEN = [('first', '#today', "Use today's date"),
               ('first', '#emails', 'Include public profile email addresses'),
               ('first', '#cff_form summary', 'Which token to use'),
               ('file', '#cff_form summary', 'Which token to use'),
               ('file', '#cff_form a.btn-link', 'Start over'),
               ('file', '#cff_reload', 'Reload from GitHub')]

# Counts the clicks that reach one of them, brings it into view, and puts the cursor
# in the token field. A link is not followed, so the page stays to be read.
WATCH = '''(function (selector) {
  var target = document.querySelector(selector);
  window.CLICKS = 0;
  target.addEventListener('click', function (event) {
    window.CLICKS++;
    if (target.tagName === 'A') { event.preventDefault(); }
  });
  target.scrollIntoView({block: 'center'});
  document.getElementById('cff_token').focus({preventScroll: true});
  return true;
})(%s)'''

SPOT = '''(function (selector) {
  var target = document.querySelector(selector), box = target.getBoundingClientRect();
  var x = box.left + box.width / 2, y = box.top + box.height / 2;
  var under = document.elementFromPoint(x, y);
  return {x: x, y: y, top: box.top, on: !!under && target.contains(under),
          clicks: window.CLICKS};
})(%s)'''

FIELDS = '''(function () {
  return ['cff_token'].map(function (id) {
    var field = document.getElementById(id);
    return {id: id, type: field.type, length: field.value.length,
            hidden: getComputedStyle(field).webkitTextSecurity,
            placeholder: getComputedStyle(field, '::placeholder').webkitTextSecurity,
            sent: new FormData(field.form).get('token') === field.value};
  });
})()'''

# Presses: window width, how far down the button, seconds until the token check is
# answered, seconds between typing the repository and pressing, seconds held down.
PRESSES = [(width, part, delay, 0.06, 0.12)
           for width in (1400, 800) for part in (0.25, 0.75) for delay in (0.04, 0.4)]
SLOWER = [(800, 0.75, 0.04, 0.65, 0.2),    # the check starts while the button is down
          (800, 0.25, 0.04, 0.06, 1.5),    # a slow press
          (800, 0.25, 0.04, 1.5, 0.12)]    # typed, waited for the answer, then pressed
# The existing file's button shares the form, so a few presses on it are enough
ON_UPDATE = [(1400, 0.25, 0.04, 0.06, 0.12), (800, 0.75, 0.4, 0.06, 0.12),
             (800, 0.25, 0.04, 0.65, 0.2)]

# --control: the page as it was when presses and clicks were lost (the repository
# checked on leaving its field, the answer drawn at once whatever was being pressed,
# no height kept for the lines, the second line empty until a repository is known),
# and with a password-type token field. Each pair is (what the page has now, what it
# had). The page is one that says a token is remembered, as every page here does.
OLD_BEHAVIOR = (
    ("  function hold() { holdUntil = Date.now() + 3000; }", "  function hold() {}"),
    ("  function reserve(on) { o.status.style.minHeight = o.access.style.minHeight = "
     "on ? '1.5em' : ''; }", "  function reserve(on) {}"),
    ("  o.repo.addEventListener('input', function () {\n"
     "    clearTimeout(timer);\n"
     "    if (o.tok.value.trim() || o.kept()) "
     "{ timer = setTimeout(function () { check(true); }, 700); }\n"
     "  });",
     "  o.repo.addEventListener('change', function () "
     "{ if (o.tok.value.trim() || o.kept()) { check(false); } });"),
    # The lines of a page with a token remembered have their height from the server
    ("; min-height:1.5em", ""),
    ("sayAccess('Which repositories it can read depends on the access it was given.');",
     "sayAccess('');"),
    ("type='text' name='token'", "type='password' name='token'"),
)


class Unusable(Exception):
    ''' The probe could not be run, which says nothing about the pages '''


class Chrome:
    ''' A headless Chrome driven over its debugging pipe: it reads commands on file
        descriptor 3 and writes answers on 4, each a JSON message ending in a NUL. '''
    def __init__(self, binary, profile):
        read_end, self.commands = os.pipe()
        self.answers, write_end = os.pipe()
        # Chrome's two ends go above 4 first, so that putting one of them in place
        # cannot overwrite the other.
        theirs = [fcntl.fcntl(end, fcntl.F_DUPFD_CLOEXEC, 10) for end in (read_end, write_end)]
        os.close(read_end)
        os.close(write_end)
        # A developer's shell often holds tokens. Chrome gets none of them.
        environment = {name: os.environ[name] for name in ('PATH', 'HOME', 'TMPDIR', 'LANG')
                       if name in os.environ}
        self.pid = os.posix_spawn(
            binary, [binary, '--headless=new', '--remote-debugging-pipe',
                     f'--user-data-dir={profile}', '--no-first-run',
                     '--no-default-browser-check', '--disable-gpu', 'about:blank'],
            environment,
            file_actions=[(os.POSIX_SPAWN_DUP2, theirs[0], 3),
                          (os.POSIX_SPAWN_DUP2, theirs[1], 4),
                          (os.POSIX_SPAWN_OPEN, 1, os.devnull, os.O_WRONLY, 0),
                          (os.POSIX_SPAWN_OPEN, 2, os.devnull, os.O_WRONLY, 0)])
        for end in theirs:
            os.close(end)
        self.buffer, self.count, self.session = b'', 0, None
        try:
            pages = [target for target in self.call('Target.getTargets')['targetInfos']
                     if target['type'] == 'page']
            target = pages[0]['targetId'] if pages \
                else self.call('Target.createTarget', url='about:blank')['targetId']
            self.session = self.call('Target.attachToTarget', targetId=target,
                                     flatten=True)['sessionId']
            self.call('Page.enable')
        except Unusable:
            self.close()                # no browser is left running behind an error
            raise

    def _read(self):
        while b'\0' not in self.buffer:
            if not select.select([self.answers], [], [], 30)[0]:
                raise Unusable('Chrome stopped answering')
            data = os.read(self.answers, 65536)
            if not data:
                raise Unusable('Chrome went away')
            self.buffer += data
        message, _, self.buffer = self.buffer.partition(b'\0')
        return json.loads(message)

    def call(self, method, **params):
        ''' One DevTools command, and its result '''
        self.count += 1
        message = {'id': self.count, 'method': method, 'params': params}
        if self.session:
            message['sessionId'] = self.session
        os.write(self.commands, json.dumps(message).encode() + b'\0')
        while True:
            answer = self._read()
            if answer.get('id') == self.count:      # anything else is an event
                if 'error' in answer:
                    raise Unusable(f"{method}: {answer['error'].get('message')}")
                return answer.get('result', {})

    def evaluate(self, expression):
        ''' The value of a JavaScript expression in the page '''
        out = self.call('Runtime.evaluate', expression=expression, returnByValue=True)
        if 'exceptionDetails' in out:
            raise Unusable(f"the page could not run {expression[:60]!r}: "
                           f"{out['exceptionDetails'].get('text')}")
        return out['result'].get('value')

    def wait_for(self, expression, what, seconds=20):
        ''' Wait until a JavaScript expression holds in the page '''
        until = time.time() + seconds
        while time.time() < until:
            if self.evaluate(f'!!({expression})'):
                return
            time.sleep(0.05)
        raise Unusable(f'{what} (waited {seconds} seconds). The page takes its styles '
                       'and scripts from CDNs: is the network reachable?')

    def close(self):
        ''' Ask Chrome to quit, and make sure that it has '''
        self.session = None
        try:
            self.call('Browser.close')
        except (Unusable, OSError):
            pass
        for end in (self.commands, self.answers):
            os.close(end)
        for _ in range(50):
            if os.waitpid(self.pid, os.WNOHANG)[0]:
                return
            time.sleep(0.1)
        os.kill(self.pid, signal.SIGKILL)
        os.waitpid(self.pid, 0)


def find_chrome(named):
    ''' The Chrome to drive: the one named, else the first found in a usual place '''
    for candidate in ([named] if named else CHROMES):
        found = candidate if os.path.isfile(candidate) else shutil.which(candidate)
        if found:
            return found
    raise Unusable(f'{named} is not there' if named else
                   'no Chrome or Chromium found: name one with --chrome or CHROME')


def serve(patch):
    ''' The builder's pages on a local port, in the site's own templates, with the
        page tests' fake GitHub behind them.
        Keyword arguments:
          patch: a pytest MonkeyPatch, which undoes the faking afterwards
        Returns:
          (the pages' Site, the address of /cff, the switches a run sets, the server)
    '''
    try:
        # pylint: disable=import-outside-toplevel
        importlib.import_module('conftest')     # stands in for what a bare checkout lacks
        import flask
        from werkzeug.serving import make_server
        import test_cff_pages as pages
    except (ImportError, pytest.skip.Exception) as err:
        raise Unusable(f'the page tests cannot be loaded here: {err}') from err
    # delay: seconds before a token check is answered. old: serve the old behavior.
    switches = {'delay': 0.0, 'old': False}
    app = flask.Flask(__name__, template_folder=str(ROOT / 'api' / 'templates'),
                      static_folder=str(ROOT / 'api' / 'static'))

    @app.before_request
    def slow_token_check():             # pylint: disable=unused-variable
        if flask.request.path == '/cff_token_status':
            time.sleep(switches['delay'])

    def render(name, **values):
        if switches['old']:
            for now, then in OLD_BEHAVIOR:
                values['html'] = values['html'].replace(now, then)
        return flask.render_template(name, **values)

    site = pages.make_site(patch, app=app, render_template=render,
                           generate_navbar=lambda active: '')
    logging.getLogger('werkzeug').setLevel(logging.ERROR)     # no line per request
    server = make_server('127.0.0.1', 0, app, threaded=True)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return site, f'http://127.0.0.1:{server.server_port}/cff', switches, server


def open_page(chrome, address, width):
    ''' A fresh /cff at a window width, once its remembered token has been checked '''
    chrome.call('Emulation.setDeviceMetricsOverride', width=width, height=2000,
                deviceScaleFactor=1, mobile=False)
    # Leave the page first: the same address again might not load it anew
    chrome.call('Page.navigate', url='about:blank')
    time.sleep(0.15)
    chrome.call('Page.navigate', url=address)
    chrome.wait_for(SETTLED, 'the page did not load and settle')
    time.sleep(0.2)


def press(chrome, address, switches, case, label):
    ''' Type a repository, then press one of the form's buttons with the mouse.
        Returns:
          How far the button moved while it was down, how far by the end, and
          whether the form was sent
    '''
    part, delay, wait, held = case[1:]
    button = f"document.getElementById('{BUTTONS[label]}')"
    look = LOOK % BUTTONS[label]
    switches['delay'] = delay
    open_page(chrome, address, case[0])
    chrome.evaluate(f"{button}.scrollIntoView({{block: 'center'}});"
                    "document.getElementById('repo').focus({preventScroll: true}); true")
    chrome.call('Input.insertText', text=REPO)
    time.sleep(wait)
    start = chrome.evaluate(look)
    at = {'x': start['left'] + start['width'] / 2, 'y': start['top'] + start['height'] * part}
    # The press must start on the button itself, or the run says nothing
    if not chrome.evaluate(f"document.elementFromPoint({at['x']}, {at['y']}) === {button}"):
        raise Unusable(f"the {label} button is not under the pointer (its top is at "
                       f"{start['top']:.0f} px)")
    chrome.call('Input.dispatchMouseEvent', type='mouseMoved', **at)
    chrome.call('Input.dispatchMouseEvent', type='mousePressed', button='left',
                clickCount=1, **at)
    time.sleep(held)
    down = chrome.evaluate(look)
    chrome.call('Input.dispatchMouseEvent', type='mouseReleased', button='left',
                clickCount=1, **at)
    time.sleep(0.9)
    end = chrome.evaluate(look)
    if end['typed'] != REPO:
        raise Unusable(f"the repository field holds {end['typed']!r}, not {REPO!r}")
    return {'moved': round(down['top'] - start['top']),
            'after': round(end['top'] - start['top']), 'sent': end['sent'] == 1}


def lost_presses(chrome, address, switches, cases, label='Build CITATION.cff'):
    ''' Press a button once per case, saying what happened.
        Returns:
          The number of presses that were lost or during which the button moved
    '''
    print(f'Presses on {label}:')
    bad = 0
    for case in cases:
        width, part, delay, wait, held = case
        got = press(chrome, address, switches, case, label)
        bad += not got['sent'] or got['moved'] != 0
        print(f"  {width:>4} px wide, {'upper' if part < 0.5 else 'lower'} part, "
              f"answer after {delay * 1000:>3.0f} ms, pressed {wait * 1000:>4.0f} ms after "
              f"typing, held {held * 1000:>4.0f} ms: button moved {got['moved']:>2} px "
              f"while down, {got['after']:>2} px by the end; "
              f"{'sent' if got['sent'] else 'LOST'}")
    return bad


def open_file_page(chrome, address, width):
    ''' The page about an existing file, reached as a user reaches it: from a fresh
        /cff, by sending its form. Ready once its remembered token has been checked. '''
    open_page(chrome, address, width)
    chrome.evaluate(TO_FILE)
    time.sleep(0.5)                     # the first page is gone before anything is asked
    chrome.wait_for(SETTLED_FILE, 'the page about an existing file did not load and settle')
    time.sleep(0.2)


def click_below(chrome, address, switches, case):
    ''' Type a token by hand, then click once on something below the token lines.
        Keyword arguments:
          case: the page ('first' or 'file'), a selector for what is clicked, and the
                seconds until the token check is answered
        Returns:
          How far the thing moved while the mouse was down, and the clicks it got
    '''
    where, selector, delay = case
    spot = SPOT % json.dumps(selector)
    switches['delay'] = delay
    (open_file_page if where == 'file' else open_page)(chrome, address, 1400)
    # The remembered token is forgotten: the lines empty and give up their height, as
    # on a page where no token has been entered yet
    chrome.evaluate("document.getElementById('cff_forget').click(); true")
    chrome.wait_for(FORGOTTEN, 'Forget did not forget the token')
    chrome.evaluate(WATCH % json.dumps(selector))
    chrome.call('Input.insertText', text=TYPED)
    time.sleep(0.1)
    start = chrome.evaluate(spot)
    if not start['on']:
        raise Unusable(f'{selector} is not under the pointer on the {where} page (its top '
                       f"is at {start['top']:.0f} px)")
    at = {'x': start['x'], 'y': start['y']}
    chrome.call('Input.dispatchMouseEvent', type='mouseMoved', **at)
    chrome.call('Input.dispatchMouseEvent', type='mousePressed', button='left',
                clickCount=1, **at)
    time.sleep(0.12)
    down = chrome.evaluate(spot)
    chrome.call('Input.dispatchMouseEvent', type='mouseReleased', button='left',
                clickCount=1, **at)
    time.sleep(0.8)
    return {'moved': round(down['top'] - start['top']),
            'clicks': chrome.evaluate(spot)['clicks']}


def lost_clicks(chrome, address, switches):
    ''' Click each thing below the token lines once, straight after typing a token,
        saying what happened.
        Returns:
          The number of clicks that were lost or during which the thing moved
    '''
    print('Clicks below the token, straight after typing one:')
    bad = 0
    for where, selector, name in BELOW_TOKEN:
        for delay in (0.04, 0.4):
            got = click_below(chrome, address, switches, (where, selector, delay))
            bad += got['clicks'] != 1 or got['moved'] != 0
            print(f"  {where:>5} page, {name}, answer after {delay * 1000:>3.0f} ms: moved "
                  f"{got['moved']:>2} px while down; "
                  f"{'clicked' if got['clicks'] == 1 else 'LOST'}")
    return bad


def picture(chrome, folder, name):
    ''' Save a picture of the token field '''
    if not folder:
        return
    top = chrome.evaluate("document.getElementById('cff_token').getBoundingClientRect().top"
                          " + window.scrollY")
    shot = chrome.call('Page.captureScreenshot', format='png', captureBeyondViewport=True,
                       clip={'x': 0, 'y': max(0, top - 60), 'width': 800, 'height': 200,
                             'scale': 1})
    (folder / f'{name}.png').write_bytes(base64.b64decode(shot['data']))


def token_fields(chrome, address, folder):
    ''' Read the token field as Chrome renders it.
        Returns:
          What is wrong with it: a list, empty when nothing is
    '''
    wrong = []

    def look(when, holding, only=None):
        for field in chrome.evaluate(FIELDS):
            if only and field['id'] != only:
                continue
            for said, good in (
                    (f"is a {field['type']} field, not a text field", field['type'] == 'text'),
                    (f"does not hide what it holds (-webkit-text-security: {field['hidden']})",
                     field['hidden'] == 'disc'),
                    ("hides its placeholder too", field['placeholder'] == 'none'),
                    (f"holds {field['length']} characters, not {holding}",
                     field['length'] == holding),
                    ("is not sent with its form", field['sent'])):
                if not good:
                    wrong.append(f"{field['id']} {said} ({when})")
        count = chrome.evaluate("document.querySelectorAll('input[type=password]').length")
        if count:
            wrong.append(f'the page has {count} password-type field(s) ({when})')

    open_page(chrome, address, 1100)
    # A remembered token is not in the field: the field is empty, and says it can stay so
    look('with a remembered token', 0)
    picture(chrome, folder, 'token_remembered')
    chrome.evaluate("document.getElementById('cff_forget').click(); true")
    chrome.wait_for(FORGOTTEN, 'Forget did not forget the token')
    chrome.evaluate("document.getElementById('cff_token').focus(); true")
    picture(chrome, folder, 'token_empty')
    chrome.call('Input.insertText', text=TYPED)
    time.sleep(0.3)
    look('typed by hand', len(TYPED), only='cff_token')
    picture(chrome, folder, 'token_typed')
    return wrong


def kept_cookie(chrome, address):
    ''' The remembered token's cookie as Chrome holds it, or None '''
    for cookie in chrome.call('Network.getCookies', urls=[address])['cookies']:
        if cookie['name'] == 'dis_cff_token':
            return cookie
    return None


def remembered_token(chrome, address, site, token, seed):
    ''' Look for a remembered token everywhere a page could find it, then see what is
        left of it once someone else has signed in.
        Keyword arguments:
          site: the pages' Site, whose person is who is signed in
          token: the token that is remembered
          seed: what puts the token in the browser's storage before each page, as an
                earlier page left it (the identifier Chrome gave that script)
        Returns:
          What is wrong: a list, empty when nothing is
    '''
    wrong = []

    def expect(good, said):
        if not good:
            wrong.append(said)

    def reach(when):
        got = chrome.evaluate(REACH % json.dumps(token))
        expect(got['field'] == 0 and got['sent'] == '', f'the token field is not empty ({when})')
        expect(not got['inPage'], f'the token is in the page ({when})')
        expect(not got['cookie'], f'a script can see the cookie ({when})')
        expect(not got['stored'], f"the token is in the browser's storage ({when})")
        return got

    open_page(chrome, address, 1100)
    got = reach('remembered')
    expect(got['says'].startswith('A token is remembered') and got['ticked'],
           'the page does not say that a token is remembered')
    cookie = kept_cookie(chrome, address)
    expect(cookie is not None, 'Chrome holds no cookie for the remembered token')
    if cookie:
        expect(cookie['httpOnly'], 'the cookie is not HttpOnly')
        expect(cookie.get('sameSite') == 'Lax', f"the cookie is SameSite={cookie.get('sameSite')}")
        expect(token not in cookie['value'], 'the cookie holds the token as it was typed')
    # The form goes without a token, and the server uses the one it can open: the page
    # about a file comes back still saying that one is remembered
    open_file_page(chrome, address, 1100)
    reach('on the page about a file')
    # Someone else signs in to DIS on this browser. Their page knows of no token, and
    # the first person's copy is taken off the browser.
    owner, site.person = site.person, {'_id': 'someone else at the same browser'}
    try:
        chrome.call('Page.navigate', url='about:blank')
        time.sleep(0.15)
        # Nothing puts the token back in the storage from here on
        chrome.call('Page.removeScriptToEvaluateOnNewDocument', identifier=seed)
        chrome.call('Page.navigate', url=address)
        chrome.wait_for("document.readyState === 'complete' && !!document.getElementById("
                        "'cff_token')", 'the page did not load for someone else')
        time.sleep(0.5)
        got = reach('for someone else')
        expect(got['says'] == 'github_pat_...' and not got['ticked'],
               'someone else is told that a token is remembered')
        expect(kept_cookie(chrome, address) is None,
               "someone else's sign-in left the first person's cookie on the browser")
    finally:
        site.person = owner
    return wrong


def old_behavior(site, switches, token):
    ''' --control: have the pages served as they were (OLD_BEHAVIOR) '''
    # A page that says a token is remembered, as the ones Chrome gets will
    site.client.post('/cff_token_keep', data={'token': token})
    page = site.get('/cff')
    gone = [now for now, _ in OLD_BEHAVIOR if now not in page]
    if gone:
        raise Unusable('--control cannot put the old behavior back. The page no '
                       'longer contains:\n  ' + '\n  '.join(gone))
    switches['old'] = True


def checks(args, folder):
    ''' Serve the pages, start Chrome and make the checks.
        Returns:
          (the number of bad presses, the number of bad clicks below the token, what
           is wrong with the token fields, what is wrong with a remembered token)
    '''
    binary = find_chrome(args.chrome or os.environ.get('CHROME'))
    patch = pytest.MonkeyPatch()
    chrome = server = None
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as profile:
        try:
            site, address, switches, server = serve(patch)
            token = sys.modules['test_cff_pages'].USER_TOKEN
            if args.control:
                old_behavior(site, switches, token)
            chrome = Chrome(binary, profile)
            chrome.call('Page.addScriptToEvaluateOnNewDocument', source=COUNT_SUBMITS)
            seed = chrome.call('Page.addScriptToEvaluateOnNewDocument',
                               source=REMEMBER % json.dumps(token))['identifier']
            bad = lost_presses(chrome, address, switches,
                               PRESSES if args.control else PRESSES + SLOWER)
            if not args.control:
                bad += lost_presses(chrome, address, switches, ON_UPDATE,
                                    'Update CITATION.cff')
            lost = lost_clicks(chrome, address, switches)
            switches['delay'] = 0.04
            # The remembered token last: that ends with nothing putting it back
            return (bad, lost, token_fields(chrome, address, folder),
                    [] if args.control
                    else remembered_token(chrome, address, site, token, seed))
        finally:
            if chrome:
                chrome.close()
            if server:
                server.shutdown()
            patch.undo()


def run(args):
    ''' Make the checks and say how they went.
        Returns:
          The exit status
    '''
    folder = Path(args.screenshots).resolve() if args.screenshots else None
    if folder:
        folder.mkdir(parents=True, exist_ok=True)
    bad, lost, wrong, kept = checks(args, folder)
    print('Token field:')
    for line in wrong or ['a text field, contents hidden, placeholder readable, value sent']:
        print(f'  {line}')
    if folder:
        print(f'  pictures are in {folder}')
    if not args.control:
        print('Remembered token:')
        for line in kept or ['in a cookie no script can read, nowhere in the page or the '
                             "browser's storage, and gone for someone else"]:
            print(f'  {line}')
    if args.control:
        print('\nControl, with the old behavior put back:')
        print(f"  lost presses: {'seen' if bad else 'NOT SEEN'}")
        print(f"  lost clicks below the token: {'seen' if lost else 'NOT SEEN'}")
        print(f"  a password-type token field: {'seen' if wrong else 'NOT SEEN'}")
        return 0 if bad and lost and wrong else 1
    print(f"\n{'FAILED' if bad or lost or wrong or kept else 'Passed'}: {bad} bad press(es), "
          f"{lost} bad click(s) below the token, {len(wrong)} token field problem(s), "
          f"{len(kept)} remembered token problem(s)")
    return 1 if bad or lost or wrong or kept else 0


def main():
    ''' Returns: the exit status (2 when the probe could not be run) '''
    parser = argparse.ArgumentParser(
        description='Check the CITATION.cff builder in a real (headless) Chrome.')
    parser.add_argument('--control', action='store_true',
                        help='put the old behavior back and pass only if the checks fail')
    parser.add_argument('--screenshots', metavar='DIR',
                        help='save pictures of the token field in DIR')
    parser.add_argument('--chrome', metavar='PATH',
                        help='the Chrome or Chromium to use (default: CHROME, then the '
                             'usual places)')
    try:
        return run(parser.parse_args())
    except Unusable as err:
        print(f'Could not run: {err}', file=sys.stderr)
        return 2


if __name__ == '__main__':
    sys.exit(main())
