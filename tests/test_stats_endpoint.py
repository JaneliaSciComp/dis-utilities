''' /stats says when the worker started, and how long ago that was.

    Two settings hold a start. STARTDT is set once, when the module loads, and
    is when this worker process started. START_TIME is set by before_request on
    every request, to time the response (it becomes rest.elapsed_time). /stats
    printed the second one as start_time, so the field read as the time of the
    request: on a worker that had been up for hours it matched current_time to
    the second, while the uptime beside it was right.

    The view is extracted with ast rather than imported (dis_responder needs
    Flask, a config file and a database).
'''

import ast
import os
import re
import socket
import sys
from datetime import datetime, timedelta
from pathlib import Path
from time import time
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[1]
SOURCE = (ROOT / 'api' / 'dis_responder.py').read_text(encoding='utf-8')
_FUNCS = {n.name: n for n in ast.parse(SOURCE).body if isinstance(n, ast.FunctionDef)}
FORMAT = '%Y-%m-%d %H:%M:%S'


def _source(name):
    return ast.get_source_segment(SOURCE, _FUNCS[name])


def _worker(started):
    ''' The stats view of a worker that started at the given time. What it
        reports about the database and the installed packages is left out. '''
    app = SimpleNamespace(config={'STARTDT': started, 'START_TIME': time(),
                                  'LAST_TRANSACTION': time(), 'COUNTER': 0,
                                  'ENDPOINTS': {}})
    namespace = {'app': app, 'time': time, 'datetime': datetime, 'os': os,
                 'socket': socket, 'sys': sys, '__version__': '0.0.0',
                 'initialize_result': lambda: {'rest': {}},
                 'generate_response': lambda result: result,
                 '_dependency_versions': dict, '_database_health': dict}
    exec(_source('stats'), namespace)                          # pylint: disable=W0122
    return app, namespace['stats']


def _request(app, view, arrived=None):
    ''' One request to /stats. before_request runs first and restarts the
        response timer, which is all it does that the view can see. '''
    app.config['START_TIME'] = time() if arrived is None else arrived
    return view()['stats']


def test_the_two_starts_are_still_set_where_these_tests_assume():
    ''' The premise: one start for the process, set at import, and one for the
        request, set by the hook. If either moves, the tests below prove less
        than they appear to. '''
    assert '\napp.config["STARTDT"] = datetime.now()\n' in SOURCE
    assert SOURCE.count('app.config["STARTDT"] =') == 1
    assert 'app.config["START_TIME"] = time()' in _source('before_request')


def test_the_start_time_is_when_the_worker_started():
    ''' STARTDT, formatted, and nothing else. '''
    app, view = _worker(datetime(2026, 12, 3, 17, 43, 17))
    assert _request(app, view)['start_time'] == '2026-12-03 17:43:17'


def test_the_start_time_does_not_move_from_one_request_to_the_next():
    ''' The fault this file is for: each request restarted the clock that
        start_time was read from. '''
    app, view = _worker(datetime(2026, 12, 3, 17, 43, 17))
    first = _request(app, view, arrived=time())
    later = _request(app, view, arrived=time() + 3600)
    assert first['start_time'] == later['start_time'] == '2026-12-03 17:43:17'


def test_start_time_and_uptime_describe_the_same_moment():
    ''' The two fields sit side by side, so one must be the other counted back
        from now. They disagreed by the whole uptime. '''
    ago = timedelta(hours=2, minutes=44, seconds=9)
    started = datetime.now().replace(microsecond=0) - ago
    stats = _request(*_worker(started))
    assert stats['start_time'] == started.strftime(FORMAT)
    hours, minutes, seconds = stats['uptime'].split(':')
    uptime = timedelta(hours=int(hours), minutes=int(minutes), seconds=float(seconds))
    assert ago <= uptime < ago + timedelta(seconds=30)


def test_the_view_does_not_read_the_response_timer():
    ''' START_TIME has one reader, generate_response, which turns it into
        elapsed_time. A second reader is how the two starts got confused. '''
    assert 'START_TIME' not in ''.join(line for line in _source('stats').splitlines()
                                       if not line.lstrip().startswith('#'))
    assert 'app.config["START_TIME"]' in _source('generate_response')


def test_the_api_schema_says_what_start_time_is():
    ''' The published schema gave the field a type and no meaning. '''
    assert re.search(r'"start_time": \{"type": "string",\s*'
                     r'"description": "When this worker process started', SOURCE)
