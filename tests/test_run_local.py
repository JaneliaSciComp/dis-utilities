''' The local launcher, api/run_local.sh.

    It exists so that a developer's machine runs the application the way
    production does, signing in through orcid.org itself. These tests run the
    real script with a stand-in for gunicorn that records the environment and
    the arguments it was started with, so nothing is served and nothing is
    sent anywhere.

    What they pin is what would be expensive to get wrong:
      - the registry is production unless somebody says otherwise
      - orcid.org is always told to come back to THIS machine, even when the
        shell carries production's callback (which would otherwise send a
        local sign-in to the live site)
      - the server is HTTPS, because orcid.org redirects to nothing else
'''

import os
import shlex
import shutil
import stat
import subprocess
import sys
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / 'api' / 'run_local.sh'

# What the stand-in writes: the settings the application reads, then one line
# per argument.
RECORDED = ('DIS_ORCID_ENV', 'DIS_ORCID_REDIRECT_URI', 'DIS_PROXY_HOPS', 'DIS_REQUIRE_SIGNIN',
            'DIS_ALLOW_HTTP_SESSION', 'DIS_SESSION_SECRET', 'ORCID_CLIENT_ID',
            'ORCID_CLIENT_SECRET')
FAKE_GUNICORN = '#!/bin/sh\n{\n' \
                + ''.join(f'  echo "env {name}=${{{name}-<unset>}}"\n' for name in RECORDED) \
                + '  echo "cwd $PWD"\n' \
                + '  for arg in "$@"; do echo "arg $arg"; done\n' \
                + '} > "$RUN_LOCAL_RECORD"\n'

pytestmark = pytest.mark.skipif(shutil.which('openssl') is None or shutil.which('sh') is None,
                                reason="needs sh and openssl")


@pytest.fixture(name='rig', scope='module')
def fixture_rig(tmp_path_factory):
    ''' A virtual environment whose gunicorn only takes notes, and a folder for
        the certificate so that it is made once for the whole module.
    '''
    base = tmp_path_factory.mktemp('run_local')
    bindir = base / 'venv' / 'bin'
    bindir.mkdir(parents=True)
    gunicorn = bindir / 'gunicorn'
    gunicorn.write_text(FAKE_GUNICORN, encoding='ascii')
    gunicorn.chmod(0o755)
    python = bindir / 'python'
    python.write_text(f'#!/bin/sh\nexec {shlex.quote(sys.executable)} "$@"\n', encoding='utf-8')
    python.chmod(0o755)
    return {"base": base, "venv": base / 'venv', "tls": base / 'tls',
            "record": base / 'record.txt'}


def launch(rig, cwd=None, drop=(), **settings):
    ''' Run the launcher with no terminal; return (process, env dict, argument list) '''
    env = {"PATH": os.environ['PATH'], "HOME": str(rig['base']),
           "DIS_VENV": str(rig['venv']), "DIS_LOCAL_TLS": str(rig['tls']),
           "RUN_LOCAL_RECORD": str(rig['record'])}
    env.update(settings)
    for name in drop:
        env.pop(name, None)
    rig['record'].unlink(missing_ok=True)
    done = subprocess.run(['sh', str(SCRIPT)], env=env, cwd=cwd, stdin=subprocess.DEVNULL,
                          capture_output=True, text=True, check=False, timeout=120)
    seen, args = {}, []
    if rig['record'].exists():
        for line in rig['record'].read_text(encoding='utf-8').splitlines():
            kind, _, rest = line.partition(' ')
            if kind == 'env':
                name, _, value = rest.partition('=')
                seen[name] = value
            elif kind == 'cwd':
                seen['cwd'] = rest
            elif kind == 'arg':
                args.append(rest)
    return done, seen, args


CLIENT = {"ORCID_CLIENT_ID": "APP-PLACEHOLDER", "ORCID_CLIENT_SECRET": "placeholder"}


@pytest.mark.parametrize('shell', ['sh', 'bash', 'dash', 'zsh'])
def test_the_script_is_plain_sh(shell):
    ''' Started as "sh run_local.sh" or directly, whatever sh is on the machine:
        a zsh-only prompt, for one, quietly reads nothing under bash.
    '''
    if shutil.which(shell) is None:
        pytest.skip(f"{shell} is not installed")
    done = subprocess.run([shell, '-n', str(SCRIPT)], capture_output=True, text=True, check=False)
    assert done.returncode == 0, done.stderr


def test_a_local_run_signs_in_against_production_orcid(rig):
    done, seen, _ = launch(rig, **CLIENT)
    assert done.returncode == 0, done.stderr
    assert seen['DIS_ORCID_ENV'] == 'production'
    assert 'ORCID sign-in: production' in done.stdout


def test_an_empty_registry_setting_still_means_production(rig):
    _, seen, _ = launch(rig, DIS_ORCID_ENV='', **CLIENT)
    assert seen['DIS_ORCID_ENV'] == 'production'


def test_the_registry_can_be_named_on_purpose(rig):
    _, seen, _ = launch(rig, DIS_ORCID_ENV='sandbox', **CLIENT)
    assert seen['DIS_ORCID_ENV'] == 'sandbox'


def test_orcid_is_always_sent_back_to_this_machine(rig):
    ''' A shell set up "like production" carries production's callback. Passed
        through, a local sign-in would be returned to the live site.
    '''
    _, seen, _ = launch(rig, DIS_ORCID_REDIRECT_URI='https://dis.int.janelia.org/login/orcid/callback',
                        **CLIENT)
    assert seen['DIS_ORCID_REDIRECT_URI'] == 'https://127.0.0.1:5000/login/orcid/callback'


def test_another_port_gets_its_own_callback(rig):
    _, seen, args = launch(rig, PORT='5010', **CLIENT)
    assert seen['DIS_ORCID_REDIRECT_URI'] == 'https://127.0.0.1:5010/login/orcid/callback'
    assert args[args.index('--bind') + 1] == '127.0.0.1:5010'


def test_it_serves_https_on_the_loopback_address_only(rig):
    _, seen, args = launch(rig, **CLIENT)
    assert args[args.index('--bind') + 1] == '127.0.0.1:5000'
    cert = Path(args[args.index('--certfile') + 1])
    key = Path(args[args.index('--keyfile') + 1])
    assert cert.parent == rig['tls'] and cert.stat().st_size and key.stat().st_size
    assert stat.S_IMODE(key.stat().st_mode) == 0o600
    assert args[-1] == 'dis_responder:app'
    assert Path(seen['cwd']).resolve() == SCRIPT.parent.resolve()


def test_the_certificate_names_the_address_it_serves(rig):
    launch(rig, **CLIENT)
    shown = subprocess.run(['openssl', 'x509', '-in', str(rig['tls'] / 'cert.pem'), '-noout',
                            '-text'], capture_output=True, text=True, check=True).stdout
    assert 'IP Address:127.0.0.1' in shown


def test_the_certificate_is_made_once_and_kept(rig):
    launch(rig, **CLIENT)
    first = (rig['tls'] / 'cert.pem').read_bytes()
    launch(rig, **CLIENT)
    assert (rig['tls'] / 'cert.pem').read_bytes() == first


def test_the_key_is_kept_out_of_the_checkout(rig):
    ''' Left to itself the launcher keeps the certificate under the home
        folder, where it cannot be committed or copied into an image.
    '''
    _, _, args = launch(rig, drop=('DIS_LOCAL_TLS',), **CLIENT)
    key = Path(args[args.index('--keyfile') + 1])
    assert key == rig['base'] / '.dis-local' / 'tls' / 'key.pem'
    assert stat.S_IMODE(key.parent.stat().st_mode) == 0o700
    assert stat.S_IMODE(key.stat().st_mode) == 0o600


def test_a_relative_environment_is_found_from_where_the_command_was_typed(rig):
    ''' README's "DIS_VENV=my_venv ./run_local.sh". The server is started from
        the api directory, so a relative path has to be pinned down first.
    '''
    done, _, args = launch(rig, cwd=rig['base'], DIS_VENV='venv', DIS_LOCAL_TLS='tls', **CLIENT)
    assert done.returncode == 0, done.stderr
    assert Path(args[args.index('--certfile') + 1]).is_absolute()
    assert Path(args[args.index('--certfile') + 1]).resolve() == (rig['tls'] / 'cert.pem').resolve()


def test_workers_are_not_forked_from_a_threaded_master(rig):
    ''' gunicorn's control socket is a thread in its master process. On macOS a
        worker forked after that thread starts is killed the first time it
        opens a connection, so every restart after an edit ended in a crash loop.
    '''
    _, _, args = launch(rig, **CLIENT)
    assert '--reload' in args and '--no-control-socket' in args
    assert args[args.index('--worker-class') + 1] == 'gthread'


def test_a_template_edit_restarts_the_worker_too(rig):
    _, _, args = launch(rig, **CLIENT)
    watched = {Path(args[i + 1]).name for i, arg in enumerate(args) if arg == '--reload-extra-file'}
    assert {'base.html', 'error.html', 'general.html'} <= watched


def test_the_session_cookie_stays_secure(rig):
    ''' The plain-HTTP switch a shell may carry is dropped: over HTTPS the
        cookie can be Secure, as it is in production.
    '''
    _, seen, _ = launch(rig, DIS_ALLOW_HTTP_SESSION='1', **CLIENT)
    assert seen['DIS_ALLOW_HTTP_SESSION'] == '<unset>'


def test_no_proxy_is_assumed_and_the_open_pages_stay_open(rig):
    _, seen, _ = launch(rig, **CLIENT)
    assert (seen['DIS_PROXY_HOPS'], seen['DIS_REQUIRE_SIGNIN']) == ('0', '0')


def test_a_session_secret_from_the_shell_is_used_as_given(rig):
    done, seen, _ = launch(rig, DIS_SESSION_SECRET='kept-as-given', **CLIENT)
    assert seen['DIS_SESSION_SECRET'] == 'kept-as-given'
    assert 'DIS_SESSION_SECRET is not set' not in done.stdout


def test_a_missing_session_secret_is_made_for_the_run_and_said(rig):
    done, seen, _ = launch(rig, **CLIENT)
    assert len(seen['DIS_SESSION_SECRET']) == 64
    assert int(seen['DIS_SESSION_SECRET'], 16) >= 0
    assert 'DIS_SESSION_SECRET is not set' in done.stdout
    # Never shown: a secret printed to a terminal ends up in scrollback.
    assert seen['DIS_SESSION_SECRET'] not in done.stdout + done.stderr


def test_the_client_secret_is_never_printed(rig):
    done, seen, _ = launch(rig, ORCID_CLIENT_ID='APP-PLACEHOLDER',
                           ORCID_CLIENT_SECRET='do-not-show-this')
    assert seen['ORCID_CLIENT_SECRET'] == 'do-not-show-this'
    assert 'do-not-show-this' not in done.stdout + done.stderr


def test_without_a_client_it_runs_and_says_orcid_is_off(rig):
    ''' No terminal here, so nothing is asked: the run goes ahead with the
        password form alone and says so, instead of waiting for input.
    '''
    done, seen, args = launch(rig)
    assert done.returncode == 0, done.stderr
    assert 'ORCID sign-in: off' in done.stdout
    assert 'ORCID client ID (' not in done.stdout
    # Exporting a name that was never set leaves it out of the environment.
    assert seen['ORCID_CLIENT_ID'] in ('', '<unset>')
    assert args[-1] == 'dis_responder:app'


def test_half_a_client_is_treated_as_none(rig):
    done, _, _ = launch(rig, ORCID_CLIENT_ID='APP-PLACEHOLDER')
    assert 'ORCID sign-in: off' in done.stdout


def test_a_missing_environment_is_explained(rig, tmp_path):
    done, _, args = launch(rig, DIS_VENV=str(tmp_path))
    assert done.returncode == 1
    assert 'DIS_VENV' in done.stderr and not args
