# Restricted pages

Four pages name individual people alongside the deposits they are credited on:

| | |
|---|---|
| `/figshare_users` | `/protocolsio_users` |
| `/zenodo_users` | `/dryad_users` |

They require a sign-in. This is not secrecy — the DOIs are public and the roster
is visible elsewhere on the site — it is keeping the convenient aggregation to
the people who need it.

## How it works

Sign-in is by **ORCID iD**, and there are two ways to prove an iD is yours:

- **Through orcid.org** (`/login/orcid`), wherever it is configured (see
  [Signing in through orcid.org](#signing-in-through-orcidorg-loginorcid)). The
  person signs in at orcid.org with their own ORCID password and DIS is told the
  iD. Nobody has to be added first: anyone on the roster who passes the access
  rule below can sign in.
- **With a password assigned by DIS**, the earlier way. It needs a credential
  issued with `manage_restricted_users.py` (below).

A `@restricted` decorator on the views sends anyone without a session to
`/login`, and on to the page they asked for once they sign in. One sign-in
covers every restricted page. Signing out ends it.

What `/login` shows depends on whether sign-in through orcid.org is on:

- **On:** the page is the **Sign in with your ORCiD** button, with directions for
  anyone who has no iD yet: a link to DIS's own instructions, and nothing
  else, so that the instructions are read (there is no link straight to
  orcid.org's registration). It says a new iD reaches DIS with the overnight
  sync, and to contact DIS only if tomorrow is too late. The password form is
  a view of its own, `/login?with=password`, and the page does not mention it.
  DIS passwords are
  on their way out, and the form is kept only until the orcid.org route has
  been relied on for a while; anyone who needs it meanwhile can be given that
  address. (Beside the button it also took the page over: a browser fills it
  in with the password it saved, and the page reads as the earlier routine.)
  Setting `PASSWORD_LINK_ON_SIGNIN` in `dis_responder.py` to `True` puts a
  small link to the form back at the foot of the page.
- **Off:** the page is the password form. Here a new iD still needs DIS, for
  the password.

On every page of the site the organization is "ORCID" and an identifier it
issues is an "ORCiD" (plural "ORCiDs"). So the button reads "Sign in with your
ORCiD", and what a person types at orcid.org is their "ORCID password".

Whichever way was used, the session holds the iD and the time of the sign-in
and nothing else about the person, so `current_user()` and everything built on
it does not care which door it was.

The check lives in the application, not at the edge. Production is OpenShift,
and the route runs browser → HAProxy → Service → gunicorn with no proxy of ours
in between. The `nginx.conf` in the repository root is left over from an older
docker-compose deployment and is read by nothing.

## Who may sign in

Two conditions, both enforced at sign-in **and on every subsequent request**:

1. The ORCID iD is in the `orcid` collection.
2. The person passes the access rule:

```
(alumni is not True) or (workerType == 'Contingent Worker')
```

`alumni` means **departed** — it is set with an `alumni_date` when someone drops
out of HHMI People, and cleared when they return. So the rule admits departed
contingent workers; a former employee who came back already has the flag
cleared and counts as current staff.

Because the rule runs on every request, somebody who leaves loses access
without anyone doing anything. Equally, that flag is now a permission rather
than a description: anything that sets or clears it — including the nightly
People sync — is an access change.

## Issuing a password

Only for the password form. Where sign-in through orcid.org is on there is
nobody to add: the roster decides, and this step is not needed.

```bash
python3 utility/bin/manage_restricted_users.py --orcid 0000-0002-1825-0097 --write
```

It prompts for a password twice, hashes it, and writes to the `user_auth`
collection. **Effective immediately — no Secret edit, no deployment restart.**

It refuses to issue a password for an iD that is not in the `orcid` collection
or does not pass the access rule, so access cannot be granted to somebody the
roster does not know.

Without `--write` it reports what it would do and changes nothing.

### Other operations

```bash
manage_restricted_users.py --list                       # every sign-in record, who holds a password, last sign-in
manage_restricted_users.py --audit                      # records whose person no longer qualifies
manage_restricted_users.py --orcid <iD> --force --write # change an existing password
manage_restricted_users.py --remove <iD> --write        # delete the record, and the password with it
```

`--remove` takes access away only where the password form is the one door.
With sign-in through orcid.org on, the person can still sign in that way; what
stops them is the roster (the alumni flag, or the iD coming off their record).

`--manifold` selects the database (`prod` by default).

The tool needs only the standard library plus `jrc_common`, so it runs under any
`python3`.

## Where the credentials and sign-in records live

A `user_auth` collection, keyed by ORCID iD:

```javascript
{ orcid:      "0000-0003-3118-1636",
  password:   "scrypt:32768:8:1$...",    // only if one was issued; hash only
  created:    ISODate(...),
  updated:    ISODate(...),              // last password change
  last_login: ISODate(...),              // written by the application at each sign-in
  last_seen:  ISODate(...),              // ... and at most once a minute while in use
  photoURL:   "https://..." }            // cached from HHMI People at sign-in
```

A sign-in through orcid.org creates the document if there is none, without a
`password`. Such a document is a record of sign-ins, not a credential: it cannot
be used on the password form, and it does not count when the application asks
whether anybody has been issued a password. `/access` lists every document.

**Deliberately not a field on the `orcid` document.** `/orcid/<oid>`,
`/orcid/active`, `/orcid/works/<oid>` and `/orcidapi/<oid>` all project with
`{'_id': 0}` — which excludes the id and nothing else — so any field added to an
orcid document is published as JSON by endpoints that are open today.

When the password form is retired, remove the `password` fields, not the
collection: `last_login`, `last_seen` and the photograph are still read from it.

## Settings

`DIS_SESSION_SECRET`, from the `dis-utilities-secrets` Secret, signs the session
cookie.

**It must be identical in every replica.** The deployment runs two, and the
session is a signed cookie with no server-side store, so a per-pod value would
sign people out as the Service moved them between pods. It comes from `envFrom`,
so all pods get the same value — the failure mode only appears if someone
generates it per process.

Rotating it signs **everybody** out immediately. That is the emergency revoke.

If it is unset, the restricted pages return **503** and say so. Missing
configuration denies access rather than granting it: a page that had quietly
stopped being restricted would look exactly like one that was working. They
return 503 for the same reason when there is no way to sign in at all: ORCID
sign-in is not configured and nobody has been issued a password.

`DIS_SESSION_HOURS` is how long a sign-in lasts, counted from the sign-in: 12
when unset, or when the value is not a positive number. The session is a signed
cookie, so the server cannot end one early; past the limit it stops honoring
it and the person signs in again (logged as `Session lapsed for <iD>`). A
session with no sign-in time counts as lapsed, and every session made before
this limit existed is one of those, so the release that introduces the limit
signs everybody out once.

## Sign-in throttling

Failed sign-ins are counted in the `login_attempts` collection, per client
address and per ORCID iD, for a 15-minute window (a TTL index expires the
records; nothing sweeps them). A POST over either limit - 30 failures from one
address, 10 against one iD - gets a **429** with `Retry-After` and no password
is checked. Successes are not counted, and a successful sign-in clears that
iD's failures. If the collection is unreachable the limiter stands aside (the
password check reads the same database and fails anyway).

Sign-ins through orcid.org are counted in the same collection, by address only,
because the iD is not known until ORCID has answered. What counts is a code
ORCID would not exchange (or could not be reached to exchange), and an iD the
roster refused. An address over the limit gets the **429** before ORCID is
called, so the callback cannot be used to make this server call orcid.org
without limit. A roster that could not be read is this site's failure and is
not counted.

The client address comes through `ProxyFix`. `DIS_PROXY_HOPS` is how many
proxies in front of the server append to `X-Forwarded-For`: unset means 1 (the
OpenShift router), a load balancer that also appends makes 2, and 0 turns it
off for a server reached directly. Set too low, every caller looks like the
router and the per-address limit becomes site-wide.

Signing out is a POST (the button on `/profile`); a GET on `/logout` goes to
the profile page.

Signing out of DIS does not sign anybody out of orcid.org, whose session lives
in the same browser. Left alone, the next person to press "Sign in with your ORCiD"
there would be let straight back in as the one who had just left. So a sign-out
leaves a mark in the browser, and while the mark is there the trip to orcid.org
asks for the ORCID password again (`prompt=login`). ORCID honors that only on a
request for the `openid` scope, which is why the sign-in asks for `openid`
rather than `/authenticate`; the two grant the same thing. The next sign-in
clears the mark. It is a cookie, so it cannot bind somebody who clears the
browser's cookies, and it does nothing about the orcid.org session itself: on a
shared computer, sign out of orcid.org as well.

## Running it locally

A local run signs in the way production does: through orcid.org itself, against
the roster in the database the checkout is configured for. There is no separate
test registry to keep in step with the real one, and no test record to add to a
roster and remember to take out again.

```bash
cd api
./run_local.sh
```

`run_local.sh` serves the checkout with gunicorn on `https://127.0.0.1:5000`
with `DIS_ORCID_ENV=production`, and restarts its worker when a source file or
a template changes. Two things are needed once:

1. **The ORCID client lists the local callback** beside the production one, at
   orcid.org → Developer tools:
   `https://127.0.0.1:5000/login/orcid/callback`. ORCID accepts only HTTPS
   redirect URIs in production, which is why the local server speaks HTTPS. Its
   certificate is self-signed (made on the first run and kept in
   `~/.dis-local/tls`, outside the repository), so the browser warns once.
2. **`ORCID_CLIENT_ID` and `ORCID_CLIENT_SECRET`**, the pair production uses, in
   the shell. The script reads them from the environment, asks for them if they
   are missing, and never writes them anywhere. Without them it still runs, with
   the password form alone.

Open `https://127.0.0.1:5000`, not `localhost`: the callback is registered for
that host, the session cookie is scoped to it, and on macOS `localhost:5000` can
reach the AirPlay receiver instead of this server.

If the checkout is configured for the production database, a sign-in on a local
run is a real one: the same ORCID account, the same roster record and the same
`user_auth` document as on the live site, so it updates that person's last
sign-in there.

### Without HTTPS

`python dis_responder.py` serves plain HTTP on port 5000. That is enough for
pages that need no sign-in, and for the password form with:

```bash
export DIS_SESSION_SECRET=$(python3 -c "import secrets; print(secrets.token_hex(32))")
export DIS_ALLOW_HTTP_SESSION=1
```

`DIS_ALLOW_HTTP_SESSION=1` is the one you cannot skip. Production is HTTPS at
the router, so the cookie is marked `Secure` by default — and a `Secure` cookie
is silently discarded over plain HTTP. Without it the sign-in appears to
succeed and bounces straight back to the form with nothing in any log. The
sign-in page detects this and says so.

Sign-in through orcid.org cannot complete over plain HTTP: ORCID will not
redirect to an address that is not HTTPS.

### Testing in a browser

Browsers cache both the credential and the page, which makes a gate look broken
when it is fine, or fine when it is broken. **Use a private window**, and open a
fresh one for each check:

1. Private window → `/figshare_users` → expect `/login?next=/figshare_users`
2. **Sign in with your ORCiD** → orcid.org → lands on `/figshare_users`, not the
   home page
3. The other three now open without prompting again
4. Sign out on `/profile`, then `/figshare_users` → prompts again, and this
   time orcid.org asks for the password even though the browser is still
   signed in there

Where sign-in through orcid.org is off, or on the password view
(`/login?with=password`), step 2 is two: a wrong password stays on the form
with a warning, and the correct one lands on `/figshare_users`.

If a page opens without prompting in a *normal* window, check the server log
first. No log line means the browser served it from cache and never asked.

Note that cookies are scoped by host and **ignore the port**, so two local
instances sharing a secret share sessions — another reason the private window is
the only trustworthy check.

## Signing in through orcid.org (`/login/orcid`)

The way in that proves the iD to ORCID itself. It is off until
`ORCID_CLIENT_ID`, `ORCID_CLIENT_SECRET` and `DIS_ORCID_ENV` are all set. Where
it is on, `/login` is the **Sign in with your ORCiD** button, which goes to
`/login/orcid` carrying the page that was asked for; the password form moves to
`/login?with=password`, which the page does not link to.

```bash
export ORCID_CLIENT_ID=APP-XXXXXXXXXXXXXXXX
export ORCID_CLIENT_SECRET=...
export DIS_ORCID_ENV=production       # Required: there is no default
export DIS_ORCID_REDIRECT_URI=https://dis.int.janelia.org/login/orcid/callback   # optional
```

`DIS_ORCID_ENV` has no default on purpose. A server that does not say which
registry it trusts offers no ORCID sign-in, and logs
`ORCID sign-in is off: ...` when somebody tries.

Register the client at orcid.org/developer-tools with the callback URL above as
its redirect URI. A client can list more than one, and the callback of a local
run goes beside it (see "Running it locally"). Public API credentials belong to
the person who registers them, so use an account the project can hand on.

How it works: the browser goes to ORCID and comes back with a one-time code, so
the site does not need to be reachable from the internet; the pod then trades
the code for the iD with one HTTPS call to ORCID, so it does need to reach
`orcid.org` (or `sandbox.orcid.org`). The iD is taken from ORCID's token
response, never from the browser. The roster then decides, by the same rules
`current_user()` applies on every request: the iD must be on exactly one `orcid`
record, and `may_sign_in()` must pass.

The value DIS issues for the round trip (the OAuth `state`) rides in the signed
session cookie and is good for 15 minutes. A callback that arrives later, or
without it, is refused before ORCID is called, with a link to start again that
keeps the page being asked for.

**DIS does not use the ORCID sandbox.** A development run signs in against
orcid.org, as production does (see "Running it locally"), so there is one
registry, one client and one roster to reason about. `DIS_ORCID_ENV=sandbox` is
still accepted, with a client registered separately at sandbox.orcid.org, for
an experiment that must not touch the real registry. A sandbox iD is not a
production iD: the two registries number their iDs independently, so the digits
of a sandbox account can belong to somebody else on orcid.org. A sandbox sign-in
therefore ends on "ORCiD not recognized", which names the iD ORCID returned
and proves the round trip. Never add a record carrying a sandbox iD to a roster
that production ORCID signs in against: whoever holds those digits on orcid.org
could sign in as it.

Logged as `Sign-in via orcid.org (production): <iD> (<name>)`, with
`ORCID sign-in REFUSED (unknown|ambiguous|refused|unavailable)`,
`ORCID sign-in FAILED: <why>` and `ORCID sign-in THROTTLED from <address>` for
the rest.

### Switching from the sandbox to production

1. **Register a production client** at orcid.org/developer-tools with
   `https://dis.int.janelia.org/login/orcid/callback` as the redirect URI. The
   match is exact, and production requires HTTPS. Register it under an account
   the project can hand on. For local development, add
   `https://127.0.0.1:5000/login/orcid/callback` as a second redirect URI.
2. **Check the pods reach `orcid.org`.** The sandbox test proves a different
   host. From a running pod, any HTTPS request to `https://orcid.org` that
   returns a status code (not a timeout) is enough.
3. **Replace the four settings** in the `dis-utilities-secrets` Secret:
   `ORCID_CLIENT_ID` and `ORCID_CLIENT_SECRET` (the production pair),
   `DIS_ORCID_ENV=production`, and the same `DIS_ORCID_REDIRECT_URI`. Never put
   them in `api/build/secrets.yaml`; re-applying that file would drop them.
4. **Restart both replicas.** Environment variables are read at pod start.
5. **Check `/login/orcid`** redirects to `https://orcid.org/oauth/authorize`
   (not `sandbox.orcid.org`), then sign in as someone on the roster.
6. **Remove the sandbox roster record** and the sandbox credentials. A sandbox
   iD left on the production roster is a record that whoever holds the same
   digits on orcid.org can sign in as.

On 2026-12-22 every `orcid` value on the roster was checked: all 992 of them are
strings in ORCID's own format (`0000-0000-0000-000X`) with a valid check digit,
so none can be silently unmatchable by the exact-equality lookup.

To turn ORCID sign-in off again, remove `ORCID_CLIENT_ID` from the Secret and
restart; both routes then return 503 and `/login` goes back to the password
form alone. If nobody holds a password by then, the restricted pages return 503
as well, because no way to sign in is left.

## The audit trail

Every attempt is logged:

```
Sign-in: 0000-0003-3118-1636 (Nelson Spruston) from 10.x.x.x
Sign-in FAILED for '0000-0003-3118-1636' from 10.x.x.x
Sign-in REFUSED by the access rule: 0000-0002-5795-0635 from 10.x.x.x
Sign-in via orcid.org (production): 0000-0003-3118-1636 (Nelson Spruston) from 10.x.x.x
Session lapsed for 0000-0003-3118-1636 (the limit is 12 hours)
```

The third is worth distinguishing: the password was **correct**, but the roster
no longer permits that person. The sign-in page tells them so rather than
claiming the password is wrong, which would have them retyping a password that
is in fact right.

## Known gaps

- `/download/<fname>` is not gated. The filename is
  `name_<random>_<timestamp>.tsv` and can only be learned from a page you had to
  sign in to see, so it is covered in practice, but it is a capability URL and
  the file sits in `/tmp` until the container restarts.
- The navigation menu lists all four pages to everyone. Someone without access
  sees the entry and meets the sign-in page.
- There is no password reset: DIS issues a new one with `--force`. (Repeated
  failures are throttled and sessions lapse; see above.)
- Removing a credential does not end a session that is already open; it lasts
  until it lapses. Rotate `DIS_SESSION_SECRET` if somebody must be out
  immediately, which signs everybody out.
- A DIS sign-out cannot end the orcid.org session in the same browser. It makes
  the next ORCID sign-in from that browser ask for the password, and that is
  all it can do: somebody who clears the site's cookies is asked nothing, and
  the orcid.org account itself stays open until it is signed out there.
