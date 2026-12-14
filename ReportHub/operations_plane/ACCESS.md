# Operations access

Operations accounts use separate Django authentication identities from Control
Plane accounts. A profile grants permissions from the Operations permission
catalogue; no Django staff, superuser, or group grants access.
The dashboard and logout are available to active Operations accounts. Other
screens and actions require their respective profile permissions. Saved searches
and AI analyses remain private to their creator.
Each active user can update their own contact details and change their password
using their current password, without account-management permission.

The migration assigns the former Admin and Support users equivalent profiles.
Admin additionally receives account and profile management. A profile can be
assigned to multiple accounts. Account/profile managers may only edit or grant
permissions they themselves hold. Profile changes take effect on the next
request. Disabling an account retains its saved data. Profiles in use cannot be
deleted. Permission changes through the UI and recovery command are recorded
in the Operations profile permission audit table.
Queued searches and analyses check permissions before starting. Running jobs
recheck after connecting, between legacy ClickHouse analysis queries, before
and after each AI request, and before publishing results. If a check fails, the
job is marked failed and unpublished results are discarded. Publication is
serialized with Operations account/profile administration.

These are cooperative checkpoints, not immediate cancellation. A ClickHouse
query or Ollama request already in flight cannot be recalled; information
already sent to Ollama cannot be withdrawn. A revocation and subsequent
re-grant between checks, or a revocation immediately after a check, may not be
observed until a later checkpoint. Do not rely on this as fencing against
direct database edits or external services. ClickHouse connection/read timeouts
are 3/65 seconds; Ollama's timeout defaults to 120 seconds. These are client
timeouts, not guarantees that server-side work stops.

After applying Operations migrations through the normal deployment process,
recover or bootstrap an account from a trusted terminal:

```
python manage.py recover_operations_user --username NAME
```

The command prompts for a new password and creates a new full-catalogue
profile. It will not recover an identity linked to a Control Plane account.
The `create_operations_user --profile ...` command assigns an existing
profile; editing or deleting that profile changes its behavior.

## Separate hosts and HTTPS

For example, after provisioning DNS and valid TLS certificates for
`control.example.com` and `operations.example.com`, set these in the app
environment (the Compose bind-mounted `ReportHub/.env` is read by Django):

```dotenv
DEBUG=False
ALLOWED_HOSTS=control.example.com,operations.example.com
OPERATIONS_HOST=operations.example.com
SESSION_COOKIE_SECURE=True
CSRF_COOKIE_SECURE=True
```

`OPERATIONS_HOST` is a hostname only, without scheme or port. The Operations
login becomes `https://operations.example.com/login/`; Control Plane remains
`https://control.example.com/control-plane/login/`. Host-only session and CSRF
cookies are required: keep Django's `SESSION_COOKIE_DOMAIN` and
`CSRF_COOKIE_DOMAIN` unset (`None`). Do not configure a parent-domain cookie.
With one hostname, signing into one plane replaces the other plane's session.

The supplied Compose app uses Django's development server and exposes port
8000; it is not a production TLS deployment. Use a production WSGI/ASGI server
behind a trusted HTTPS reverse proxy. The proxy must preserve the public
`Host`, redirect HTTP to HTTPS, and **overwrite**, not append to, the incoming
`X-Forwarded-Proto` header with `https` on its TLS listener. Restrict direct
access to the app port to that proxy, so clients cannot forge this header.

The current shared settings do not trust a forwarded scheme. Coordinate the
following shared Django setting with the deployment owner before using TLS
termination at the proxy:

```python
SECURE_PROXY_SSL_HEADER = ('HTTP_X_FORWARDED_PROTO', 'https')
```

This is a Django setting, not an environment variable currently consumed by
ReportHub. Without it, Django sees the proxied connection as HTTP and HTTPS
origin/CSRF checks can fail. Do not enable it unless untrusted clients cannot
reach the app directly and the proxy overwrites the header. Same-origin forms
on the two hosts need no `CSRF_TRUSTED_ORIGINS` additions; any intentionally
cross-origin deployment requires a separately reviewed explicit allowlist.
