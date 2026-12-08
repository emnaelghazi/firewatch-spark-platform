"""Accounts, signed session cookie, row scope and the access log."""
import datetime as dt
import hmac
import json
import os
from pathlib import Path

from fastapi import HTTPException, Request
from itsdangerous import BadSignature, SignatureExpired, TimestampSigner

AUDIT = Path(os.environ.get("FW_AUDIT_FILE", "/audit/access.jsonl"))
SESSION_SECONDS = 3600

# username -> (role, district scope or None for all, name of the env variable holding the password)
ACCOUNTS = {
    "governance": ("governance", None, "FW_PWD_GOVERNANCE"),
    "analyst_jen": ("analytics", ("JEN-D1",), "FW_PWD_ANALYST_JEN"),
    "analyst_sil": ("analytics", ("SIL-D3",), "FW_PWD_ANALYST_SIL"),
}

_secret = os.environ.get("FW_SESSION_SECRET")
if not _secret or len(_secret) < 16:
    raise RuntimeError("FW_SESSION_SECRET must be set (16+ characters), see .env.example")
signer = TimestampSigner(_secret)


def audit(user, role, action, ok, ip):
    AUDIT.parent.mkdir(parents=True, exist_ok=True)
    line = {"ts": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), "user": user[:40],
            "role": role, "action": action, "ok": ok, "ip": ip}
    with AUDIT.open("a") as fh:
        fh.write(json.dumps(line) + "\n")


def last_events(n=40):
    if not AUDIT.exists():
        return []
    return [json.loads(x) for x in AUDIT.read_text().splitlines()[-n:]][::-1]


def check_password(username, password):
    acc = ACCOUNTS.get(username)
    expected = os.environ.get(acc[2]) if acc else None
    return bool(expected) and hmac.compare_digest(password.encode(), expected.encode())


def make_cookie(username):
    return signer.sign(username.encode()).decode()


def current_user(request: Request):
    try:
        name = signer.unsign(request.cookies.get("fw_session", ""), max_age=SESSION_SECONDS).decode()
        role, scope, _ = ACCOUNTS[name]
    except (BadSignature, SignatureExpired, KeyError):
        raise HTTPException(401, "not signed in")
    return {"name": name, "role": role, "scope": scope}


def apply_scope(df, user):
    """Row-level security. Every table that has district_id passes here before any aggregation."""
    if user["scope"] is None:
        return df
    return df[df["district_id"].isin(user["scope"])]
