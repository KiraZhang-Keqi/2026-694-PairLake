"""Sign-in and roles for the dashboard (#9).

Off by default, so `make up` works as before with no login: everyone is treated as an operator.
The deployed site turns it on with three settings (infra/.env or the host's environment):

    AUTH_ENABLED=1
    DASHBOARD_SECRET=<long random string>          # signs the session cookie
    DASHBOARD_USERS=<user>:<role>:<hash>,<user>:<role>:<hash>

Roles: researcher (reads the results) < operator (also the run log, error messages, quarantine paths and the
technical detail of each check). Every API endpoint checks the role on the server; hiding a button is not enough.

    python auth.py hash               # prompts for a password, prints the <hash> for DASHBOARD_USERS
    python auth.py --selftest         # hashing, cookie signing, expiry, tampering

A successful sign-in sets an HttpOnly cookie that stays valid for SESSION_DAYS (7), so a browser signs in once a week.
"""
import base64
import getpass
import hashlib
import hmac
import os
import secrets
import sys
import time

from fastapi import HTTPException, Request

ROLES = {"researcher": 1, "operator": 2}
COOKIE = "pairlake_session"
SESSION_DAYS = 7
_ITER = 200_000
LOCAL_USER = {"user": "local", "role": "operator"}


def enabled():
    return os.environ.get("AUTH_ENABLED", "0").strip().lower() in ("1", "true", "yes", "on")


def _secret():
    s = os.environ.get("DASHBOARD_SECRET", "")
    if len(s) < 16:
        raise RuntimeError("AUTH_ENABLED is on but DASHBOARD_SECRET is missing or shorter than 16 characters")
    return s.encode()


# ---------------------------------------------------------------- passwords

def hash_password(password, salt=None, iterations=_ITER):
    """-> 'pbkdf2_sha256.<iterations>.<salt hex>.<hash hex>' (no '$' or ':', safe in .env files)."""
    salt = salt or secrets.token_bytes(16)
    h = hashlib.pbkdf2_hmac("sha256", password.encode(), salt, iterations)
    return f"pbkdf2_sha256.{iterations}.{salt.hex()}.{h.hex()}"


def check_password(password, stored):
    try:
        algo, it, salt, want = stored.split(".")
        if algo != "pbkdf2_sha256":
            return False
        got = hashlib.pbkdf2_hmac("sha256", password.encode(), bytes.fromhex(salt), int(it))
        return hmac.compare_digest(got.hex(), want)
    except (ValueError, TypeError):
        return False


def users():
    """DASHBOARD_USERS -> {username: (role, hash)}; unknown roles are refused at start-up."""
    out = {}
    for entry in filter(None, (e.strip() for e in os.environ.get("DASHBOARD_USERS", "").split(","))):
        name, role, stored = entry.split(":", 2)
        if role not in ROLES:
            raise RuntimeError(f"DASHBOARD_USERS: unknown role {role!r} for {name!r} (use {', '.join(ROLES)})")
        out[name] = (role, stored)
    return out


def authenticate(username, password):
    u = users().get(username)
    if u and check_password(password, u[1]):
        return {"user": username, "role": u[0]}
    time.sleep(0.3)  # slow down guessing; same delay for unknown users and wrong passwords
    return None


# ---------------------------------------------------------------- session cookie: base64(user|role|expiry).signature

def _b64(b):
    return base64.urlsafe_b64encode(b).rstrip(b"=").decode()


def _unb64(s):
    return base64.urlsafe_b64decode(s + "=" * (-len(s) % 4))


def make_token(user, role, now=None):
    exp = int((now or time.time()) + SESSION_DAYS * 86400)
    body = f"{user}|{role}|{exp}".encode()
    sig = hmac.new(_secret(), body, hashlib.sha256).digest()
    return f"{_b64(body)}.{_b64(sig)}"


def read_token(token, now=None):
    try:
        body_b64, sig_b64 = token.split(".")
        body = _unb64(body_b64)
        if not hmac.compare_digest(hmac.new(_secret(), body, hashlib.sha256).digest(), _unb64(sig_b64)):
            return None
        user, role, exp = body.decode().split("|")
        if int(exp) < (now or time.time()) or role not in ROLES:
            return None
        u = users().get(user)  # a removed user or a changed role ends the session
        return {"user": user, "role": role} if u and u[0] == role else None
    except (ValueError, TypeError, UnicodeDecodeError):
        return None


# ---------------------------------------------------------------- FastAPI dependencies

def current_user(request: Request):
    """Signed-in user, or the local operator when sign-in is off. 401 when on and not signed in."""
    if not enabled():
        return LOCAL_USER
    u = read_token(request.cookies.get(COOKIE, ""))
    if not u:
        raise HTTPException(401, "sign in required")
    return u


def require(role):
    """Dependency: the signed-in user must have at least `role` (operator includes researcher)."""
    def dep(request: Request):
        u = current_user(request)
        if ROLES[u["role"]] < ROLES[role]:
            raise HTTPException(403, f"{role} role required")
        return u
    return dep


def is_operator(u):
    return ROLES.get(u["role"], 0) >= ROLES["operator"]


def check_config():
    """Fail at start-up, not at the first sign-in, when sign-in is on but not configured."""
    if enabled():
        _secret()
        if not users():
            raise RuntimeError("AUTH_ENABLED is on but DASHBOARD_USERS is empty")


# ---------------------------------------------------------------- CLI

def _selftest():
    os.environ.update(AUTH_ENABLED="1", DASHBOARD_SECRET="x" * 32,
                      DASHBOARD_USERS=f"ana:researcher:{hash_password('pw1')},ops:operator:{hash_password('pw2')}")
    assert check_password("pw1", users()["ana"][1]) and not check_password("nope", users()["ana"][1])
    assert authenticate("ana", "pw1") == {"user": "ana", "role": "researcher"}
    assert authenticate("ana", "wrong") is None and authenticate("ghost", "pw1") is None
    t = make_token("ops", "operator")
    assert read_token(t) == {"user": "ops", "role": "operator"}
    assert read_token(t, now=time.time() + SESSION_DAYS * 86400 + 5) is None, "expired token accepted"
    body, sig = t.split(".")
    forged = _b64(_unb64(body).replace(b"ops|operator", b"ana|operator")) + "." + sig
    assert read_token(forged) is None, "tampered token accepted"
    assert read_token(make_token("ana", "operator")) is None, "role not matching DASHBOARD_USERS accepted"
    os.environ["DASHBOARD_SECRET"] = "y" * 32
    assert read_token(t) is None, "token signed with another secret accepted"
    print("auth selftest: OK")


if __name__ == "__main__":
    if sys.argv[1:] == ["--selftest"]:
        _selftest()
    elif sys.argv[1:] == ["hash"]:
        pw = getpass.getpass("Password: ")
        if pw != getpass.getpass("Again: "):
            sys.exit("passwords differ")
        print(hash_password(pw))
    else:
        sys.exit(__doc__)
