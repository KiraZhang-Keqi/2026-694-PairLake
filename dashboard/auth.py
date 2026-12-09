"""Shared-password authentication for the dashboard."""

import hmac
import os
import secrets
import threading
import time
from pathlib import Path
from urllib.parse import parse_qs

from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse

LOGIN_PAGE = Path(__file__).resolve().parent / "web" / "login.html"
COOKIE_NAME = "pairlake_session"
SESSION_SECONDS = 12 * 60 * 60
MAX_LOGIN_BYTES = 4096


def configure_auth(app: FastAPI):
    password = os.getenv("DASHBOARD_PASSWORD")
    if not password:
        raise RuntimeError("DASHBOARD_PASSWORD must be set to a non-empty password")

    secure_value = os.getenv("DASHBOARD_COOKIE_SECURE", "true").lower()
    if secure_value not in ("true", "false"):
        raise RuntimeError("DASHBOARD_COOKIE_SECURE must be true or false")
    secure_cookie = secure_value == "true"
    sessions: dict[str, float] = {}
    lock = threading.Lock()

    def authenticated(request: Request):
        token = request.cookies.get(COOKIE_NAME)
        if not token:
            return False
        now = time.monotonic()
        with lock:
            expiry = sessions.get(token)
            if expiry is None:
                return False
            if expiry <= now:
                del sessions[token]
                return False
            return True

    def login_page(error=False, status_code=200):
        message = '<p class="error" role="alert">Incorrect password.</p>' if error else ""
        content = LOGIN_PAGE.read_text(encoding="utf-8").replace("{{ERROR}}", message)
        return HTMLResponse(content, status_code=status_code, headers={"Cache-Control": "no-store"})

    @app.middleware("http")
    async def require_auth(request: Request, call_next):
        path = request.scope["path"]
        if path == "/login" and request.method in ("GET", "POST"):
            return await call_next(request)
        if not authenticated(request):
            if path == "/api" or path.startswith("/api/"):
                return JSONResponse({"error": "authentication required"}, status_code=401,
                                    headers={"Cache-Control": "no-store"})
            return RedirectResponse("/login", status_code=303, headers={"Cache-Control": "no-store"})
        response = await call_next(request)
        response.headers["Cache-Control"] = "no-store"
        return response

    @app.get("/login", include_in_schema=False)
    async def login():
        return login_page()

    @app.post("/login", include_in_schema=False)
    async def login_submit(request: Request):
        if request.headers.get("content-type", "").split(";", 1)[0].strip().lower() != \
                "application/x-www-form-urlencoded":
            return HTMLResponse("Expected a form submission", status_code=415,
                                headers={"Cache-Control": "no-store"})
        body = bytearray()
        async for chunk in request.stream():
            body.extend(chunk)
            if len(body) > MAX_LOGIN_BYTES:
                return HTMLResponse("Login form is too large", status_code=413,
                                    headers={"Cache-Control": "no-store"})
        try:
            form = parse_qs(body.decode("utf-8"), keep_blank_values=True, max_num_fields=4)
        except (UnicodeDecodeError, ValueError):
            return HTMLResponse("Invalid login form", status_code=400, headers={"Cache-Control": "no-store"})
        values = form.get("password", [])
        if len(values) != 1 or not hmac.compare_digest(values[0].encode("utf-8"), password.encode("utf-8")):
            return login_page(error=True, status_code=401)

        token = secrets.token_urlsafe(32)
        now = time.monotonic()
        with lock:
            for old_token, expiry in list(sessions.items()):
                if expiry <= now:
                    del sessions[old_token]
            sessions[token] = now + SESSION_SECONDS
        response = RedirectResponse("/", status_code=303, headers={"Cache-Control": "no-store"})
        response.set_cookie(COOKIE_NAME, token, max_age=SESSION_SECONDS, httponly=True,
                            secure=secure_cookie, samesite="strict", path="/")
        return response

    @app.post("/logout", include_in_schema=False)
    async def logout(request: Request):
        token = request.cookies.get(COOKIE_NAME)
        with lock:
            if token:
                sessions.pop(token, None)
        response = RedirectResponse("/login", status_code=303, headers={"Cache-Control": "no-store"})
        response.delete_cookie(COOKIE_NAME, path="/", secure=secure_cookie, httponly=True, samesite="strict")
        return response
