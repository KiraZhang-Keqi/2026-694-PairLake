"""Authentication tests against the dashboard ASGI application."""

import os
import sys
import unittest
from http.cookies import SimpleCookie
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from fastapi import FastAPI
from fastapi.testclient import TestClient

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "dashboard"))

with patch.dict(os.environ, {"DASHBOARD_PASSWORD": "test password", "DASHBOARD_COOKIE_SECURE": "true"}):
    import auth
    import server


class DashboardAuthTests(unittest.TestCase):
    def setUp(self):
        self.client = TestClient(server.app, base_url="https://testserver", follow_redirects=False)
        self.addCleanup(self.client.close)

    def login(self, password="test password"):
        return self.client.post("/login", data={"password": password})

    def test_pages_static_files_and_api_require_authentication(self):
        for path in ("/", "/stories", "/static/app.js", "/redoc"):
            with self.subTest(path=path):
                response = self.client.get(path)
                self.assertEqual(response.status_code, 303)
                self.assertEqual(response.headers["location"], "/login")
        api_paths = {route.path for route in server.app.routes if route.path.startswith("/api/")}
        for path in sorted(api_paths | {"/api", "/api/unknown"}):
            with self.subTest(path=path):
                response = self.client.get(path)
                self.assertEqual(response.status_code, 401)
                self.assertEqual(response.json(), {"error": "authentication required"})
                self.assertEqual(response.headers["cache-control"], "no-store")
        self.assertEqual(self.client.post("/api/status").status_code, 401)
        self.assertIn("shared dashboard password", self.client.get("/login").text)

    def test_correct_password_authenticates_navigation_and_api(self):
        response = self.login()
        self.assertEqual(response.status_code, 303)
        self.assertEqual(response.headers["location"], "/")
        cookie = response.headers["set-cookie"]
        self.assertIn("HttpOnly", cookie)
        self.assertIn("Secure", cookie)
        self.assertIn("SameSite=strict", cookie)
        self.assertNotIn("test password", cookie)
        self.assertEqual(self.client.get("/").status_code, 200)
        self.assertEqual(self.client.get("/static/app.js").status_code, 200)
        self.assertEqual(self.client.get("/api/openapi.json").status_code, 200)
        with patch.object(server, "Source", return_value=SimpleNamespace(ok=False)):
            self.assertEqual(self.client.get("/api/meta").json(), {"source": None, "sources": []})
        self.assertEqual(self.client.get("http://testserver/api/meta").status_code, 401)
        self.assertEqual(self.client.get("/").headers["cache-control"], "no-store")

    def test_incorrect_password_does_not_authenticate(self):
        response = self.login("wrong password")
        self.assertEqual(response.status_code, 401)
        self.assertIn("Incorrect password", response.text)
        self.assertNotIn("set-cookie", response.headers)
        self.assertEqual(self.client.get("/api/meta").status_code, 401)

    def test_logout_revokes_the_cookie_even_if_replayed(self):
        self.login()
        token = self.client.cookies.get(auth.COOKIE_NAME)
        response = self.client.post("/logout")
        self.assertEqual(response.status_code, 303)
        self.assertEqual(response.headers["location"], "/login")
        self.assertEqual(self.client.get("/api/meta").status_code, 401)
        replay = self.client.get("/api/meta", headers={"Cookie": f"{auth.COOKIE_NAME}={token}"})
        self.assertEqual(replay.status_code, 401)

    def test_session_expiration_rejects_replayed_cookie(self):
        with patch.object(auth, "SESSION_SECONDS", -1):
            response = self.login()
        cookie = SimpleCookie()
        cookie.load(response.headers["set-cookie"])
        token = cookie[auth.COOKIE_NAME].value
        response = self.client.get("/api/meta", headers={"Cookie": f"{auth.COOKIE_NAME}={token}"})
        self.assertEqual(response.status_code, 401)

    def test_missing_password_and_invalid_cookie_setting_fail_closed(self):
        with patch.dict(os.environ, {}, clear=True):
            with self.assertRaisesRegex(RuntimeError, "DASHBOARD_PASSWORD"):
                auth.configure_auth(FastAPI())
        with patch.dict(os.environ, {"DASHBOARD_PASSWORD": "x", "DASHBOARD_COOKIE_SECURE": "invalid"}, clear=True):
            with self.assertRaisesRegex(RuntimeError, "DASHBOARD_COOKIE_SECURE"):
                auth.configure_auth(FastAPI())

    def test_local_http_cookie_requires_explicit_opt_out(self):
        with patch.dict(os.environ, {"DASHBOARD_PASSWORD": "local", "DASHBOARD_COOKIE_SECURE": "false"}):
            app = FastAPI()
            auth.configure_auth(app)

        @app.get("/")
        def root():
            return {"ok": True}

        with TestClient(app, base_url="http://testserver", follow_redirects=False) as client:
            response = client.post("/login", data={"password": "local"})
            self.assertNotIn("Secure", response.headers["set-cookie"])
            self.assertEqual(client.get("/").json(), {"ok": True})

    def test_malformed_and_oversized_login_forms_are_rejected(self):
        self.assertEqual(self.client.post("/login", json={"password": "test password"}).status_code, 415)
        response = self.client.post("/login", content=b"password=" + b"x" * 4096,
                                    headers={"Content-Type": "application/x-www-form-urlencoded"})
        self.assertEqual(response.status_code, 413)
        response = self.client.post("/login", content=b"password=one&password=two",
                                    headers={"Content-Type": "application/x-www-form-urlencoded"})
        self.assertEqual(response.status_code, 401)


if __name__ == "__main__":
    unittest.main()
