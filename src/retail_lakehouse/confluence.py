"""Publish a page to Confluence Cloud with the REST API (v2).

Creates the page the first time and updates it on every later run, adding a
new page version each time, so Confluence keeps the full history of runs.
Credentials come from environment variables locally and from a Databricks
secret scope on Azure, never from the code.
"""
from __future__ import annotations

from dataclasses import dataclass

import requests


class ConfluenceError(Exception):
    pass


@dataclass
class ConfluenceClient:
    base_url: str      # e.g. https://your-site.atlassian.net/wiki
    email: str
    api_token: str
    timeout: int = 30
    session: requests.Session | None = None

    def __post_init__(self) -> None:
        self.base_url = self.base_url.rstrip("/")
        self.session = self.session or requests.Session()
        self.session.auth = (self.email, self.api_token)
        self.session.headers.update({"Accept": "application/json", "Content-Type": "application/json"})

    def _call(self, method: str, path: str, **kw) -> dict:
        r = self.session.request(method, f"{self.base_url}/api/v2{path}", timeout=self.timeout, **kw)
        if r.status_code >= 400:
            raise ConfluenceError(f"{method} {path} failed with {r.status_code}: {r.text[:300]}")
        return r.json() if r.content else {}

    def space_id(self, space_key: str) -> str:
        res = self._call("GET", "/spaces", params={"keys": space_key}).get("results", [])
        if not res:
            raise ConfluenceError(f"Space '{space_key}' not found or no access.")
        return res[0]["id"]

    def find_page(self, space_id: str, title: str) -> dict | None:
        res = self._call("GET", "/pages", params={"space-id": space_id, "title": title, "status": "current"})
        results = res.get("results", [])
        return results[0] if results else None

    def upsert_page(self, space_key: str, title: str, storage_html: str, parent_id: str | None = None,
                    message: str = "") -> dict:
        """Create the page if it does not exist, otherwise publish a new version."""
        sid = self.space_id(space_key)
        body = {"representation": "storage", "value": storage_html}
        page = self.find_page(sid, title)
        if page is None:
            payload = {"spaceId": sid, "status": "current", "title": title, "body": body}
            if parent_id:
                payload["parentId"] = parent_id
            return self._call("POST", "/pages", json=payload)
        version = page["version"]["number"] + 1
        payload = {
            "id": page["id"], "status": "current", "title": title, "body": body,
            "version": {"number": version, "message": message},
        }
        return self._call("PUT", f"/pages/{page['id']}", json=payload)
