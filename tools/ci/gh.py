"""GITHUB'S REST API FOR THE NIGHTLY'S SCRIPTS (the simple nightly, 2026-12-09;
docs/records/ci-clean-sheet-2026-12-07/NIGHTLY-SIMPLE.md). Every call the nightly's scripts make goes through here:

- a read is tried three times on a server error (5xx), a rate limit (429) or a lost connection, then raises: a read
  that fails is an error, never an empty answer;
- a write (a comment, an issue, a re-run) is tried once: a second try after a lost answer could post twice;
- an answer is parsed only when the call succeeded, so an error's body never mixes into one (the landing audit of PR
  #174: `gh api` writes an error's JSON to stdout);
- a job's list is read 50 a page (2026-12-09: a nightly's first page of 100 answered 502, every time);
- a log or an artifact is a redirect to a storage host: it is followed WITHOUT the token, which is GitHub's alone.

The transport is a function, so the tests give a fake GitHub (tools/ci/night_test.py).
"""

import http.client
import json
import os
import time
import urllib.error
import urllib.request

API = "https://api.github.com"
RETRY = (429, 500, 502, 503, 504)


class ApiError(Exception):
    def __init__(self, what, status=None):
        super().__init__("%s%s" % (what, " (HTTP %s)" % status if status else ""))
        self.status = status


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def urllib_transport(method, url, headers, body):
    """(status, headers, bytes) of one HTTP call; a redirect is returned, not followed."""
    req = urllib.request.Request(url, data=body, method=method, headers=headers)
    try:
        with urllib.request.build_opener(_NoRedirect).open(req, timeout=120) as r:
            return r.status, {k.lower(): v for k, v in r.headers.items()}, r.read()
    except urllib.error.HTTPError as e:
        return e.code, {k.lower(): v for k, v in (e.headers or {}).items()}, e.read() if e.fp else b""


class GitHub:
    def __init__(self, repo, token, transport=urllib_transport, sleep=time.sleep):
        self.repo, self.token, self.transport, self.sleep = repo, token, transport, sleep

    @classmethod
    def from_env(cls):
        return cls(os.environ["GITHUB_REPOSITORY"], os.environ["GH_TOKEN"])

    def _headers(self, auth, accept="application/vnd.github+json"):
        h = {"Accept": accept, "X-GitHub-Api-Version": "2022-11-28",
             "User-Agent": "legend-lite-nightly"}
        if auth:
            h["Authorization"] = "Bearer " + self.token
        return h

    def _call(self, method, url, body=None, auth=True, tries=3, accept="application/vnd.github+json"):
        data = json.dumps(body).encode() if body is not None else None
        headers = self._headers(auth, accept)
        if data is not None:
            headers["Content-Type"] = "application/json"
        last = None
        for i in range(tries):
            try:
                status, rheaders, payload = self.transport(method, url, headers, data)
            except (OSError, http.client.HTTPException) as e:  # URLError is an OSError; a cut answer an HTTPException
                last = ApiError("%s %s: %s" % (method, _short(url), e))
            else:
                if status not in RETRY:
                    return status, rheaders, payload
                last = ApiError("%s %s" % (method, _short(url)), status)
            if i + 1 < tries:
                self.sleep(5 * (i + 1))
        raise last

    def _url(self, path):
        return path if path.startswith("https://") else "%s/%s" % (API, path.lstrip("/"))

    def get(self, path):
        status, _, payload = self._call("GET", self._url(path))
        if status != 200:
            raise ApiError("GET %s" % path, status)
        return json.loads(payload)

    def jobs(self, run_id, attempt=None):
        """Every job of a run (or of one attempt), 50 a page."""
        base = "repos/%s/actions/runs/%d%s/jobs" % (self.repo, run_id, "/attempts/%d" % attempt if attempt else "")
        jobs = []
        for page in range(1, 21):
            got = self.get("%s?per_page=50&page=%d" % (base, page))["jobs"]
            jobs += got
            if len(got) < 50:
                return jobs
        raise ApiError("%s: more than 1,000 jobs" % base)

    def _follow(self, path):
        status, headers, payload = self._call("GET", self._url(path))
        if status in (301, 302, 303, 307, 308) and headers.get("location"):
            status, _, payload = self._call("GET", headers["location"], auth=False)
        if status != 200:
            raise ApiError("GET %s" % path, status)
        return payload

    def text(self, path):
        """A job's log: its text, terminal colour codes and all."""
        return self._follow(path).decode("utf-8", errors="replace")

    def download(self, path):
        """An artifact's zip, as bytes."""
        return self._follow(path)

    def raw(self, path, accept="application/vnd.github.raw"):
        """A file's text (the contents API, raw) or a diff (a pull request or a compare, as a diff)."""
        status, _, payload = self._call("GET", self._url(path), accept=accept)
        if status != 200:
            raise ApiError("GET %s" % path, status)
        return payload.decode("utf-8", errors="replace")

    def write(self, method, path, body):
        """A comment, an issue, a re-run: tried once."""
        status, _, payload = self._call(method, self._url(path), body=body, tries=1)
        if status not in (200, 201, 204):
            raise ApiError("%s %s" % (method, path), status)
        return json.loads(payload) if payload else None


def _short(url):
    return url.split("?", 1)[0].replace(API + "/", "")
