"""Updates from a GitHub of this host, by the unmodified binary.

A loopback proxy takes the connections for GitHub, and ends their TLS itself
with a certificate that only the tested process trusts. Needs openssl. Only a
release build replaces itself, so the last cases depend on the binary.
"""

import contextlib
import gzip
import hashlib
import json
import os
import pathlib
import platform
import pty
import shutil
import ssl
import subprocess
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import integrity

CASES = {}
API, WEB, FILES = "api.github.com", "github.com", "objects.githubusercontent.com"
LIST = "/repos/dell/storage-performance-tool/releases?per_page=100&page=1"
NEW = "99.1.0"
ARCHIVE = f"spt-{NEW}-linux-{ {'x86_64': 'amd64', 'aarch64': 'arm64'}[platform.machine()]}.gz"
# Any program of this platform. What comes after it is not run.
BINARY = pathlib.Path("/bin/true").read_bytes() + b"the new one\n" * 5000


def case(function):
    CASES[function.__name__.replace("_", "-")] = function
    return function


class Proxy(BaseHTTPRequestHandler):
    host = None

    def log_message(self, *args):
        pass

    def do_CONNECT(self):
        self.server.tunnels.append(self.path)
        self.send_response(200)
        self.end_headers()
        self.wfile.flush()
        with contextlib.suppress(OSError):
            self.connection = self.server.tls.wrap_socket(self.connection, server_side=True)
            self.rfile, self.wfile = self.connection.makefile("rb"), self.connection.makefile("wb")
            self.host = self.path.removesuffix(":443")
            self.handle_one_request()
            self.connection.close()
        self.close_connection = True

    def do_GET(self):
        headers = {name.lower(): value for name, value in self.headers.items()}
        assert self.host is None or headers["host"] == self.host, headers
        self.server.seen.append((self.host, self.path, headers))
        found = self.server.files.get((self.host, self.path), (404, {}, b"nothing"))
        status, more, body = found(headers) if callable(found) else found
        self.send_response(status)
        for header in more.items():
            self.send_header(*header)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)
        self.wfile.flush()


class Update:
    """One `spt update` and the requests that it made."""

    def __init__(self, options, work, args, files=None, env=None, answer=None, binary=None):
        self.work, self.binary = work, binary or options.binary
        with ThreadingHTTPServer(("127.0.0.1", 0), Proxy) as server:
            server.files, server.tls, server.seen, server.tunnels = files or {}, options.tls, [], []
            threading.Thread(target=server.serve_forever, args=(0.05,)).start()
            env = {"HOME": str(work), "PATH": os.defpath, "HTTPS_PROXY": f"http://127.0.0.1:{server.server_port}",
                   "SSL_CERT_FILE": str(options.certificate), **(env or {})}
            command = [str(self.binary), "update", *args]
            started = time.monotonic()
            try:
                if answer is None:
                    done = subprocess.run(command, cwd=work, env=env, stdin=subprocess.DEVNULL, timeout=60, check=False,
                                          stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
                    self.code, self.output = done.returncode, done.stdout.decode()
                else:
                    self.code, self.output = self.ask(command, env, answer)
            finally:
                server.shutdown()
            self.seconds = time.monotonic() - started
            self.seen, self.tunnels = server.seen, server.tunnels
        assert "secret" not in self.output, self.output

    def ask(self, command, env, answer):
        main, side = pty.openpty()
        process = subprocess.Popen(command, cwd=self.work, env=env, stdin=side, stdout=subprocess.PIPE,
                                   stderr=subprocess.STDOUT)
        os.close(side)
        os.write(main, answer)
        output = process.communicate(timeout=60)[0].decode()
        os.close(main)
        return process.returncode, output

    def paths(self):
        return [(host, path) for host, path, _ in self.seen]


def prepare(options, root):
    key, options.certificate = root / "key.pem", root / "certificate.pem"
    names = ",".join(f"DNS:{host}" for host in (API, WEB, FILES))
    subprocess.run(["openssl", "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes",
                    "-days", "2", "-subj", "/CN=fixture", "-addext", f"subjectAltName={names}",
                    "-addext", "basicConstraints=critical,CA:FALSE", "-keyout", key, "-out", options.certificate],
                   check=True, stderr=subprocess.DEVNULL)
    options.tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    options.tls.load_cert_chain(options.certificate, key)
    version = subprocess.run([options.binary, "version", "--json"], check=True, stdout=subprocess.PIPE).stdout
    Update.build = json.loads(version)


def release(version, *assets, **more):
    return {"tag_name": f"v{version}", "draft": False, "prerelease": "-" in version,
            "html_url": f"https://{WEB}/dell/storage-performance-tool/releases/tag/v{version}", "assets": assets, **more}


def github(archive=None, sums=None, more=()):
    """The files of a GitHub with one new release, and others."""
    archive = gzip.compress(BINARY) if archive is None else archive
    sums = f"{hashlib.sha256(archive).hexdigest()}  {ARCHIVE}\n" if sums is None else sums
    files, assets = {}, []
    for number, (name, data) in enumerate({ARCHIVE: archive, "SHA256SUMS": sums.encode()}.items()):
        path = f"/dell/storage-performance-tool/releases/download/v{NEW}/{name}"
        files[API, f"/assets/{number}"] = files[WEB, path] = (302, {"Location": f"https://{FILES}/{number}?signed"}, b"")
        files[FILES, f"/{number}?signed"] = (200, {}, data)
        assets.append({"name": name, "size": len(data), "browser_download_url": f"https://{WEB}{path}",
                       "url": f"https://{API}/assets/{number}"})
    releases = [release("5.17.4"), release(NEW, *assets), release("99.2.0-rc.1", *assets), release("99.10.0", draft=True),
                *more]
    files[API, LIST] = (200, {}, json.dumps(releases).encode())
    return files


def says(r, code, text):
    assert r.code == code and text in r.output, (r.code, r.output)


@case
def a_check_only_reads_the_releases(run, work):
    current = Update.build["version"]
    r = run(["--check"], files=github())
    assert (r.code, r.output) == (10, f"current={current} latest={NEW} available=true\n"), r.output
    ((host, path, headers),) = r.seen
    assert (host, path, r.tunnels) == (API, LIST, [f"{API}:443"]) and "authorization" not in headers, r.seen
    assert headers["user-agent"] == f"spt/{current}" and headers["accept"] == "application/vnd.github+json", headers
    assert headers["x-github-api-version"] == "2022-11-28", headers
    says(run(["--check", "--pre"], files=github()), 10, "latest=99.2.0-rc.1 available=true\n")
    old = {(API, LIST): (200, {}, json.dumps([release("5.17.4")]).encode())}
    says(run(["--check"], files=old), 0, "latest=5.17.4 available=false\n")
    for args in ([], ["--output=x"]):
        r = run(args, files=old)
        says(r, 0, f"spt is already up to date: current={current} latest=5.17.4\n")
        assert not any(r.work.iterdir()) and len(r.seen) == 1


@case
def the_file_of_a_release_is_verified(run, work):
    r = run(["--output", "new"], files=github())
    assert (r.code, r.output) == (0, f"Wrote spt {NEW} to new\n"), r.output
    path = r.work / "new"
    assert path.read_bytes() == BINARY and path.stat().st_mode & 0o777 == 0o755 and len(list(r.work.iterdir())) == 1
    assert [host for host, _ in r.paths()] == [API, WEB, FILES, WEB, FILES], r.paths()
    archive = gzip.compress(BINARY)
    good = f"{hashlib.sha256(archive).hexdigest()}  {ARCHIVE}\n"
    for text, files in (
        ("release checksum mismatch", github(sums=good.replace(good[:3], "abc" if good[:3] != "abc" else "abd"))),
        ("missing release checksum", github(sums="")), ("ambiguous release checksum", github(sums=good * 2)),
        ("cannot extract", github(archive=b"no archive")), ("expected one executable", github(archive=archive * 2)),
        ("has no executable for its platform", github(archive=gzip.compress(b"#!/bin/sh\necho the new one\n"))),
    ):
        (r.work / "new").write_bytes(b"old")
        again = run(["--output", str(path)], files=files)
        says(again, 1, text)
        assert path.read_bytes() == b"old" and len(list(r.work.iterdir())) == 1, text
    files = github()
    files[FILES, "/0?signed"] = (200, {}, archive + b"more than it said")
    says(run(["--output=new"], files=files), 1, f"failed to download {ARCHIVE}: exceeds max size {len(archive)} bytes")
    files = github()
    files[WEB, r.paths()[1][1]] = (302, {"Location": "https://192.0.2.1/"}, b"")
    says(run(["--output=new"], files=files), 1, "SPT does not follow the URL or its redirect")
    del files[WEB, r.paths()[1][1]]
    says(run(["--output=new"], files=files), 1, f"failed to download {ARCHIVE}: HTTP 404 Not Found")
    files = github()
    files[FILES, "/1?signed"] = (206, {}, files[FILES, "/1?signed"][2])
    says(run(["--output=new"], files=files), 1, "failed to download SHA256SUMS: HTTP 206 Partial Content")
    lost = {(API, LIST): (200, {}, json.dumps([release(NEW)]).encode())}
    says(run(["--output=new"], files=lost), 1, f'release asset "{ARCHIVE}" not found')
    says(run(["--output=none/new"], files=github()), 1, "failed to write none/new: No such file")


@case
def tokens_help_against_the_limit(run, work):
    def limited(status, known="secret-good", headers=None):
        files = github()
        good = files[API, LIST]

        def answer(seen):
            token = seen.get("authorization")
            if token == f"Bearer {known}":
                return good
            if token:
                return 401, {}, b'{"message": "Bad credentials"}'
            return status, headers or {"X-RateLimit-Remaining": "0", "X-RateLimit-Reset": "1234"}, b"limit"
        files[API, LIST] = answer
        return files

    reached = "failed to list GitHub releases: GitHub API rate limit exceeded; set SPT_GITHUB_TOKEN or GITHUB_TOKEN"
    says(run(["--check"], files=limited(403)), 1, f"{reached} to raise the limit and retry (X-RateLimit-Reset=1234)\n")
    says(run(["--check"], files=limited(429, headers={"Retry-After": "9"})), 1, "retry (Retry-After=9)\n")
    says(run(["--check"], files=limited(403, headers={"X-Other": "0"})), 1, "GitHub API request failed: 403 Forbidden: limit\n")
    r = run(["--output=new"], files=limited(403), env={"SPT_GITHUB_TOKEN": "secret-good", "GITHUB_TOKEN": "secret-bad"})
    says(r, 0, "Wrote spt")
    # The files come from the API then, and only GitHub itself sees the token.
    tokens = [(host, "authorization" in headers) for host, _, headers in r.seen]
    assert tokens == [(API, False), (API, True), (API, True), (FILES, False), (API, True), (FILES, False)], tokens
    r = run(["--check"], files=limited(403), env={"GITHUB_TOKEN": "secret-bad"})
    says(r, 1, "warning: GITHUB_TOKEN appears invalid; ignoring it for GitHub release lookup\n")
    assert reached in r.output
    (work.parent / "tokens").mkdir()
    (work.parent / "tokens/.env").write_text("GITHUB_TOKEN=secret-good\n")
    says(run(["--check"], files=limited(403), env={"HOME": str(work.parent / "tokens")}), 10, "available=true")
    r = run(["--check"], files=github(), env={"GITHUB_TOKEN": "secret-bad"})
    assert r.code == 10 and len(r.seen) == 1 and "authorization" not in r.seen[0][2], r.seen
    r = run(["--check", "--token=secret-good"], files=limited(200), env={"GITHUB_TOKEN": "secret-bad"})
    assert r.code == 10 and len(r.seen) == 1, (r.output, r.seen)
    says(run(["--check", "--token", "secret-bad"], files=limited(200)), 1,
         "GitHub token from --token appears invalid: GitHub API request failed: 401 Unauthorized: {")


@case
def only_the_api_gets_a_token(run, work):
    def assets(url):
        files = github()
        releases = json.loads(files[API, LIST][2])
        for one in releases[1]["assets"]:
            one["url"] = url
        files[API, LIST] = (200, {}, json.dumps(releases).encode())
        return files

    r = run(["--output=new", "--token=secret-good"], files=assets(""))
    says(r, 0, "Wrote spt")
    tokens = [(host, "authorization" in headers) for host, _, headers in r.seen]
    assert tokens == [(API, True), (WEB, False), (FILES, False), (WEB, False), (FILES, False)], tokens
    r = run(["--output=new", "--token=secret-good"], files=assets(f"https://{FILES}/0?signed"))
    says(r, 1, f"failed to download {ARCHIVE}: its URL for a token is not one of the GitHub API\n")
    assert len(r.seen) == 1, r.seen


@case
def releases_have_pages(run, work):
    def pages(count):
        files = {}
        for n in range(1, count + 1):
            link = {"Link": f'<https://{API}/list/{n + 1}>; rel="next", <https://{API}/list/{count}>; rel="last"'}
            path = LIST if n == 1 else f"/list/{n}"
            files[API, path] = (200, link if n < count else {}, json.dumps([release(f"99.{n}.0")]).encode())
        return files

    r = run(["--check"], files=pages(10))
    says(r, 10, "latest=99.10.0")
    assert len(r.seen) == 10
    says(run(["--check"], files=pages(11)), 1, "GitHub release pagination exceeded 10 pages")
    files = pages(1)
    files[API, LIST] = (200, {"Link": '<https://192.0.2.1/>; rel="next"'}, b"[]")
    r = run(["--check"], files=files)
    says(r, 1, "SPT does not follow the URL or its redirect")
    assert r.tunnels == [f"{API}:443"]


@case
def trouble_has_a_reason(run, work):
    says(run(["--check"], files=github(), env={"SSL_CERT_FILE": "/etc/ssl/certs/ca-certificates.crt"}), 1,
         "failed to list GitHub releases: api.github.com: TLS handshake failed\n")
    says(run(["--check"], files=github(), env={"HTTPS_PROXY": "http://127.0.0.1:1"}), 1, "api.github.com: the proxy")
    slow = github()
    slow[API, LIST] = lambda headers: time.sleep(3) or (200, {}, b"[]")
    r = run(["--check", "--timeout=300ms"], files=slow)
    says(r, 1, "failed to list GitHub releases: no answer within 300ms\n")
    slow = github()
    slow[FILES, "/0?signed"] = lambda headers: time.sleep(3) or (200, {}, b"")
    says(run(["--output=new", "--timeout=500ms"], files=slow), 1, "not complete within 500ms, see --timeout")
    empty = {(API, LIST): (200, {}, b"[]")}
    says(run(["--check"], files=empty), 1, "failed to select latest release: no matching release found")
    says(run(["--check"], files={(API, LIST): (200, {}, b"<html>")}), 1, "failed to list GitHub releases: api.github.com: ")
    r = run(["--check", "--yes"])
    says(r, 2, "--check cannot be combined with --yes")
    assert not r.seen
    says(run(["--help"]), 0, "Usage: spt update")


@case
def no_output_replaces_the_running_executable(run, work):
    work.mkdir()
    binary, link = work / "spt", work / "link"
    shutil.copyfile(run(["--help"]).binary, binary)
    binary.chmod(0o755)
    link.symlink_to("spt")
    old = binary.read_bytes()
    for path in (binary, link):
        r = run(["--yes", "--output", str(path)], files=github(), binary=binary)
        says(r, 1, f"{path} is the running executable. Leave out --output to update it\n")
        assert binary.read_bytes() == old and len(r.seen) == 1, r.seen


@case
def only_a_release_replaces_itself(run, work):
    if Update.build["development"]:
        r = run(["--yes"], files=github())
        says(r, 1, f"cannot self-update this build ({Update.build['version']}): local or snapshot build cannot self-update")
        assert len(r.seen) == 1
        return
    work.mkdir()
    binary, link = work / "spt", work / "link"
    shutil.copyfile(run(["--help"]).binary, binary)
    old = binary.read_bytes()
    binary.chmod(0o511)
    link.symlink_to("spt")
    r = run([], files=github(), binary=link)
    says(r, 1, "non-interactive update requires --yes")
    r = run([], files=github(), binary=link, answer=b"n\n")
    says(r, 1, "Proceed? [y/N] spt: update cancelled\n")
    question = (f"Update spt from {Update.build['version']} to {NEW}?\ntarget: {binary}\n"
                f"release: https://{WEB}/dell/storage-performance-tool/releases/tag/v{NEW}\n")
    assert question in r.output and len(r.seen) == 1, r.output
    says(run(["-y"], files=github(sums=""), binary=link), 1, "missing release checksum")
    assert binary.read_bytes() == old and {path.name for path in work.iterdir()} == {"spt", "link"}
    if os.geteuid() != 0:
        work.chmod(0o555)
        r = run(["-y"], files=github(), binary=link)
        says(r, 1, f"cannot replace {binary} before downloading update: ")
        assert len(r.seen) == 1 and "or use --output <path>" in r.output
        work.chmod(0o755)
    r = run([], files=github(), binary=link, answer=b"yes\n")
    says(r, 0, f"Update complete: installed spt {NEW} at {binary}. Re-run spt to use the new version.\n")
    assert binary.read_bytes() == BINARY and binary.stat().st_mode & 0o777 == 0o511 and link.is_symlink()
    assert {path.name for path in work.iterdir()} == {"spt", "link"}
    subprocess.run([link], check=True)


if __name__ == "__main__":
    integrity.main(CASES, prepare, Update)
