"""Standalone deletes of the unmodified binary from a loopback S3 server.

The server notes the objects of every request and can refuse some of them, or
answer with something else. All evidence files have to be what it did.
"""

import base64
import hashlib
import time
import xml.etree.ElementTree as xml
from xml.sax.saxutils import escape

import stages

NAMESPACE = "{http://s3.amazonaws.com/doc/2006-03-01/}"


class Storage(stages.Storage):
    """`damage(number, path, version)` has the status or the error of a target, `answer(number, entries)` can replace
    the whole reply to a batch, and `gone(path, number)` can hide or show an object to HEAD."""

    def versions(self, path, version):
        held = self.server.objects.get(path, [])
        return [v for v in held if not version or v[0] == version]

    def note(self, kind, targets):
        with self.server.lock:
            self.server.count[kind] += 1
            self.server.log.append((kind, targets, time.monotonic()))
            return self.server.count[kind]

    def remove(self, path, version):
        """As S3 does it, without an error if there is nothing."""
        held = self.server.objects.get(path, [])
        kept = [v for v in held if version and v[0] != version]
        if kept:
            self.server.objects[path] = kept
        else:
            self.server.objects.pop(path, None)

    def do_HEAD(self):
        path, version = self.target()
        if path.count("/") < 2:
            return super().do_HEAD()
        number = self.note("HEAD", [(path, version)])
        status = self.server.damage and self.server.damage("HEAD", number, path, version)
        if isinstance(status, int):
            return self.reply(status)
        found = status == "there" or (status != "gone" and self.versions(path, version))
        self.reply(200 if found else 404)

    def do_DELETE(self):
        path, version = self.target()
        number = self.note("DELETE", [(path, version)])
        kind = self.server.damage and self.server.damage("DELETE", number, path, version)
        if kind == "slow":
            time.sleep(0.05)
        elif kind == "cut":
            self.close_connection = True
            return None
        elif isinstance(kind, int):
            return self.reply(kind, b"<Error><Code>AccessDenied</Code><Message>no</Message></Error>")
        if kind != "kept":
            with self.server.lock:
                self.remove(path, version)
        return self.reply(204)

    def do_POST(self):
        bucket = self.path.split("?")[0]
        assert self.path.split("?")[1] in ("delete", "delete="), self.path
        body = self.rfile.read(int(self.headers["Content-Length"]))
        assert self.headers["Content-MD5"] == base64.b64encode(hashlib.md5(body).digest()).decode(), self.headers
        root = xml.fromstring(body)
        assert root.tag == NAMESPACE + "Delete" and root.find(NAMESPACE + "Quiet").text == "false", body
        text = lambda entry, name: entry.findtext(NAMESPACE + name) or ""
        targets = [(text(entry, "Key"), text(entry, "VersionId")) for entry in root.findall(NAMESPACE + "Object")]
        number = self.note("POST", [(f"{bucket}/{key}", version) for key, version in targets])
        entries = []
        for key, version in targets:
            path = f"{bucket}/{key}"
            kind = self.server.damage and self.server.damage("POST", number, path, version)
            if isinstance(kind, tuple):
                entries.append(("Error", key, version, *kind))
                continue
            if kind != "kept":
                with self.server.lock:
                    self.remove(path, version)
            entries.append(("Deleted", key, version))
        kind = self.server.damage and self.server.damage("ANSWER", number, entries, "")
        if kind == "slow":
            time.sleep(0.05)
        elif kind == "cut":
            self.close_connection = True
            return None
        elif isinstance(kind, int):
            return self.reply(kind, b"<Error><Code>SlowDown</Code><Message>later</Message></Error>")
        elif isinstance(kind, bytes):
            return self.reply(200, kind)
        elif kind is not None:
            entries = kind
        return self.reply(200, answer(entries))


def answer(entries):
    rows = []
    for name, key, version, *error in entries:
        row = f"<Key>{escape(key)}</Key>" + (f"<VersionId>{escape(version)}</VersionId>" if version else "")
        if error:
            row += f"<Code>{escape(error[0])}</Code><Message>{escape(error[1])}</Message>"
        rows.append(f"<{name}>{row}</{name}>")
    return ('<?xml version="1.0" encoding="UTF-8"?>\n<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
            + "".join(rows) + "</DeleteResult>").encode()
