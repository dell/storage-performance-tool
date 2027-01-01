"""A small S3 Tables service, and a reader for the Iceberg tables in it.

The service has both APIs at one address: that of the tables and plain S3 for
their files. Like the real one, it accepts a commit only with the version token
of the one before it, and says of a new table only where its files belong.
"""

import copy
import hashlib
import hmac
import json
import re
import struct
import uuid
import zlib
from urllib.parse import parse_qsl, quote, unquote, unquote_to_bytes

import integrity

ARN = "arn:aws:s3tables:us-east-1:111122223333:bucket/"
# Requests about tables, and what to call them. The ARN of a bucket is one part of a path.
CALLS = [(method, re.compile(pattern), name) for method, pattern, name in (
    ("PUT", "/buckets", "CreateTableBucket"),
    ("GET", "/buckets", "ListTableBuckets"),
    ("PUT", "/namespaces/([^/]+)", "CreateNamespace"),
    ("PUT", "/tables/([^/]+)/([^/]+)", "CreateTable"),
    ("GET", "/tables/([^/]+)", "ListTables"),
    ("GET", "/get-table", "GetTable"),
    ("GET", "/tables/([^/]+)/([^/]+)/([^/]+)/metadata-location", "GetTableMetadataLocation"),
    ("PUT", "/tables/([^/]+)/([^/]+)/([^/]+)/metadata-location", "UpdateTableMetadataLocation"),
    ("PUT", "/tables/([^/]+)/([^/]+)/([^/]+)/maintenance/([^/]+)", "PutTableMaintenanceConfiguration"),
)]


def signature(request, service, encoded):
    """The Authorization of a request to a service, which signs a path as it was sent or `encoded` once more."""
    headers, (path, _, query) = request.headers, request.sent.partition("?")
    scope, signed = re.search(r"Credential=[^/]+/([^,]+), *SignedHeaders=([^,]+)", headers["Authorization"]).groups()
    amazon = {name.lower() for name in headers if name.lower().startswith("x-amz-")}
    assert {"host", *amazon} <= set(signed.split(";")), signed
    assert scope.split("/")[1:] == ["us-east-1", service, "aws4_request"], scope
    once = lambda text: quote(unquote(text), safe="-._~")
    pairs = sorted(tuple(map(once, part.partition("=")[::2])) for part in query.split("&") if part)
    lines = [f"{name}:{' '.join(headers[name].split())}\n" for name in signed.split(";")]
    text = "\n".join([request.command, quote(path, safe="/-._~") if encoded else path, "&".join(map("=".join, pairs)),
                      "".join(lines), signed, headers["x-amz-content-sha256"]])
    text = "\n".join(["AWS4-HMAC-SHA256", headers["x-amz-date"], scope, integrity.sha(text.encode("latin-1"))])
    key = b"AWS4" + integrity.SECRET.encode()
    for part in [*scope.split("/"), text]:
        key = hmac.new(key, part.encode(), hashlib.sha256).digest()
    return f"AWS4-HMAC-SHA256 Credential=fixture/{scope}, SignedHeaders={signed}, Signature={key.hex()}"


class Table:
    def __init__(self, fields=None):
        self.place = f"{uuid.uuid4()}--table-s3"
        self.token, self.metadata, self.fields = uuid.uuid4().hex[:20], None, fields
        self.commits, self.maintenance = [], None

    @property
    def warehouse(self):
        return f"s3://{self.place}"


class Service(integrity.Storage):
    def signs(self, service, encoded):
        given = re.sub(r", +", ", ", self.headers["Authorization"])
        return given == signature(self, service, encoded)

    def answer(self, status, **body):
        kind = {404: "NotFoundException", 409: "ConflictException", 400: "BadRequestException", 503: "ServiceUnavailable"}
        headers = [("Content-Type", "application/json")] + [("x-amzn-ErrorType", kind.get(status, "Failure"))] * (status >= 400)
        self.reply(status, json.dumps(body).encode() if body else b"", headers)

    def serve(self):
        path, _, query = self.sent.partition("?")
        data = self.rfile.read(int(self.headers["Content-Length"] or 0))
        given = self.headers["x-amz-content-sha256"]
        assert given in ("UNSIGNED-PAYLOAD", integrity.sha(data)), given
        found = re.search("/(s3|s3tables)/aws4_request", self.headers["Authorization"])[1]
        if found == "s3":
            assert self.signs("s3", False), self.sent
            return self.store(path, data)
        encoded = self.signs("s3tables", True)
        assert encoded or self.signs("s3tables", False), self.sent
        for method, pattern, name in CALLS:
            match = pattern.fullmatch(path)
            if match and method == self.command:
                break
        else:
            raise AssertionError(f"unknown request {self.command} {self.sent}")
        given = [unquote(part) for part in match.groups()]
        assert all("/" not in quote(part, safe="") for part in given)
        server, body = self.server, json.loads(data) if data else {}
        with server.lock:
            server.count[name] += 1
            server.calls.append((name, given, dict(parse_qsl(query)), body, encoded))
            status, body = server.act(name, given, dict(parse_qsl(query)), body)
        if status is None:  # Nobody answers.
            self.close_connection = True
            return None
        return self.answer(status, **body)

    def store(self, path, data):
        server, path = self.server, unquote_to_bytes(path).decode()
        with server.lock:
            server.count[self.command] += 1
            server.files.append((self.command, path, len(data)))
            status = server.damage(self.command, path, server.count[self.command]) if server.damage else None
            if not status and self.command == "PUT":
                server.objects[path] = data
        if status:
            return self.reply(status)
        if self.command == "PUT":
            return self.reply(200, headers=[("ETag", f'"{hashlib.md5(data).hexdigest()}"')])
        data = server.objects.get(path)
        if data is None:
            return self.reply(404)
        first, last = re.fullmatch(r"bytes=(\d+)-(\d*)", self.headers["Range"] or "bytes=0-").groups()
        part = data[int(first):int(last) + 1 if last else None]
        headers = [("Accept-Ranges", "bytes")]
        if self.headers["Range"]:
            headers.append(("Content-Range", f"bytes {first}-{int(first) + len(part) - 1}/{len(data)}"))
        if self.command == "HEAD":
            return self.reply(200, b"", headers, len(data))
        return self.reply(206 if self.headers["Range"] else 200, part, headers)

    do_GET = do_PUT = do_HEAD = do_DELETE = serve


class Server(integrity.Server):
    """`mode` is a dict: `there` are the names of table buckets that exist, `tables` what they have, `first` whether a new table has metadata,
    `replies` the answers for the n-th call of a name, `like` a server with the same tables, `compacts` what a service does for a table after its
    maintenance was asked for, `changes` what happens before the n-th call of a name, and `page` how many entries a list has at most."""

    def __init__(self, *args):
        super().__init__(*args)
        self.mode = self.mode or {}
        self.calls, self.files = [], []
        self.buckets = dict.fromkeys(self.mode.get("there", ()), None)
        self.buckets = {name: {} for name in self.buckets}  # Of which each has namespaces with tables.
        if like := self.mode.get("like"):
            self.buckets, self.objects = copy.deepcopy((like.buckets, like.objects))
        for bucket, namespace, name in self.mode.get("tables", ()) if not like else ():
            table = self.buckets[bucket].setdefault(namespace, {})[name] = Table()
            if self.mode.get("first"):
                self.begin(table)

    def act(self, name, given, query, body):
        number = self.count[name]
        reply = self.mode.get("replies", {}).get((name, number)) or self.mode.get("replies", {}).get((name, None))
        if change := self.mode.get("changes", {}).get((name, number)):
            change(self)
        # What a client does not hear about can have happened.
        if reply and not isinstance(reply, tuple):
            return reply, {"message": "refused"}
        status, body = getattr(self, "do_" + name)(given, query, body)
        return (reply[0], {}) if reply else (status, body)

    def bucket(self, arn):
        # v5 names the bucket if it does not know its ARN.
        return self.buckets.get(arn.removeprefix(ARN))

    def page(self, name, entries, query):
        """One page of a list, whose next one begins at the token."""
        first, size = int(query.get("continuationToken", 0)), self.mode.get("page", 1000)
        more = {"continuationToken": str(first + size)} if len(entries) > first + size else {}
        return 200, {name: entries[first:first + size], **more}

    def do_CreateTableBucket(self, _, query, body):
        if body["name"] in self.buckets:
            return 409, {"message": "The bucket exists."}
        self.buckets[body["name"]] = {}
        return 200, {"arn": ARN + body["name"]}

    def do_ListTableBuckets(self, _, query, body):
        return self.page("tableBuckets", [{"arn": ARN + name, "name": name, "ownerAccountId": "111122223333",
                                          "createdAt": "2027-01-01T00:00:00Z"} for name in sorted(self.buckets)
                                         if name.startswith(query.get("prefix", ""))], query)

    def do_CreateNamespace(self, given, query, body):
        bucket, (name,) = self.bucket(given[0]), body["namespace"]
        if bucket is None:
            return 404, {"message": "No such bucket."}
        if name in bucket:
            return 409, {"message": "The namespace exists."}
        bucket[name] = {}
        return 200, {"namespace": [name], "tableBucketARN": ARN + given[0].removeprefix(ARN)}

    def do_CreateTable(self, given, query, body):
        tables = (self.bucket(given[0]) or {}).get(given[1])
        assert body["format"] == "ICEBERG", body
        if tables is None:
            return 404, {"message": "No such namespace."}
        if body["name"] in tables:
            return 409, {"message": "The table exists."}
        table = tables[body["name"]] = Table()
        if self.mode.get("first"):
            self.begin(table)
        return 200, {"tableARN": f"{ARN}x/table/{table.place}", "versionToken": table.token}

    def begin(self, table):
        """An empty table, which has no snapshot yet."""
        table.metadata = f"{table.warehouse}/metadata/00000-{uuid.uuid4()}.metadata.json"
        self.objects["/" + table.metadata[5:]] = json.dumps({
            "format-version": 2, "table-uuid": str(uuid.uuid4()), "location": table.warehouse, "last-sequence-number": 0,
            "last-updated-ms": 1, "last-column-id": 0, "current-schema-id": 0, "default-spec-id": 0, "last-partition-id": 999,
            "schemas": [{"type": "struct", "schema-id": 0, "fields": []}], "partition-specs": [{"spec-id": 0, "fields": []}],
            "sort-orders": [{"order-id": 0, "fields": []}], "default-sort-order-id": 0, "properties": {"owner": "fixture"},
        }).encode()

    def table(self, given):
        return ((self.bucket(given[0]) or {}).get(given[1]) or {}).get(given[2])

    def do_ListTables(self, given, query, body):
        tables = (self.bucket(given[0]) or {}).get(query["namespace"])
        if tables is None:
            return 404, {"message": "No such namespace."}
        return self.page("tables", [{"name": name, "namespace": [query["namespace"]]} for name in sorted(tables)], query)

    def do_GetTable(self, given, query, body):
        table = self.table([query["tableBucketARN"], query["namespace"], query["name"]])
        return (200, {"name": query["name"], "versionToken": table.token}) if table else (404, {"message": "No such table."})

    def do_GetTableMetadataLocation(self, given, query, body):
        table = self.table(given)
        if not table:
            return 404, {"message": "No such table."}
        if table.maintenance and self.mode.get("compacts"):
            self.mode["compacts"](self, table)
        return 200, {"versionToken": table.token, "warehouseLocation": table.warehouse,
                     **({"metadataLocation": table.metadata} if table.metadata else {})}

    def do_UpdateTableMetadataLocation(self, given, query, body):
        table, place = self.table(given), body["metadataLocation"]
        if not table:
            return 404, {"message": "No such table."}
        if body["versionToken"] != table.token:
            return 409, {"message": "The table has changed."}
        assert place.startswith(table.warehouse + "/") and place.endswith(".metadata.json"), place
        self.commit(table, place)
        return 200, {"name": given[2], "namespace": [given[1]], "metadataLocation": place, "versionToken": table.token}

    def commit(self, table, place):
        assert "/" + place[5:] in self.objects, place
        table.token, table.metadata = uuid.uuid4().hex[:20], place
        table.commits.append(place)

    def replace(self, table):
        """Have one file with everything take the place of those of the table, as a compaction does."""
        found, folder = Iceberg(self.objects, table.metadata), f"{table.warehouse}/metadata/"
        about, now, number, name = found.metadata, found.snapshot, uuid.uuid4().int >> 66, uuid.uuid4()
        sequence, sizes = now["sequence-number"] + 1, [sum(one[key] for one in found.files) for key in ("record_count", "file_size_in_bytes")]
        whole = found.files[0] | {"file_path": f"{table.warehouse}/data/{name}.parquet", "record_count": sizes[0], "file_size_in_bytes": sizes[1]}
        gone = [entry | {"status": 2, "snapshot_id": number} | {key: entry[key] or manifest["sequence_number"] for key in ("sequence_number", "file_sequence_number")}
                for manifest, entry in found.entries if entry["status"] != 2]
        new = {"status": 1, "snapshot_id": number, "sequence_number": None, "file_sequence_number": None, "data_file": whole}
        kind, manifests = Avro(found.get(found.manifests[0]["manifest_path"])), []
        for part, entries in enumerate(([new], gone)):
            place, data = f"{folder}{name}-m{part}.avro", written(kind.schema, entries, kind.about)
            self.objects["/" + place[5:]] = data
            manifests.append(found.manifests[0] | {
                "manifest_path": place, "manifest_length": len(data), "added_snapshot_id": number, "sequence_number": sequence,
                "min_sequence_number": sequence if part == 0 else 1, "existing_files_count": 0, "existing_rows_count": 0,
                "added_files_count": [1, 0][part], "added_rows_count": [sizes[0], 0][part],
                "deleted_files_count": [0, len(gone)][part], "deleted_rows_count": [0, sizes[0]][part]})
        place = f"{folder}snap-{number}-1-{name}.avro"
        self.objects["/" + place[5:]] = written(found.list.schema, manifests, found.list.about)
        about["snapshots"].append({
            "snapshot-id": number, "parent-snapshot-id": now["snapshot-id"], "sequence-number": sequence, "timestamp-ms": now["timestamp-ms"] + 1,
            "manifest-list": place, "schema-id": now["schema-id"],
            "summary": {"operation": "replace", "total-data-files": "1", "total-records": str(sizes[0]), "total-files-size": str(sizes[1])}})
        about |= {"current-snapshot-id": number, "last-sequence-number": sequence, "last-updated-ms": now["timestamp-ms"] + 1}
        about["refs"]["main"]["snapshot-id"] = number
        about["metadata-log"].append({"metadata-file": table.metadata, "timestamp-ms": now["timestamp-ms"]})
        place = f"{folder}{sequence:05}-{name}.metadata.json"
        self.objects["/" + place[5:]] = json.dumps(about).encode()
        self.commit(table, place)

    def do_PutTableMaintenanceConfiguration(self, given, query, body):
        table = self.table(given)
        assert given[3] == "icebergCompaction", given
        table.maintenance = body["value"]
        return 204, {}


def written(schema, records, about):
    """An Avro file with these records and this metadata, which another one with the schema had."""
    names, out = {}, bytearray()

    def number(value):
        value = value << 1 ^ value >> 63
        while value > 127:
            out.append(value & 127 | 128)
            value >>= 7
        out.append(value)

    def text(value):
        value = value.encode() if isinstance(value, str) else value
        number(len(value)), out.extend(value)

    def write(schema, value):
        if isinstance(schema, list):
            place = next(i for i, one in enumerate(schema) if (one == "null") == (value is None))
            return number(place), write(schema[place], value)
        kind = schema if isinstance(schema, str) else schema["type"]
        if isinstance(schema, dict) and "name" in schema:
            names[schema["name"]] = schema
        if kind in names and isinstance(schema, str):
            return write(names[kind], value)
        match kind:
            case "null":
                pass
            case "boolean":
                out.append(value)
            case "int" | "long":
                number(value)
            case "double":
                out.extend(struct.pack("<d", value))
            case "bytes" | "string":
                text(value)
            case "fixed":
                out.extend(value)
            case "array" | "map":
                if value:
                    number(len(value))
                for one in value:
                    write(schema["items"], one) if kind == "array" else (text(one), write(schema["values"], value[one]))
                number(0)
            case "record":
                for field in schema["fields"]:
                    write(field["type"], value[field["name"]])
            case _:
                raise AssertionError(schema)

    for record in records:
        write(schema, record)
    block, sync = bytes(out), uuid.uuid4().bytes
    out[:] = b"Obj\1"
    write({"type": "map", "values": "bytes"}, about | {"avro.codec": b"null"})
    out.extend(sync), number(len(records)), text(block), out.extend(sync)
    return bytes(out)


class Avro:
    """The records of an Avro file, and the metadata of its header."""

    def __init__(self, data):
        self.data, self.at, self.names = data, 0, {}
        assert self.take(4) == b"Obj\1"
        self.about = self.read({"type": "map", "values": "bytes"})
        self.schema, sync = json.loads(self.about["avro.schema"]), self.take(16)
        codec = self.about.get("avro.codec", b"null")
        self.records = []
        while self.at < len(data):
            number, block = self.number(), self.read("bytes")
            assert self.take(16) == sync
            if codec == b"deflate":
                block = zlib.decompress(block, -15)
            inner = object.__new__(Avro)
            inner.data, inner.at, inner.names = block, 0, self.names
            self.records += [inner.read(self.schema) for _ in range(number)]
            assert inner.at == len(block)

    def take(self, n):
        self.at += n
        assert self.at <= len(self.data)
        return self.data[self.at - n:self.at]

    def number(self):
        value = shift = 0
        while True:
            (byte,) = self.take(1)
            value |= (byte & 127) << shift
            shift += 7
            if byte < 128:
                return value >> 1 ^ -(value & 1)

    def blocks(self, one):
        while number := self.number():
            if number < 0:
                number = -number
                self.number()
            yield from (one() for _ in range(number))

    def read(self, schema):
        if isinstance(schema, list):
            return self.read(schema[self.number()])
        kind = schema if isinstance(schema, str) else schema["type"]
        if isinstance(schema, dict) and "name" in schema:
            self.names[schema["name"]] = schema
        if kind in self.names and isinstance(schema, str):
            return self.read(self.names[kind])
        match kind:
            case "null":
                return None
            case "boolean":
                return self.take(1) == b"\1"
            case "int" | "long":
                return self.number()
            case "double":
                return struct.unpack("<d", self.take(8))[0]
            case "bytes":
                return self.take(self.number())
            case "string":
                return self.take(self.number()).decode()
            case "fixed":
                return self.take(schema["size"])
            case "array":
                return list(self.blocks(lambda: self.read(schema["items"])))
            case "map":
                return dict(self.blocks(lambda: (self.read("string"), self.read(schema["values"]))))
            case "record":
                return {field["name"]: self.read(field["type"]) for field in schema["fields"]}
        raise AssertionError(schema)


class Iceberg:
    """The current snapshot of a table and what it names."""

    def __init__(self, objects, place):
        self.get = lambda uri: objects["/" + uri.removeprefix("s3://")]
        self.metadata = json.loads(self.get(place))
        found = [one for one in self.metadata.get("snapshots", []) if one["snapshot-id"] == self.metadata.get("current-snapshot-id")]
        self.snapshot = found[0] if found else None
        self.list = Avro(self.get(self.snapshot["manifest-list"])) if found else None
        self.manifests = self.list.records if found else []
        self.entries = [(manifest, entry) for manifest in self.manifests for entry in Avro(self.get(manifest["manifest_path"])).records]
        self.files = [entry["data_file"] for _, entry in self.entries if entry["status"] != 2]
