"""Have PyIceberg read the tables of the s3-tables driver, and the driver go on with tables of PyIceberg.

This needs the packages `pyiceberg[pyarrow,sql-sqlite]`.
"""

import contextlib
import os
import threading
import time
from urllib.parse import parse_qsl, unquote

# The service does not know the format of bodies with a checksum behind them, and is not on a host of AWS.
os.environ |= {"AWS_REQUEST_CHECKSUM_CALCULATION": "when_required", "AWS_EC2_METADATA_DISABLED": "true"}

import pyarrow  # noqa: E402
import pyarrow.compute  # noqa: E402
from pyiceberg.catalog.memory import InMemoryCatalog  # noqa: E402
from pyiceberg.table import StaticTable  # noqa: E402

import integrity  # noqa: E402
import table_service  # noqa: E402
from table_service import Iceberg  # noqa: E402
from tables import Run, made, step  # noqa: E402

CASES = {}


def case(function):
    CASES[function.__name__.replace("_", "-")] = function
    return function


class Uploads(table_service.Service):
    """PyArrow writes each file as an upload in parts."""

    def store(self, path, data):
        query = dict(parse_qsl(self.sent.partition("?")[2], keep_blank_values=True))
        if self.command == "POST" and "uploads" in query:
            return self.reply(200, b"<InitiateMultipartUploadResult><UploadId>1</UploadId></InitiateMultipartUploadResult>")
        parts = self.server.stored.setdefault(path, {})
        if "partNumber" in query:
            parts[int(query["partNumber"])] = data
            return self.reply(200, headers=[("ETag", '"1"')])
        if self.command == "POST":
            self.server.objects[unquote(path)] = b"".join(data for _, data in sorted(parts.items()))
            return self.reply(200, b"<CompleteMultipartUploadResult><ETag>1</ETag></CompleteMultipartUploadResult>")
        return super().store(path, data)

    do_POST = table_service.Service.serve


@contextlib.contextmanager
def served(server):
    """A service with the tables of another one, and how to reach their files."""
    with table_service.Server({}, {"like": server}, False, None, Uploads) as server:
        # The readers keep their connections.
        server.daemon_threads, server.block_on_close = True, False
        thread = threading.Thread(target=server.serve_forever, args=(0.05,), daemon=True)
        thread.start()
        try:
            yield server, {"s3.endpoint": f"http://127.0.0.1:{server.server_port}", "s3.access-key-id": "fixture",
                           "s3.secret-access-key": integrity.SECRET, "s3.region": "us-east-1"}
        finally:
            server.shutdown()
            thread.join()
        assert server.failure is None, server.failure


def read(table, files, rows, started):
    """What the table has, if each of its files is as the metadata says."""
    found, listed = table.scan().to_arrow(), table.inspect.files()
    assert listed.num_rows == files and sum(listed["record_count"].to_pylist()) == found.num_rows == rows, (listed.num_rows, found.num_rows, rows)
    assert found.schema.names == ["id", "timestamp", "value", "payload"] and not any(column.null_count for column in found.columns), found.schema
    times = pyarrow.compute.min_max(found["timestamp"]).as_py()
    assert started * 1000 - 1 <= times["min"] <= times["max"] <= time.time() * 1000 + 1, (times, started)
    # The bounds of each file let a reader leave it out, so they have to be true.
    middle = pyarrow.compute.quantile(found["id"], 0.5)[0].as_py()
    few = table.scan(row_filter=f"id < {int(middle)}").to_arrow()
    assert few.num_rows == pyarrow.compute.sum(pyarrow.compute.less(found["id"], int(middle))).as_py(), (few.num_rows, middle)
    return found


@case
def another_reader_finds_every_row(run, work):
    for first, count, size in (False, 12, 100000), (True, 12, 100000), (False, 130, 2000):
        started = int(time.time())
        r = run(step("tableWrite", count, targetFileSizeBytes=size), mode=made(first=first))
        rows = sum(file["record_count"] for file in r.iceberg().files)
        with served(r.server) as (_, settings):
            table = StaticTable.from_metadata(r.table().metadata, settings)
            read(table, count, rows, started)
            (summary,) = [one.summary for one in table.snapshots() if one.snapshot_id == table.current_snapshot().snapshot_id]
            assert summary["total-records"] == str(rows) and summary["total-data-files"] == str(count), summary
            history = table.inspect.history()
            assert history.num_rows == min(count, 100) and all(history["is_current_ancestor"].to_pylist()), history


@case
def the_driver_goes_on_with_tables_of_others(run, work):
    started = int(time.time())
    first = run(step("tableWrite", 1), mode=made())
    with served(first.server) as (server, settings):
        written = StaticTable.from_metadata(first.table().metadata, settings)
        data, schema = written.scan().to_arrow(), written.schema()
        catalog = InMemoryCatalog("other", **settings)
        catalog.create_namespace("default")
        kept = server.buckets["spt-tables"]["default"]["spt-bench"]
        table = catalog.create_table("default.one", schema, location=kept.warehouse)
        rows = files = 0
        for change in "created", "appended", "deleted":
            if change == "appended":
                for _ in range(3):
                    table.append(data)
                rows, files = rows + 3 * len(data), files + 3
            elif change == "deleted":
                middle = data["id"][len(data) // 2].as_py()
                table.delete(f"id = {middle}")
                rows, files = table.scan().to_arrow().num_rows, table.inspect.files().num_rows
            kept.metadata = table.metadata_location
            r = run(step("tableWrite", 5, threads=2), mode=made(like=server))
            assert r.code == 0 and r.done()[:2] == (5, 0), (change, r.output, r.said("errors.log"))
            more = sum(r.iceberg().files[i]["record_count"] for i in range(len(r.iceberg().files)) if r.iceberg().files[i]["file_path"][4:] in
                       {path for method, path, _ in r.files if method == "PUT"})
            with served(r.server) as (_, others):
                now = StaticTable.from_metadata(r.table().metadata, others)
                read(now, files + 5, rows + more, started)
                assert now.metadata.table_uuid == table.metadata.table_uuid and now.properties == table.properties, now.metadata


@case
def what_was_known_about_partitions_stays(run, work):
    first = run(step("tableWrite", 1, threads=1), mode=made())
    with served(first.server) as (server, settings):
        written = StaticTable.from_metadata(first.table().metadata, settings)
        data = written.scan().to_arrow()
        catalog = InMemoryCatalog("other", **settings)
        catalog.create_namespace("default")
        kept = server.buckets["spt-tables"]["default"]["spt-bench"]
        table = catalog.create_table("default.one", written.schema(), location=kept.warehouse)
        # The table gets a file with partitions, and has none afterwards.
        table.update_spec().add_identity("value").commit()
        table.append(data.set_column(2, data.schema.field("value"), pyarrow.array([0.5] * len(data))))
        table.update_spec().remove_field("value").commit()
        kept.metadata = table.metadata_location
        now = Iceberg(server.objects, kept.metadata)
        (before,) = now.manifests
        assert before["partitions"][0]["lower_bound"], before
        for known in before["partitions"], None:
            # A writer does not have to say anything about them.
            listed = table_service.written(now.list.schema, [before | {"partitions": known}], now.list.about)
            server.objects["/" + now.snapshot["manifest-list"][5:]] = listed
            r = run(step("tableWrite", 1, threads=1), mode=made(like=server))
            assert r.code == 0, (r.output, r.said("errors.log"))
            manifests = {one["partition_spec_id"]: one for one in r.iceberg().manifests}
            after = manifests.pop(before["partition_spec_id"])
            assert after["partitions"] == known, (known, after)
            assert [one["partitions"] for one in manifests.values()] == [[]], manifests


if __name__ == "__main__":
    integrity.main(CASES, launch=Run)
