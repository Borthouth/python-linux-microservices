"""Disposable ClickHouse identity and in-flight request experiments."""

from concurrent.futures import ThreadPoolExecutor
import base64
import http.client
import json
import os
import time
from types import SimpleNamespace
import unittest
from urllib.parse import urlencode, urlsplit
from uuid import uuid4

import clickhouse_connect


DIRECT = "http://clickhouse:8123/"
PROXY = "http://proxy:8123"


def request(url, *, method="POST", params=None, data=None, auth=None, connection=None):
    target = urlsplit(url)
    path = target.path or "/"
    if params:
        path += "?" + urlencode(params)
    headers = {}
    if auth:
        token = base64.b64encode(":".join(auth).encode()).decode()
        headers["Authorization"] = f"Basic {token}"
    own_connection = connection is None
    connection = connection or http.client.HTTPConnection(
        target.hostname, target.port, timeout=20,
    )
    try:
        connection.request(method, path, body=data, headers=headers)
        response = connection.getresponse()
        return SimpleNamespace(
            status_code=response.status, text=response.read().decode("utf-8"),
        )
    finally:
        if own_connection:
            connection.close()


class CdcWriterFencingProbe(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.admin = clickhouse_connect.get_client(
            host="clickhouse", port=8123, username="fence_admin",
            password=os.environ["CDC_FENCE_PROBE_PASSWORD"],
        )
        cls.old_password = uuid4().hex
        cls.new_password = uuid4().hex
        cls.ddl_password = uuid4().hex
        cls.admin.command("CREATE DATABASE fence_probe ENGINE = Atomic")
        cls.admin.command(
            "CREATE TABLE fence_probe.events (id UInt64) "
            "ENGINE = MergeTree ORDER BY id"
        )
        cls.admin.command(f"CREATE USER old_writer IDENTIFIED BY '{cls.old_password}'")
        cls.admin.command(f"CREATE USER new_writer IDENTIFIED BY '{cls.new_password}'")
        cls.admin.command(f"CREATE USER ddl_writer IDENTIFIED BY '{cls.ddl_password}'")
        cls.admin.command("GRANT INSERT ON fence_probe.events TO old_writer")
        cls.admin.command("GRANT INSERT ON fence_probe.events TO new_writer")
        cls.admin.command("GRANT ALL ON fence_probe.* TO ddl_writer")

    @classmethod
    def tearDownClass(cls):
        cls.admin.close()

    def setUp(self):
        self.admin.command("TRUNCATE TABLE fence_probe.events")
        self.admin.command("GRANT INSERT ON fence_probe.events TO old_writer")

    def rows(self, table="events"):
        return [
            row[0] for row in self.admin.query(
                f"SELECT id FROM fence_probe.{table} ORDER BY id"
            ).result_rows
        ]

    def generation_tables(self):
        names = [f"probe_{uuid4().hex}" for _ in range(3)]
        for name in names:
            self.admin.command(
                f"CREATE TABLE fence_probe.{name} (id UInt64) "
                "ENGINE = MergeTree ORDER BY id"
            )
        return names

    def table_uuids(self, names):
        return {
            name: self.admin.query(
                "SELECT toString(uuid) FROM system.tables "
                "WHERE database = 'fence_probe' AND name = {name:String}",
                parameters={"name": name},
            ).result_rows[0][0]
            for name in names
        }

    def configure_proxy(self, mode, query_id):
        self.wait_until(
            lambda: request(f"{PROXY}/__fault/state", method="GET").status_code == 200,
            "Proxy did not become ready.",
        )
        response = request(
            f"{PROXY}/__fault/configure",
            data=json.dumps({"mode": mode, "query_id": query_id}),
        )
        self.assertEqual(response.status_code, 200, response.text)

    def wait_for_held_request(self, kind, query_id):
        self.wait_until(
            lambda: json.loads(request(
                f"{PROXY}/__fault/state", method="GET",
            ).text).get("blocked") == {"kind": kind, "query_id": query_id},
            "The proxy did not accept and hold the request.",
        )

    def release_proxy(self):
        response = request(f"{PROXY}/__fault/release")
        self.assertEqual(response.status_code, 200, response.text)

    def wait_until(self, predicate, message):
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            try:
                if predicate():
                    return
            except OSError:
                pass
            time.sleep(0.05)
        self.fail(message)

    def active(self, query_id, minimum_elapsed=0):
        return bool(self.admin.query(
            "SELECT count() FROM system.processes WHERE query_id = {id:String} "
            "AND user = 'old_writer' AND elapsed >= {elapsed:Float64}",
            parameters={"id": query_id, "elapsed": minimum_elapsed},
        ).result_rows[0][0])

    def insert(self, url, query_id, value, *, slow=False, session=None):
        statement = f"INSERT INTO fence_probe.events VALUES ({value})"
        if slow:
            statement = (
                f"INSERT INTO fence_probe.events SELECT toUInt64({value}) "
                "FROM numbers(1) WHERE sleep(3) = 0"
            )
        return request(
            url, params={"query_id": query_id, "wait_end_of_query": "1"},
            data=statement, auth=("old_writer", self.old_password), connection=session,
        )

    def test_revocation_and_accepted_requests(self):
        pending_id = f"pending_{uuid4().hex}"
        old_session = http.client.HTTPConnection("clickhouse", 8123, timeout=10)
        try:
            warm = request(
                DIRECT, data="SELECT 1", auth=("old_writer", self.old_password),
                params={"session_id": "fence_probe_old_session"},
                connection=old_session,
            )
            self.assertEqual(warm.status_code, 200, warm.text)
            self.wait_until(
                lambda: request(f"{PROXY}/__fault/state", method="GET").status_code == 200,
                "Proxy did not become ready.",
            )
            configured = request(
                f"{PROXY}/__fault/configure",
                data=json.dumps({"mode": "delay-insert", "query_id": pending_id}),
            )
            self.assertEqual(configured.status_code, 200, configured.text)
            with ThreadPoolExecutor(max_workers=1) as pool:
                pending = pool.submit(self.insert, f"{PROXY}/", pending_id, 10)
                self.wait_until(
                    lambda: json.loads(request(
                        f"{PROXY}/__fault/state", method="GET",
                    ).text).get("blocked") == {
                        "kind": "insert", "query_id": pending_id,
                    },
                    "The proxy did not accept and hold the request.",
                )
                self.assertFalse(self.active(pending_id))
                self.admin.command("REVOKE INSERT ON fence_probe.events FROM old_writer")
                released = request(f"{PROXY}/__fault/release")
                self.assertEqual(released.status_code, 200, released.text)
                delayed = pending.result(timeout=15)
            self.assertNotEqual(delayed.status_code, 200, delayed.text)
            self.assertIn("ACCESS_DENIED", delayed.text)
            same_session = request(
                DIRECT, data="INSERT INTO fence_probe.events VALUES (11)",
                auth=("old_writer", self.old_password),
                params={"session_id": "fence_probe_old_session"},
                connection=old_session,
            )
            self.assertNotEqual(same_session.status_code, 200, same_session.text)
            self.assertIn("ACCESS_DENIED", same_session.text)
            self.assertEqual(self.rows(), [])
            print("REVOKE_REJECTS_PROXY_HELD_AND_EXISTING_SESSION", flush=True)

            self.admin.command("GRANT INSERT ON fence_probe.events TO old_writer")
            active_id = f"active_{uuid4().hex}"
            with ThreadPoolExecutor(max_workers=1) as pool:
                active = pool.submit(self.insert, DIRECT, active_id, 20, slow=True)
                self.wait_until(
                    lambda: self.active(active_id, minimum_elapsed=0.3),
                    "ClickHouse did not report the first active insert.",
                )
                self.admin.command("REVOKE INSERT ON fence_probe.events FROM old_writer")
                response = active.result(timeout=15)
            self.assertNotEqual(response.status_code, 200, response.text)
            self.assertIn("ACCESS_DENIED", response.text)
            self.assertEqual(self.rows(), [])
            print("REVOKE_REJECTS_TEST_ACTIVE_INSERT", flush=True)

            self.admin.command("GRANT INSERT ON fence_probe.events TO old_writer")
            kill_id = f"kill_{uuid4().hex}"
            with ThreadPoolExecutor(max_workers=1) as pool:
                active = pool.submit(self.insert, DIRECT, kill_id, 30, slow=True)
                self.wait_until(
                    lambda: self.active(kill_id, minimum_elapsed=0.3),
                    "ClickHouse did not report the second active insert.",
                )
                self.admin.command("REVOKE INSERT ON fence_probe.events FROM old_writer")
                self.admin.command(f"KILL QUERY WHERE query_id = '{kill_id}' SYNC")
                killed = active.result(timeout=15)
            self.assertNotEqual(killed.status_code, 200, killed.text)
            self.assertIn("QUERY_WAS_CANCELLED", killed.text)
            self.assertFalse(self.active(kill_id))
            self.assertEqual(self.rows(), [])
            new_writer = request(
                DIRECT, data="INSERT INTO fence_probe.events VALUES (40)",
                auth=("new_writer", self.new_password),
            )
            self.assertEqual(new_writer.status_code, 200, new_writer.text)
            self.assertEqual(self.rows(), [40])
            print("KILL_STOPS_TEST_INSERT_NEW_IDENTITY_WRITES", flush=True)
        finally:
            old_session.close()

    def start_streaming_insert(self, pool, query_id, table="events"):
        statement = (
            f"INSERT INTO fence_probe.{table} SELECT number + 100 FROM numbers(12) "
            "WHERE sleepEachRow(0.4) = 0 SETTINGS max_block_size = 1, "
            "min_insert_block_size_rows = 1, min_insert_block_size_bytes = 0, "
            "max_insert_block_size = 1"
        )
        return pool.submit(
            request, DIRECT, params={"query_id": query_id, "wait_end_of_query": "1"},
            data=statement, auth=("old_writer", self.old_password),
        )

    def wait_for_visible_stream(self, query_id, active, table="events"):
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            written = [row for row in self.rows(table) if row >= 100]
            if written and self.active(query_id):
                return written
            if active.done():
                response = active.result()
                self.fail(
                    f"Insert completed before a visible active write: "
                    f"status={response.status_code}, rows={written}, "
                    f"response={response.text}"
                )
            time.sleep(0.05)
        self.fail("No streaming insert became visible while active.")

    def test_revocation_after_a_streaming_write_has_started(self):
        query_id = f"stream_{uuid4().hex}"
        with ThreadPoolExecutor(max_workers=1) as pool:
            active = self.start_streaming_insert(pool, query_id)
            self.wait_for_visible_stream(query_id, active)
            self.admin.command("REVOKE INSERT ON fence_probe.events FROM old_writer")
            after_revoke = [row for row in self.rows() if row >= 100]
            self.assertTrue(self.active(query_id))
            response = active.result(timeout=15)
        final = [row for row in self.rows() if row >= 100]
        self.assertTrue(set(after_revoke).issubset(final))
        if response.status_code != 200:
            self.assertIn("ACCESS_DENIED", response.text)
        else:
            self.assertEqual(final, list(range(100, 112)))
        print(
            "STREAMING_INSERT_REVOKE_RESULT "
            f"status={response.status_code} visible_at_revoke={len(after_revoke)} "
            f"visible_after_completion={len(final)}",
            flush=True,
        )

    def test_killing_started_streaming_insert_keeps_partial_data(self):
        query_id = f"stream_kill_{uuid4().hex}"
        with ThreadPoolExecutor(max_workers=1) as pool:
            active = self.start_streaming_insert(pool, query_id)
            visible = self.wait_for_visible_stream(query_id, active)
            self.admin.command("REVOKE INSERT ON fence_probe.events FROM old_writer")
            self.admin.command(f"KILL QUERY WHERE query_id = '{query_id}' SYNC")
            response = active.result(timeout=15)
        final = self.rows()
        self.assertNotEqual(response.status_code, 200, response.text)
        self.assertIn("QUERY_WAS_CANCELLED", response.text)
        self.assertFalse(self.active(query_id))
        self.assertTrue(set(visible).issubset(final))
        self.assertGreaterEqual(len(final), 1)
        self.assertLess(len(final), 12)
        print(f"KILLED_STREAMING_INSERT_LEFT_ROWS count={len(final)}", flush=True)

    def test_isolated_generations_retain_old_partial_and_delayed_writes(self):
        live, old_stage, new_stage = self.generation_tables()
        names = [live, old_stage, new_stage]
        self.admin.command(f"INSERT INTO fence_probe.{live} VALUES (1)")
        self.admin.command(f"GRANT INSERT ON fence_probe.{old_stage} TO old_writer")
        self.admin.command(f"GRANT INSERT ON fence_probe.{new_stage} TO new_writer")
        before_uuids = self.table_uuids(names)
        self.assertEqual(len(set(before_uuids.values())), 3)
        query_id = f"old_stream_{uuid4().hex}"
        delayed_id = f"old_delayed_{uuid4().hex}"
        self.configure_proxy("delay-insert", delayed_id)
        with ThreadPoolExecutor(max_workers=2) as pool:
            streaming = self.start_streaming_insert(pool, query_id, table=old_stage)
            self.wait_for_visible_stream(query_id, streaming, table=old_stage)
            delayed = pool.submit(
                request, f"{PROXY}/", params={"query_id": delayed_id},
                data=f"INSERT INTO fence_probe.{old_stage} VALUES (999)",
                auth=("old_writer", self.old_password),
            )
            try:
                self.wait_for_held_request("insert", delayed_id)
                self.assertFalse(self.active(delayed_id))
                rebuilt = request(
                    DIRECT, data=f"INSERT INTO fence_probe.{new_stage} VALUES (200), (201)",
                    auth=("new_writer", self.new_password),
                )
                self.assertEqual(rebuilt.status_code, 200, rebuilt.text)
                for forbidden in (new_stage, live):
                    denied = request(
                        DIRECT, data=f"INSERT INTO fence_probe.{forbidden} VALUES (998)",
                        auth=("old_writer", self.old_password),
                    )
                    self.assertNotEqual(denied.status_code, 200, denied.text)
                    self.assertIn("ACCESS_DENIED", denied.text)
                self.assertTrue(self.active(query_id))
                self.assertEqual(self.rows(live), [1])
                self.assertEqual(self.rows(new_stage), [200, 201])
                self.assertGreaterEqual(len(self.rows(old_stage)), 1)
            finally:
                self.release_proxy()
            delayed_response = delayed.result(timeout=15)
            streaming_response = streaming.result(timeout=15)
        self.assertEqual(delayed_response.status_code, 200, delayed_response.text)
        self.assertEqual(streaming_response.status_code, 200, streaming_response.text)
        self.assertEqual(self.rows(old_stage), list(range(100, 112)) + [999])
        self.assertEqual(self.rows(live), [1])
        self.assertEqual(self.rows(new_stage), [200, 201])
        self.assertEqual(self.table_uuids(names), before_uuids)
        print("DISTINCT_STAGES_ISOLATE_PARTIAL_AND_DELAYED_INSERTS", flush=True)

    def test_delayed_exchange_can_still_replace_live_table(self):
        live, old_stage, new_stage = self.generation_tables()
        names = [live, old_stage, new_stage]
        for name, value in ((live, 1), (old_stage, 11), (new_stage, 21)):
            self.admin.command(f"INSERT INTO fence_probe.{name} VALUES ({value})")
        before_uuids = self.table_uuids(names)
        query_id = f"old_exchange_{uuid4().hex}"
        self.configure_proxy("delay-query", query_id)
        with ThreadPoolExecutor(max_workers=1) as pool:
            pending = pool.submit(
                request, f"{PROXY}/", params={"query_id": query_id},
                data=f"EXCHANGE TABLES fence_probe.{live} AND fence_probe.{old_stage}",
                auth=("ddl_writer", self.ddl_password),
            )
            try:
                self.wait_for_held_request("query", query_id)
                self.assertEqual(self.table_uuids(names), before_uuids)
                self.assertEqual(self.rows(live), [1])
                self.assertEqual(self.rows(old_stage), [11])
                self.assertEqual(self.rows(new_stage), [21])
            finally:
                self.release_proxy()
            response = pending.result(timeout=15)
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(self.rows(live), [11])
        self.assertEqual(self.rows(old_stage), [1])
        self.assertEqual(self.rows(new_stage), [21])
        after_uuids = self.table_uuids(names)
        self.assertEqual(after_uuids[live], before_uuids[old_stage])
        self.assertEqual(after_uuids[old_stage], before_uuids[live])
        self.assertEqual(after_uuids[new_stage], before_uuids[new_stage])
        print("DELAYED_EXCHANGE_REPLACED_LIVE_DESPITE_DISTINCT_STAGE", flush=True)


if __name__ == "__main__":
    unittest.main(verbosity=2)
