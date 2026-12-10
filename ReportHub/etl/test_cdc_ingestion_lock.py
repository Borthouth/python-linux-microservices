import os
import re
import time
from contextlib import nullcontext
from types import SimpleNamespace
from unittest import skipUnless
from unittest.mock import MagicMock, patch
from uuid import uuid4

from django.core.cache import cache, caches
from django.core.cache.backends.dummy import DummyCache
from django.test import SimpleTestCase, override_settings

from control_plane.models import CdcTableRebuild, DbChoice, IngestionMode
from etl import tasks


LOCAL_CACHE = {
    "default": {
        "BACKEND": "django.core.cache.backends.locmem.LocMemCache",
        "LOCATION": "cdc-lock-tests",
        "KEY_PREFIX": "test-prefix",
        "VERSION": 3,
    }
}
REDIS_CACHE = {
    "default": {
        "BACKEND": "django_redis.cache.RedisCache",
        "LOCATION": "redis://example.invalid:6379/9",
        "KEY_PREFIX": "test-prefix",
        "VERSION": 3,
        "OPTIONS": {
            "COMPRESSOR": "django_redis.compressors.zlib.ZlibCompressor",
            "IGNORE_EXCEPTIONS": True,
        },
    }
}


class AtomicRedisStub:
    def __init__(self):
        self.values = {}

    def eval(self, script, number_of_keys, key, token):
        if not re.fullmatch(
            r'\s*if redis\.call\("GET", KEYS\[1\]\) == ARGV\[1\] then\s*'
            r'return redis\.call\("DEL", KEYS\[1\]\)\s*end\s*return 0\s*',
            script,
        ):
            raise AssertionError("Unexpected Redis release script")
        if number_of_keys != 1:
            raise AssertionError("Expected one Redis key")
        if self.values.get(key) == token:
            del self.values[key]
            return 1
        return 0


class CdcIngestionLockReleaseTests(SimpleTestCase):
    @override_settings(CACHES=LOCAL_CACHE)
    def test_local_owner_successor_expiry_and_missing(self):
        key = "reporthub:cdc-ingestion:42"
        cache.clear()
        self.assertTrue(cache.add(key, "owner", timeout=900))
        self.assertFalse(tasks._release_cdc_ingestion_lock(key, "old-owner"))
        self.assertEqual(cache.get(key), "owner")
        self.assertTrue(tasks._release_cdc_ingestion_lock(key, "owner"))
        self.assertFalse(tasks._release_cdc_ingestion_lock(key, "owner"))

        self.assertTrue(cache.add(key, "expired", timeout=-1))
        self.assertTrue(cache.add(key, "successor", timeout=900))
        self.assertFalse(tasks._release_cdc_ingestion_lock(key, "expired"))
        self.assertEqual(cache.get(key), "successor")

    @override_settings(CACHES=REDIS_CACHE)
    def test_redis_release_uses_configured_key_and_encoding_atomically(self):
        backend = caches["default"]
        client = backend.client
        redis = AtomicRedisStub()
        key = "reporthub:cdc-ingestion:42"
        redis_key = client.make_key(key)
        old_token = client.encode("old-owner")
        new_token = client.encode("successor")
        self.assertIn("test-prefix:3:", str(redis_key))

        with patch.object(client, "get_client", return_value=redis) as get_client:
            redis.values[redis_key] = old_token
            self.assertTrue(tasks._release_cdc_ingestion_lock(key, "old-owner"))
            self.assertFalse(tasks._release_cdc_ingestion_lock(key, "old-owner"))
            # The old lease expired and another worker acquired it before EVAL.
            redis.values[redis_key] = new_token
            self.assertFalse(tasks._release_cdc_ingestion_lock(key, "old-owner"))
            self.assertEqual(redis.values[redis_key], new_token)
            self.assertTrue(tasks._release_cdc_ingestion_lock(key, "successor"))
        self.assertTrue(all(call.kwargs == {"write": True} for call in get_client.call_args_list))

    @override_settings(CACHES=REDIS_CACHE)
    def test_redis_failure_is_not_suppressed(self):
        client = caches["default"].client
        redis = MagicMock()
        redis.eval.side_effect = ConnectionError("Redis unavailable")
        with patch.object(client, "get_client", return_value=redis):
            with self.assertRaisesMessage(ConnectionError, "Redis unavailable"):
                tasks._release_cdc_ingestion_lock("key", "token")
        with patch.object(client, "add", side_effect=ConnectionError("Redis unavailable")):
            with self.assertRaisesMessage(ConnectionError, "Redis unavailable"):
                tasks._acquire_cdc_ingestion_lock("key", "token")

    def test_unsupported_backend_fails_closed(self):
        with patch.object(tasks, "cache", DummyCache("unused", {})):
            with self.assertRaisesMessage(NotImplementedError, "CDC locks require"):
                tasks._release_cdc_ingestion_lock("key", "token")
            with self.assertRaisesMessage(NotImplementedError, "CDC locks require"):
                tasks._acquire_cdc_ingestion_lock("key", "token")

    def test_ingestion_surfaces_release_failure(self):
        profile = MagicMock(is_active=True, name="source", ingestion_mode=IngestionMode.BATCH)
        task = SimpleNamespace(request=SimpleNamespace(id="task"))
        ch_client = MagicMock()
        with (
            patch.object(tasks.SourceProfile.objects, "get", return_value=profile),
            patch.object(tasks.clickhouse_connect, "get_client", return_value=ch_client),
            patch.object(tasks.cache, "add", return_value=True),
            patch.object(tasks, "_release_cdc_ingestion_lock", side_effect=ConnectionError("release failed")),
        ):
            with self.assertRaisesMessage(ConnectionError, "release failed"):
                tasks._run_scheduled_cdc_ingestion_locked(task, 42, batch_size=1)
        ch_client.close.assert_called_once()

    def test_ingestion_releases_after_failure_and_closes_client(self):
        profile = MagicMock(is_active=True, name="source", ingestion_mode=IngestionMode.BATCH)
        task = SimpleNamespace(request=SimpleNamespace(id="task"))
        ch_client = MagicMock()
        with (
            patch.object(tasks.SourceProfile.objects, "get", return_value=profile),
            patch.object(tasks.clickhouse_connect, "get_client", return_value=ch_client),
            patch.object(tasks.cache, "add", return_value=True),
            patch.object(tasks, "uuid4", return_value=SimpleNamespace(hex="owner")),
            patch.object(tasks, "_release_cdc_ingestion_lock") as release,
        ):
            with self.assertRaisesMessage(RuntimeError, "mode or active state changed"):
                tasks._run_scheduled_cdc_ingestion_locked(task, 42, batch_size=1)
        release.assert_called_once_with("reporthub:cdc-ingestion:42", "owner")
        ch_client.close.assert_called_once()


    def test_rebuild_releases_after_failure_and_closes_client(self):
        profile = MagicMock(
            pk=42, ingestion_mode=IngestionMode.CDC, db_type=DbChoice.POSTGRESQL,
            is_active=True,
        )
        table = MagicMock(source=profile, source_id=42, primary_key_fields=["id"], cdc_managed=True)
        recovery = MagicMock(
            pk=7, status=CdcTableRebuild.Status.CUTOVER_PENDING,
            active_table_checked=True, active_uuid_before="stage", staging_uuid="stage",
        )
        ch_client = MagicMock()
        ch_client.query.return_value.result_rows = [("Atomic",)]
        profile.refresh_from_db.side_effect = RuntimeError("changed")
        with (
            patch.object(tasks.SourceTable.objects, "select_related") as select_related,
            patch.object(tasks.SourceProfile.objects, "select_for_update") as select_for_update,
            patch.object(tasks.CdcToBatchTransition.objects, "filter") as transitions,
            patch.object(tasks.CdcTableRebuild.objects, "get", return_value=recovery),
            patch.object(tasks.transaction, "atomic", return_value=nullcontext()),
            patch.object(tasks.clickhouse_connect, "get_client", return_value=ch_client),
            patch.object(tasks, "source_table_clickhouse_name", return_value="active"),
            patch("etl.cdc._clickhouse_table_uuid", return_value="stage"),
            patch.object(tasks.cache, "add", return_value=True),
            patch.object(tasks, "uuid4", return_value=SimpleNamespace(hex="owner")),
            patch.object(tasks, "_release_cdc_ingestion_lock") as release,
        ):
            select_related.return_value.get.return_value = table
            select_for_update.return_value.get.return_value = profile
            transitions.return_value.exists.return_value = False
            with self.assertRaisesMessage(RuntimeError, "changed"):
                tasks._rebuild_cdc_table(None, 1, 7)
        release.assert_called_once_with("reporthub:cdc-ingestion:42", "owner")
        ch_client.close.assert_called_once()


@skipUnless(
    os.environ.get("REPORTHUB_CDC_LOCK_REDIS_URL"),
    "Set REPORTHUB_CDC_LOCK_REDIS_URL to an isolated Redis instance.",
)
class CdcIngestionRealRedisTests(SimpleTestCase):
    def test_owner_release_and_expired_owner_cannot_delete_successor(self):
        for options in ({}, REDIS_CACHE["default"]["OPTIONS"]):
            with self.subTest(options=options):
                config = {
                    "default": {
                        **REDIS_CACHE["default"],
                        "LOCATION": os.environ["REPORTHUB_CDC_LOCK_REDIS_URL"],
                        "OPTIONS": options,
                    }
                }
                key = f"reporthub:cdc-lock-test:{uuid4().hex}"
                with override_settings(CACHES=config):
                    client = caches["default"].client
                    redis = client.get_client(write=True)
                    redis_key = client.make_key(key)
                    try:
                        self.assertTrue(tasks._acquire_cdc_ingestion_lock(key, "owner"))
                        self.assertFalse(tasks._acquire_cdc_ingestion_lock(key, "competitor"))
                        self.assertFalse(tasks._release_cdc_ingestion_lock(key, "competitor"))
                        self.assertEqual(cache.get(key), "owner")
                        self.assertTrue(tasks._release_cdc_ingestion_lock(key, "owner"))
                        self.assertFalse(tasks._release_cdc_ingestion_lock(key, "owner"))

                        self.assertTrue(tasks._acquire_cdc_ingestion_lock(key, "expired"))
                        self.assertTrue(redis.pexpire(redis_key, 50))
                        deadline = time.monotonic() + 5
                        while redis.exists(redis_key) and time.monotonic() < deadline:
                            time.sleep(0.01)
                        self.assertFalse(redis.exists(redis_key), "Lock did not expire")
                        self.assertTrue(tasks._acquire_cdc_ingestion_lock(key, "successor"))
                        self.assertFalse(tasks._release_cdc_ingestion_lock(key, "expired"))
                        self.assertEqual(cache.get(key), "successor")
                        self.assertTrue(tasks._release_cdc_ingestion_lock(key, "successor"))
                    finally:
                        redis.delete(redis_key)
