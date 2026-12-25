from dataclasses import replace
from datetime import date
from hashlib import sha256
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

import boto3
from botocore.stub import ANY, Stubber

from pulse import bronze

SOURCE = "Adzuna"
DAY = date(2025, 5, 1)
PREFIX = "bronze/source=Adzuna/ingestion_date=2025-05-01/"
LEGACY_KEY = f"{PREFIX}{SOURCE}.json"
OLD = b'[{"id":"100","salary_min":100000}]'
CORRECTED = b'[{"id":"100","salary_min":120000}]'
LANDED_AT = "2025-05-01T12:00:00.123456+00:00"
BUCKET = "pulse-test-fixture"


class BronzeReplayTests(TestCase):
    def test_local_legacy_replay_with_and_without_a_digest_copy(self):
        with (
            TemporaryDirectory() as lake,
            patch.object(
                bronze,
                "settings",
                replace(bronze.settings, data_lake_root=lake, data_lake_backend="local"),
            ),
        ):
            legacy = Path(lake) / LEGACY_KEY
            legacy.parent.mkdir(parents=True)
            legacy.write_bytes(OLD)
            bronze.write_bronze(CORRECTED, SOURCE, DAY)
            original_batches = bronze.bronze_batches(SOURCE, DAY)

            self.assertEqual(bronze.write_bronze(OLD, SOURCE, DAY), str(legacy))
            self.assertEqual(len(list(legacy.parent.glob("*.json"))), 2)
            self.assertEqual(bronze.bronze_batches(SOURCE, DAY), original_batches)

            # Older deployments could assign the stale payload another landing time.
            legacy.with_name(f"{sha256(OLD).hexdigest()}.json").write_bytes(OLD)
            self.assertEqual(bronze.bronze_batches(SOURCE, DAY), original_batches)
            self.assertIn(None, [timestamp for _, timestamp in original_batches])

    def setUp(self):
        self.s3 = boto3.client(
            "s3",
            region_name="us-east-2",
            aws_access_key_id="stub",
            aws_secret_access_key="stub",
        )

    def test_s3_legacy_replay_reuses_archived_object_and_filters_digest_copy(self):
        old_copy = PREFIX + sha256(OLD).hexdigest() + ".json"
        correction = PREFIX + sha256(CORRECTED).hexdigest() + ".json"
        with (
            Stubber(self.s3) as stub,
            patch.object(bronze, "_s3_client", return_value=self.s3),
            patch.object(
                bronze,
                "settings",
                replace(bronze.settings, data_lake_backend="s3", s3_bucket=BUCKET),
            ),
        ):
            legacy_request = {"Bucket": BUCKET, "Key": LEGACY_KEY}
            stub.add_response("get_object", {"Body": BytesIO(OLD)}, legacy_request)
            self.assertEqual(bronze.write_bronze(OLD, SOURCE, DAY), f"s3://{BUCKET}/{LEGACY_KEY}")

            stub.add_response(
                "list_objects_v2",
                {"Contents": [{"Key": key} for key in (old_copy, correction, LEGACY_KEY)]},
                {"Bucket": BUCKET, "Prefix": PREFIX, "Delimiter": "/"},
            )
            stub.add_response("get_object", {"Body": BytesIO(OLD)}, legacy_request)
            stub.add_response(
                "head_object",
                {"Metadata": {"ingested-at": LANDED_AT}},
                {"Bucket": BUCKET, "Key": correction},
            )
            self.assertEqual(
                bronze.bronze_batches(SOURCE, DAY),
                [
                    (f"s3a://{BUCKET}/{correction}", LANDED_AT),
                    (f"s3a://{BUCKET}/{LEGACY_KEY}", None),
                ],
            )
            stub.assert_no_pending_responses()

    def test_s3_replay_for_a_new_batch_still_uses_conditional_put(self):
        key = PREFIX + sha256(CORRECTED).hexdigest() + ".json"
        legacy_request = {"Bucket": BUCKET, "Key": LEGACY_KEY}
        put = {
            "Bucket": BUCKET,
            "Key": key,
            "Body": CORRECTED,
            "IfNoneMatch": "*",
            "Metadata": {"ingested-at": ANY},
        }
        with (
            Stubber(self.s3) as stub,
            patch.object(bronze, "_s3_client", return_value=self.s3),
            patch.object(
                bronze,
                "settings",
                replace(bronze.settings, data_lake_backend="s3", s3_bucket=BUCKET),
            ),
        ):
            stub.add_client_error(
                "get_object", "NoSuchKey", http_status_code=404, expected_params=legacy_request
            )
            stub.add_response("put_object", {}, put)
            self.assertEqual(bronze.write_bronze(CORRECTED, SOURCE, DAY), f"s3://{BUCKET}/{key}")
            stub.add_client_error(
                "get_object", "NoSuchKey", http_status_code=404, expected_params=legacy_request
            )
            stub.add_client_error(
                "put_object", "PreconditionFailed", http_status_code=412, expected_params=put
            )
            self.assertEqual(bronze.write_bronze(CORRECTED, SOURCE, DAY), f"s3://{BUCKET}/{key}")
            stub.assert_no_pending_responses()
