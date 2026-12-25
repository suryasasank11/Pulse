# Warehouse retry verification

Bronze stores each distinct payload under its content digest within the source and
logical-date partition. S3 records the UTC landing timestamp in the metadata of the
first successful conditional PUT. Local bronze uses the modification time of the file
published by the first successful atomic link. Replaying identical bytes in the same
partition reuses the existing batch and its timestamp. The logical date continues to
identify the partition Airflow replaces in a single PostgreSQL transaction.
Identical replays of the original `<source>.json` files reuse the archived file.
If a historical replay already created a digest copy of those same bytes, Spark
reads the archived file with its original date-based fallback.

Spark ranks the candidates within a source and date. dbt ranks the resulting rows
across dates. Both select the first row in this descending order, with nulls last.

1. The source update time when present, otherwise the first landing time,
   otherwise midnight UTC on the logical ingestion date.
2. The first landing time.
3. The logical ingestion date.
4. The version ID, a deterministic digest of the normalized posting and its sorted
   skill set. This breaks a tie when the available timestamps cannot establish order.

Adzuna accepts optional `updated_at` or `updated` values. RemoteOK accepts
`updated_at`, and USAJobs accepts `LastModifiedDate` on the descriptor or item
when supplied. Missing or invalid update timestamps fall back to landing time.
Publication dates remain in `posted_at`. The Adzuna and USAJobs public search
examples show publication dates. The fixture deliberately supplies optional update
metadata to exercise that branch. [Adzuna Search](https://developer.adzuna.com/docs/search)
· [USAJobs Search](https://developer.usajobs.gov/api-reference/get-api-search)

The bridge includes skills from the selected posting version. Previously loaded rows
without version IDs fall back to the selected date's unversioned skill pairs. If two
historical rows tie on date and have no version IDs, dbt orders their stored values
deterministically. The original ordering and skill-to-version mapping cannot be
recovered from those warehouse rows.

## Run the fixture

Apply [`sql/00_setup.sql`](../sql/00_setup.sql) before loading versioned Parquet into
an existing PostgreSQL warehouse. The setup adds nullable metadata columns. New
warehouse volumes apply it at initialization. Rebuild the Spark image and the Airflow
image before deploying the updated pipeline.

From the repository root, install the project dependencies and start the standalone
PostgreSQL warehouse. Use the dbt development profile's local defaults or set its
`POSTGRES_*` connection variables. The runner clones the initialized raw table
definitions into uniquely named disposable schema groups and drops only those groups.

```bash
docker compose -f docker-compose.warehouse.yml up -d --wait
docker build -t pulse-spark -f spark/Dockerfile .
python -m tests.verify_warehouse_retries --spark-image pulse-spark
```

Omit `--spark-image` to use an installed `spark-submit`. Pass `--report <path>`
to save a JSON report. The [input batches and expected rows](../tests/fixtures/warehouse_retries/)
cover an exact duplicate, same-day corrections, a late older version, a missing ID,
and a posting with two skills. The checks compare posting IDs, fact keys, titles,
minimum, maximum and average salaries, and the exact posting–skill pairs.
Run `python -m unittest tests.test_bronze_retries` to check archived batch replay
against local storage and an S3 client stub.

The restart scenario confirms the raw load committed and the fact table does not
exist, then opens fresh connections, retries the last load, and builds and verifies
the dbt models. Its recovery timer covers the retried load, dbt build and tests, and
fixture comparisons. The runner invokes the production Spark jobs, warehouse loader,
and dbt models directly.

## Results

Measured locally on December 24, 2026, with Spark 3.5.3, PostgreSQL 16, and dbt
Core 1.11.11. [Full scenario metrics](warehouse_retry_results.json)

| Scenario | Submitted input rows | Distinct postings | Corrections applied | Posting–skill pairs | Duplicate keys or pairs | Missing keys or pairs | Wrong field values | Wrong salaries | Recovery |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Clean load | 9 | 3 | 2 of 2 | 3 | 0 | 0 | 0 | 0 | |
| Identical replay | 13 | 3 | 2 of 2 | 3 | 0 | 0 | 0 | 0 | |
| Restart after load | 9 | 3 | 2 of 2 | 3 | 0 | 0 | 0 | 0 | 5.887 s |

The replay submits the four rows from the original batch again. Bronze retains nine
rows across the three unique batches throughout the test. The input contains one
missing-ID row, which is submitted twice in the replay scenario. No scenario
produced an unexpected posting key or skill pair.

A separate legacy replay retained the corrected $120,000 salary after resubmitting
the archived $100,000 posting and including a stale digest copy. USAJobs read a
digest-named batch and kept the newer version’s salary and skills. The production
dbt profile connected to PostgreSQL with a password containing a double quote
and a backslash.
