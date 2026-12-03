# Ingest original Milan files into Bronze

Bronze is the durable copy of what the publisher supplied. Each completed file has two objects in the local MinIO bucket: the unchanged daily text and a small JSON manifest. The manifest is the receipt that downstream jobs can trust. Consumers discover **manifests** rather than listing raw objects, because an upload can finish before its receipt is written.

## Run a day

Start in the repository root after the [foundation setup](foundations.md). On a fresh installation, put a unique username and a randomly generated password of at least 16 characters in the two MinIO fields of your private .env. The existing installation has generated credentials. Install the dependencies in requirements.txt into the project virtual environment. Docker Compose runs one MinIO server on loopback port 19000 and persists objects in a project-specific named volume.

```powershell
.\.venv\Scripts\python -m pip install -r requirements.txt
docker compose up -d --build minio
.\.venv\Scripts\python -m src.ingestion.batch --start 2013-11-01
.\.venv\Scripts\python -m src.ingestion.batch --start 2013-11-01
```

The first infrastructure build needs internet access for the Go toolchain image, MinIO Community source and Go dependencies. Compilation is capped at two concurrent jobs. Once the image is built, existing local data can be ingested offline. The first batch invocation should log COMPLETE with file and row counts. The second should log SKIPPED and the same manifest key. Linux uses the same Compose commands and replaces the Python executable with .venv/bin/python. This Linux CLI variant is unverified.

Place additional cataloged originals in data/raw and set --end to include the last date you want. A range processes one file at a time, so an unavailable second file does not undo the first day's commit. Fix the missing input and repeat the range. A failed command exits with a nonzero status suitable for later orchestration.

## Read the implementation

**Verified example.** On 2 December 2026 the first run for 1 November 2013 committed 322,874,887 bytes and 4,842,625 rows. All rows passed the Phase 2 checks and there were zero byte-level duplicate rows. The rerun logged SKIPPED. After restarting MinIO, the Bronze prefix contained exactly one original and one manifest. Reading the stored original back produced the publisher's MD5, `658c49f8e3c7910bd3bb2bafbf62cdce`. The opt-in test suite also passed all 18 tests.

1. **Select and verify.** The filenames, lengths and MD5 values come from the pinned Harvard catalog. Check the local original even on a rerun so an altered download cannot silently pass. The date and hash determine the same object keys every time.
2. **Inspect.** Validate every line with the Phase 1 parser. Count invalid rows and record up to 20 line numbers with reasons. Keep the entire original intact so every rejected line can be revisited. Blank measures are allowed. Exact duplicate detection hashes valid row bytes excluding their line ending. A temporary SQLite table groups those hashes on disk to bound memory. Different textual encodings of the same value and conflicting measurements for a shared business key require Silver-level handling.
3. **Land.** Send the original with a single conditional S3 PUT and a Content-MD5 header. The server verifies the payload. Verify the stored length and ETag before committing. The ETag comparison applies to this project's single-part unencrypted upload.
4. **Commit.** Publish the JSON receipt with create-only semantics. It records publisher identifiers, checksum, counts, scan time, commit timestamp and the raw object key. A rerun checks the manifest and stored original and skips row parsing. If the process stopped between upload and commit, the retry rescans the file, verifies the stored object and completes the missing receipt.

Row accounting follows two identities: source rows = valid rows + rejected rows, and valid rows = distinct valid rows + duplicate valid rows. A completed Bronze landing can contain rejected records. Keep those counts visible when deciding what Silver may consume. If an existing object disagrees with the manifest's expected original, ingestion fails so an operator can investigate.

## Inspect and troubleshoot

Run the following read-only command to retrieve the committed JSON from MinIO. The manifest includes the original object's key and the counts reconciled during ingestion.

```powershell
.\.venv\Scripts\python -m src.ingestion.batch --start 2013-11-01 --show-manifest
```

- Run `docker compose ps` for service state and `docker compose logs --tail 30 minio` for startup errors. A connection error means the API may still be starting or the configured endpoint is wrong. If port 19000 is occupied, change TELECOMPULSE_MINIO_PORT in .env and recreate the service.
- A size or MD5 error means the source differs from Harvard's catalog. Recheck the original download, extraction and filename. Keep raw files as bytes. Opening and saving a file in a text editor can change its line endings.
- Allow room for a temporary SQLite file and sort workspace. A disk-full error leaves the original intact. Release space and rerun. An abrupt process kill can leave a temporary scratch directory under data/processed/scratch.
- Use `docker compose stop minio` to release service memory and `docker compose start minio` to resume. The named volume retains Bronze. Removing the volume would erase the local object store.

## Test the recovery contract

The normal pytest run checks parser behavior, malformed records, duplicates and range selection offline. The opt-in integration test uses the local MinIO API and a unique temporary test bucket. It inserts one invented valid row twice and one malformed row, interrupts just before manifest creation, retries and checks the stored bytes, receipt counts and no-rescan behavior. It removes only its own temporary bucket.

```powershell
$env:TELECOMPULSE_TEST_MINIO = '1'
.\.venv\Scripts\python -m pytest -q
Remove-Item Env:TELECOMPULSE_TEST_MINIO
```

**Exercise.** Run the same historical date twice and compare the logged statuses. Explain why there is still one original and one receipt. Then locate the two completeness identities in the test assertions.

**Interview questions.** Why write the receipt last? What work still happens on a skipped date? Why would deduplicating Bronze originals make a future audit harder?
