# Phase 1 · Inspect a daily Milan file

## Reproduce the environment

From the repository root, create a virtual environment, install dependencies into its private Python, then copy the settings template on first setup. Skip the copy if you already customized .env.

```powershell
python -m venv .venv
.\.venv\Scripts\python -m pip install -r requirements.txt
Copy-Item .env.example .env
.\.venv\Scripts\python -m pytest -q
```

For Linux with Python 3.12 and its venv module installed, the equivalent commands below are unverified on Linux.

```bash
python3.12 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
cp -n .env.example .env
.venv/bin/python -m pytest -q
```

Calling the environment's Python explicitly avoids activation and PowerShell execution-policy changes. Successful installation makes pytest and python-dotenv available inside the project. If a module is missing, check which interpreter ran the command. No containers are needed for this stage.

## Read the inspector

Follow [the implementation](../src/inspection.py) from `main` to `create_sample` and then `inspect_row`.

1. **Find the input.** The shell environment overrides .env. A relative raw or sample directory resolves from the repository root. The date selects a daily filename in the [local catalog](../config/milan-v1.3.json), transcribed from Harvard's version 1.3 metadata. The file flag overrides the raw directory. Use the date flag as well when inspecting another day.
2. **Verify the original.** Compare the byte size, then update a checksum for each line read in binary mode. Binary mode preserves the original line endings. Comparing the final digest with Harvard's MD5 detects a changed or incomplete download. Reading line by line bounds memory even when the original is hundreds of megabytes.
3. **Inspect the prefix.** For up to the configured sample limit, split on tabs after removing only the line ending. A trailing tab can represent a missing internet measure. Removing all whitespace would lose that field. Check the number of columns, grid ID, ten-minute timestamp, country code and finite nonnegative measurements. The first 10,000 rows of the verified 1 November file passed these checks. The first line was a data record with four empty trailing measures. A complete-day ingestion will still need to check the remaining rows.
4. **Publish the pair.** Write sample bytes and a JSON report in a temporary directory. Rename that directory into place after checksum verification. A failure leaves no finished sample. Existing samples are protected from replacement. The original stays where it was. Only the selected lines have undergone schema inspection. The entire file has undergone the checksum check.

## Explore the result

Change the sample limit to 100 in .env and run the inspector again. Compare the new report with the 10,000-row report. Find a missing measure and explain how it differs from a measured zero. The first rows may cover only a few squares, so save city-wide conclusions for a complete day.

For interviews, practice answering two questions. Why can a file of the right size still be wrong? Why can two rows for the same square and interval both be valid? The checksum checks byte content, while the country code is part of the source observation's grain.

## If download or inspection fails

The direct download API previously returned a guestbook message. Use the browser workflow in the README. If the file is elsewhere, supply its actual path with --file. If a size check fails, compare the extracted original with the catalog. If an existing sample is reported, inspect its report or select another output directory. If parsing fails, record the source line number and error before changing the parser.
