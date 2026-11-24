# Patron Tools - Detailed Documentation

Comprehensive guide to patron management scripts for OCLC WMS.

## Table of Contents
- [Helper Modules](#helper-modules)
- [data_fetcher.py - Download Reports](#data_fetcherpy---download-reports)
- [circ_patron_reload.py - Patron Reloads](#circ_patron_reloadpy---patron-reloads)
- [build_patron_updates.py - Updates from Exception Reports](#build_patron_updatespy---updates-from-exception-reports)
- [check_source.py - Campus Source Values](#check_sourcepy---campus-source-values)
- [strip_barcode_prefix.py - Remove a Barcode Prefix](#strip_barcode_prefixpy---remove-a-barcode-prefix)
- [kpy_new_patrons.py - New KCU Patrons from a Workbook](#kpy_new_patronspy---new-kcu-patrons-from-a-workbook)
- [delete_expired_patrons.py - Delete Expired Patrons](#delete_expired_patronspy---delete-expired-patrons)
- [idm_blank_patron_tool.py - Blank-Name Patron Review & Delete](#idm_blank_patron_toolpy---blank-name-patron-review--delete)
- [Required Files](#required-files)
- [patron_updates.txt Format](#patron_updatestxt-format)
- [Advanced Usage](#advanced-usage)

---

## Helper Modules

These utility modules provide shared functionality across all patron tools. You don't run these directly, but understanding what they do helps when troubleshooting.

### sftp_utils.py

**Purpose**: Handles all OCLC SFTP connections and file transfers.

**Key Functions**:
- `get_credentials(lib_code)` - Loads username/password from `.env`
- `connect_sftp(user, pwd, verify=True)` - Establishes secure connection with fingerprint verification
- `download_file(sftp, remote_dir, filename, local_dir)` - Downloads files with caching (skips if already downloaded)
- `list_remote_files(sftp, remote_dir)` - Lists files in remote directory
- `print_server_fingerprint()` - Displays server fingerprint for initial setup

**When to use it directly**: You won't - other scripts import and use these functions automatically.

### file_utils.py

**Purpose**: Reads and parses various delimited file formats (CSV, TSV, pipe-delimited).

**Key Functions**:
- `safe_read_txt(path)` - Auto-detects delimiter and reads file as DataFrame
- `load_headers(headers_file)` - Loads tab-delimited column headers
- `extract_first_part_from_pipe_delimited(value, field_name)` - Extracts first segment from pipe-delimited IdM fields
- `extract_last_part_from_pipe_delimited(value, field_name)` - Extracts last segment from pipe-delimited IdM fields
- `analyze_pipe_delimited_patterns(df, column_name)` - Analyzes and warns about multi-valued fields
- `find_latest_patron_report(symbol, search_dirs)` - Finds the newest `ABC.Circulation_Patron_Report_Full.YYYYMMDD.txt/.csv` across several folders (earlier folder wins a date tie)

**Why this matters**: Your OCLC data may contain pipe-delimited values like `old_value|new_value|another_value`. This happens when your Identity Management system has been updated over time and OCLC appended new source values. By default, the scripts extract the **first** value, but you can edit them to extract the **last** (most recent) value instead. See the Advanced Usage section for instructions.

### data_loader.py

**Purpose**: Uploads processed files back to OCLC SFTP.

**Key Functions**:
- `upload_patron_reload(lib_code, local_file)` - Uploads to `/xfer/wms/in/patron` (OCLC validation required for initial test load to /xfer/wms/test/in/patron)
- `upload_patron_delete(lib_code, local_file)` - Uploads to `/xfer/wms/in/pdelete` with confirmation (OCLC validation required for initial test load to /xfer/wms/test/in/pdelete)
- `upload_file(sftp, local_path, remote_dir)` - Generic upload with validation

**Safety features**: 
- Verifies file is not empty before uploading
- Requires explicit confirmation for delete files
- Shows file statistics before upload
- Logs all upload operations

### exception_report.py

**Purpose**: Parses OCLC patron-load exception reports (the `*.exception.*.txt` files under `reports/ABC/stats/`).

**Key Functions**:
- `parse_exception_report(path)` - Returns one `Failure` per "Error occurred..." block, with `error_type` (`COMPLETE_CREATE_FAILURE`, `DUPLICATE_BARCODE_ERROR`, or `OTHER`) and the echoed record's values by reload column name (`barcode`, `idAtSource`, `sourceSystem`, `givenName`, `familyName`, `username`, ...)
- `count_by_type(failures)` - Counts per error type

**Why this matters**: OCLC echoes each rejected record as a 46-column tab row in the same order as `headers_formattedpatron.txt`, so `build_patron_updates.py` and `idm_blank_patron_tool.py --review-exception` can read barcodes and emails from it by name instead of guessing positions.

---

## data_fetcher.py - Download Reports

Downloads circulation reports and patron/item inventory files from OCLC SFTP.

### Basic Usage

```bash
python data_fetcher.py <lib_code> [options]
```

**Required**:
- `lib_code` - Your library code (e.g., `wx_abc`), which matches your `.env` credentials

### CLI Flags

| Flag | Type | Description | Default |
|------|------|-------------|---------|
| `--patrons` | flag | Download patron files | Downloads items (default) |
| `--stats` | flag | Download circulation statistics | Downloads items (default) |
| `--recent [N]` | optional int | Download N most recent files | All files if omitted; 1 if flag used without number |
| `--since DATE` | date | Only download files on/after DATE (YYYY-MM-DD or YYYYMMDD) | No date filter |
| `--print-fingerprint` | flag | Print server fingerprint and exit | Normal operation |


**Note**: `--patrons` and `--stats` are mutually exclusive. If neither is specified, the script downloads item inventory files (default).

### Examples

**Download the single most recent item file**:
```bash
python data_fetcher.py wx_abc --recent
```

**Download last 10 patron files**:
```bash
python data_fetcher.py wx_abc --patrons --recent 10
```

**Download all patron files since August 1, 2025**:
```bash
python data_fetcher.py wx_abc --patrons --since 2025-08-01
```

**Download all circulation stats since September**:
```bash
python data_fetcher.py wx_abc --stats --since 2025-09-01
```

**Get server fingerprint for initial setup**:
```bash
python data_fetcher.py --print-fingerprint
```
(No lib_code needed for this operation)

### File Patterns Recognized

**Patron files**:
- `ABC.Circulation_Patron_Report_Full.YYYYMMDD.txt`
- `ABC.Circulation_Patron_Report_Full.YYYYMMDD.csv`

**Stats files**:
- `ABC.report.YYYY-MM-DD.txt`
- `ABC.exception.YYYY-MM-DD.txt`
- `ABCD.Report_wk.YYYY-MM-DD.txt`

**Item files**:
- `ABC.Circulation_Item_Inventories.YYYYMMDD.txt`

### Output Location

Downloaded files are organized by library symbol and type:
```
reports/
└── ABC/
    ├── patrons/
    ├── stats/
    └── items/
```

### Troubleshooting

**"No matching files found"**:
- Verify your library symbol matches your OCLC data (part after the underscore in your lib_code)
- Check date filters aren't too restrictive
- Ensure files exist in `/xfer/wms/reports` on OCLC server

**"Already exists" messages**:
- The script skips files already downloaded (this is normal and saves time)
- Delete local files if you need to re-download

---

## circ_patron_reload.py - Patron Reloads

Builds OCLC-formatted patron reload files from downloaded patron data, with optional field updates.

### Basic Usage

```bash
python circ_patron_reload.py <lib_code> [options]
```

**Required**:
- `lib_code` - Your library code (e.g., `wx_abc`)

### CLI Flags

| Flag | Type | Description | Default |
|------|------|-------------|---------|
| `--offline` | flag | Skip download; use the newest `ABC.Circulation_Patron_Report_Full.*` found in `patrons/downloads/` **or** `reports/ABC/patrons/` (same date in both: `patrons/downloads/` wins) | Downloads latest file |
| `--input-file` | path | Use this exact patron report file (implies `--offline`) | Folder search |
| `--upload` | flag | Upload result to `/xfer/wms/in/patron` | Saves locally only |
| `--upload-test` | flag | Upload result to TEST directory `/xfer/wms/test/in/patron` | Saves locally only |
| `--upload-file` | path | Upload an already-built reload file as-is and exit (no download/processing). Production unless `--upload-test` is also given | Off |
| `--can-self-edit` | choice | Set default `canSelfEdit` value (`true`/`false`) | `false` |
| `--sync-illid-to-barcode` | flag | Copy updated barcodes to `illId` field (for Tipasa) | Don't sync |
| `--use-expiration-date` | flag | Apply `EXPIRATION_DATE` from `.env` to all patrons | Leave blank |
| `--use-source-value` | flag | Extract first part of pipe-delimited IdM fields | Leave blank |
| `--soft-max-barcode-len` | int | Warn if new barcodes exceed N characters | 20 |
| `--hard-max-barcode-bytes` | int | Warn if new barcodes exceed N bytes | 30 |
| `--remote-dir` | path | Remote SFTP directory | `/xfer/wms/reports` |
| `--output-dir` | path | Local output directory | `patrons` |
| `--headers-file` | path | Path to headers file | `headers_formattedpatron.txt` |
| `--project-root` | path | Directory containing `patron_updates.txt` | `.` (current directory) |
| `--pattern` | regex | Regex pattern for matching files | See below |

**Default pattern**: `^([A-Z]{3})\.Circulation_Patron_Report_Full\.(\d{8})\.txt$`

### Examples

**Basic reload (no updates, no upload)**:
```bash
python circ_patron_reload.py wx_abc
```
Creates `ABCpatronreload.txt` from latest downloaded patron file.

**Reload with barcode/email updates (no upload)**:
```bash
python circ_patron_reload.py wx_abc
```
Looks for `patron_updates.txt` in current directory and applies any updates found.

**Use the latest existing file for lib_code (combine with other flags as needed to stop new download)**:
```bash
python circ_patron_reload.py wx_abc --offline
```
Searches `patrons/downloads/` and `reports/ABC/patrons/` (where `data_fetcher.py --patrons` saves files) and uses the newest-dated `ABC.Circulation_Patron_Report_Full.YYYYMMDD.txt`. If both folders hold the same date, `patrons/downloads/` wins - so put a manually edited copy there to have it take precedence.

**Use a specific file (e.g., a hand-edited export)**:
```bash
python circ_patron_reload.py wx_abc --input-file patrons/downloads/ABC_edited.txt --use-source-value
```
No renaming needed; the file is used as-is. For a custom input file:
- Keep the original OCLC column names (`Patron_Barcode`, `Patron_Username`, etc.); the delimiter (pipe, tab, or comma) is auto-detected from the header line.
- If you save from Excel/OpenRefine, use pipe delimiters and quote all text so embedded commas do not shift columns.
- For an OpenRefine export of a `*_Patron_Report_Full*` report, apply `openrefine/open_refine_option_code_reload_format.json` to restore the "original" pipe-delimited layout before using it here (see `openrefine/README.md`).

**Upload reload file to OCLC (use latest existing file for lib_code)**:
```bash
python circ_patron_reload.py wx_abc --upload --offline
```

**Upload a reload file you already built and reviewed (e.g., trimmed to a few test records)**:
```bash
python circ_patron_reload.py wx_abc --upload-file patrons/reloads/ABCpatronreload.txt --upload-test   # TEST
python circ_patron_reload.py wx_abc --upload-file patrons/reloads/ABCpatronreload.txt                 # PRODUCTION
```
Nothing is downloaded or processed; the file is checked for a 46-column header and uploaded as-is. Processing flags such as `--use-source-value`, `--filter-email-domain`, or `--use-expiration-date` have no effect in this mode - whatever values are already in the file are what OCLC receives.

**Update barcodes and sync to illId (Tipasa libraries)**:
```bash
python circ_patron_reload.py wx_abc --sync-illid-to-barcode
```
Copies updated barcodes to `illId` field (required for Tipasa ILL functionality).

**Set expiration date for all patrons**:
```bash
python circ_patron_reload.py wx_abc --use-expiration-date
```
Applies date from `EXPIRATION_DATE` in `.env` file.

**Extract IdM source values**:
```bash
python circ_patron_reload.py wx_abc --use-source-value
```
⚠️ **WARNING**: Extracts first part of pipe-delimited `idAtSource` and `sourceSystem` fields. Review output carefully before uploading - old values may appear first in pipe-delimited data.

**Allow patrons to self-edit their records (enable only for true; defaults to false)**:
```bash
python circ_patron_reload.py wx_abc --can-self-edit true
```

### What Gets Updated?

**When patron_updates.txt is present**:

The script matches patron records using `patron_barcode_old` and updates any non-blank fields in your updates file. If columns for required fields not present in patron_updates.txt, values will be copied from existing data.

**Required fields -- tab-delimited columns must exist in patron_updates.txt**
- `patron_barcode_old` - Original barcode used for matching (can be same as new but column must exist in patron_updates.txt)
- `patron_barcode_new` - New barcode value (can be same as old but column must exist in patron_updates.txt)
**Required fields always included in reload files -- optional fields in patron_updates.txt**
- `familyName` - Last name
- `borrowerCategory` - Patron type
- `homeBranch` - Home library branch
- `emailAddress` - Email address

**Optional fields in patron_updates.txt** (only updated in reload files if non-blank in updates):
- `givenName` - First name
- `username` - Username
- `canSelfEdit` - Allow self-editing (`true`/`false`)
- Other patron fields as needed (mapping required in script)

**When NO patron_updates.txt**:
- Processes all patrons from downloaded file
- Applies no field updates
- Useful for initial loads or testing

### Field Mappings

The script maps OCLC circ data (patrons/downloads) fields to reload format:

| Reload Field | Source Field | Notes |
|--------------|--------------|-------|
| `barcode` | `Patron_Barcode` | Updated from patron_updates.txt |
| `givenName` | `Patron_Given_Name` | First name |
| `familyName` | `Patron_Family_Name` | Last name |
| `borrowerCategory` | `Patron_Borrower_Category` | Patron type |
| `homeBranch` | `Patron_Home_Branch_ID` | Home library |
| `emailAddress` | `Patron_Email_Address` | Email |
| `username` | `Patron_Username` | Login username |
| `institutionId` | Computed | OCLC registry ID from .env|
| `canSelfEdit` | Computed | From --can-self-edit flag |
| `oclcExpirationDate` | Computed | From .env (if --use-expiration-date) |
| `illId` | Computed | From barcode (if --sync-illid-to-barcode) |
| `idAtSource` | `Patron_User_ID_At_Source` | Only if --use-source-value |
| `sourceSystem` | `Patron_Source_System` | Only if --use-source-value |

**Excluded fields** (always blank):
- Address fields (primary/secondary)
- Phone numbers (except email)
- Birth date, gender
- Photo URL, custom data fields
- Most ILL fields

### Validation Checks

The script validates new barcodes against OCLC requirements:

✅ **Non-empty** - Warns and skips empty barcode values  
✅ **Length limits** - Warns if >20 characters (soft) or >30 bytes (hard)  
✅ **No duplicates** - Warns if new barcodes appear multiple times  
✅ **No collisions** - Warns if new barcode already exists elsewhere in file  
✅ **Reserved characters** - Warns if URL-encoding characters present (`!*'();:@&=+$,/?%#[]`)

### Output Location

Processed files are saved to:
```
patrons/
├── downloads/           # Source files downloaded by this script (or hand-edited copies)
└── reloads/
    └── ABCpatronreload.txt  # Generated reload file
```
`--offline` also reads source files from `reports/ABC/patrons/` (downloaded by `data_fetcher.py --patrons`), so you do not need a second copy in `patrons/downloads/`.

### Troubleshooting

**"circ_patron_reload.py: error: the following arguments are required: lib_code"**
- You need to include lib_code (wx_OCLC-symbol, ex. wx_acacl) in the command

**"No matching barcodes found in patron_updates.txt"**:
- Possibly using the wrong library code or wrong update file
- Check that barcodes in updates file match the barcodes in the patron file that was used (the log lists every candidate and the one chosen)
- Verify you downloaded the correct library's patron file
- Check for extra whitespace around barcodes (the script trims automatically and logs how many values it trimmed)

**"Column not found: Patron_Barcode"**:
- Your downloaded file doesn't have the expected structure
- Ensure you downloaded a "Full" patron report, not a partial report
- Verify that columns in updates file have headers that match headers_formattedpatron.txt
- Verify that columns in updates file are mapped (not excluded) in circ_patron_reload.py

**Warning about pipe-delimited values**:
- Your source system data has multiple values (e.g., `old_id|new_id`)
- Review the output file before uploading to ensure correct values are used
- Use `--use-source-value` only after reviewing the log warnings

---

## build_patron_updates.py - Updates from Exception Reports

Turns an OCLC patron-upload **exception report** into a `patron_updates.txt` that reloads only the patrons who failed with:

```
COMPLETE_CREATE_FAILURE : new username is already used as a username by another user
```

This error means OCLC already has the patron (matched on username/email) but the incoming barcode differs from the one on the OCLC record. OCLC will only update that record when the load also supplies the system-level match fields `idAtSource` and `sourceSystem`. This script looks each failed username up in your newest full patron report and writes those two values (plus the barcode) into `patron_updates.txt`.

### Basic Usage

```bash
python build_patron_updates.py <lib_code> [options]
```

### CLI Flags

| Flag | Type | Description | Default |
|------|------|-------------|---------|
| `--exception-file` | path | OCLC exception report to parse | Newest `*exception*.txt` for the symbol in `reports/ABC/stats/` (then `./`, `patrons/`), by the run stamp in the filename |
| `--patron-file` | path | Full patron report to match against | Newest `ABC.Circulation_Patron_Report_Full.YYYYMMDD.txt` in `reports/ABC/patrons/` |
| `--output-file` | path | Where to write the updates file | `patron_updates.txt` |
| `--dry-run` | flag | Print the rows; write nothing | Writes file |

### Workflow

```bash
# 1. Get the inputs (both saved under reports/ABC/)
python data_fetcher.py wx_abc --patrons --recent
python data_fetcher.py wx_abc --stats --recent 2

# 2. Preview, then write patron_updates.txt
python build_patron_updates.py wx_abc --dry-run
python build_patron_updates.py wx_abc

# 3. Review patron_updates.txt, then build the reload file for ONLY those patrons
python circ_patron_reload.py wx_abc --offline --use-source-value

# 4. Review patrons/reloads/ABCpatronreload.txt, then upload
python circ_patron_reload.py wx_abc --offline --use-source-value --upload-test   # or --upload
```

### How It Matches

- The line under each failure message is the rejected record echoed back in the 46-column reload layout (tab-delimited, same order as `headers_formattedpatron.txt`). `username` and `barcode` are read from it by column name.
- The username is compared case-insensitively to `Patron_Username` in the patron report, falling back to `Patron_Email_Address`.
- `patron_barcode_old` = `Patron_Barcode` from the patron report (the barcode OCLC has on the record now).
- `patron_barcode_new` = the *incoming* barcode from the exception row (the barcode your load tried to set). If the row cannot be read positionally, the old barcode is kept and a warning is logged.
- `Patron_User_ID_At_Source` / `Patron_Source_System` are cleaned with the same first-part-of-pipe logic `circ_patron_reload.py --use-source-value` uses, so the values are identical to a normal reload.

**`DUPLICATE_BARCODE_ERROR` rows** (an update matched a "ghost" record by idAtSource and could not give it the barcode) need no lookup at all: the echoed row already holds `barcode`, `idAtSource`, and `sourceSystem`, so they are copied straight into `patron_updates.txt` with `patron_barcode_old = patron_barcode_new`. A file containing only these rows does not need a patron report. Delete the ghost records first (see `idm_blank_patron_tool.py --review-exception`), then reload. Rows with any other error text are logged and skipped.

### Output

```
patron_barcode_old	patron_barcode_new	idAtSource	sourceSystem
w115345	w115100	250fb526-0cd7-40d0-b660-dfabbeef7aa6	urn:mace:oclc:idm:abclibrary
```

The summary reports how many rows actually change barcode. `circ_patron_reload.py` then runs its usual new-barcode checks (length, duplicates, collisions with barcodes elsewhere in the file, reserved characters) - review those warnings before uploading.

Because `circ_patron_reload.py` does an inner match on `patron_barcode_old`, the resulting reload file contains only these patrons. **Remove or rename `patron_updates.txt` when finished** - a leftover file for the same library silently filters your next reload (a different library's file raises an error and exits).

### Troubleshooting

**"No exception report found"** - run `python data_fetcher.py wx_abc --stats --recent` or pass `--exception-file`.

**"No COMPLETE_CREATE_FAILURE entries found"** - the newest exception file has a different kind of error; pass `--exception-file` for the one you want.

**"N username(s) had no match in the patron report"** - the patron report may be older than the failing load, the username may differ from `Patron_Username`/`Patron_Email_Address`, or the record may exist only in IDM (see `idm_blank_patron_tool.py`).

---

## check_source.py - Campus Source Values

Finds active patrons whose OCLC record lacks the **campus** IdM source pair and builds a `patron_updates.txt` that adds it. Patrons that cannot be fixed automatically go to a review file.

**Background**: Libraries whose patrons sign in through a campus identity provider (WVB: Bethany College's Azure AD tenant) need each OCLC record to carry `idAtSource` = campus email and `sourceSystem` = the provider's identifier (`https://sts.windows.net/<tenant>/`). OCLC never deletes old source values, so `Patron_User_ID_At_Source` and `Patron_Source_System` are pipe-delimited lists that also hold OCLC IDM GUIDs, `urn:mace:oclc:idm:...` entries, and `barcode.update` junk. A record is fine as long as one campus pair exists **at the same position** in both lists.

This script replaces the OpenRefine history in `openrefine/WVBpatron_check_source.json`.

### Configuration

Per library symbol, in `.env`:
```env
WVB_CAMPUS_DOMAIN=bethanywv.edu
WVB_CAMPUS_SOURCE_SYSTEM=https://sts.windows.net/e7f0b6cf-3723-46f1-a1ea-e81e6753374d/
```
`--domain` / `--source-system` on the command line override these.

### Basic Usage

```bash
python check_source.py <lib_code> [options]
```

### CLI Flags

| Flag | Type | Description | Default |
|------|------|-------------|---------|
| `--domain` | text | Campus email domain | `<SYM>_CAMPUS_DOMAIN` from `.env` |
| `--source-system` | text | Campus sourceSystem value | `<SYM>_CAMPUS_SOURCE_SYSTEM` from `.env` |
| `--exclude-email` | text, repeatable | Address that is never a valid idAtSource | `library@<domain>` |
| `--include-category` | text, repeatable | Borrower-category substring to include | `Faculty/Staff`, `Student` |
| `--include-expired` | flag | Also add source values to expired patrons (for libraries that reuse expired records). Do **not** combine the reload with `--use-expiration-date`, which would un-expire them | Expired patrons skipped |
| `--include-wms-roles` | flag | Also add source values to WMS staff accounts (`User_Account_Roles` not blank) | Staff accounts go to the review file only |
| `--patron-file` | path | Full patron report to read | Newest `ABC.Circulation_Patron_Report_Full.*` in `patrons/downloads/` or `reports/ABC/patrons/` (same rule as `circ_patron_reload.py --offline`) |
| `--output-file` | path | Where to write the updates file | `patron_updates.txt` |
| `--review-dir` | path | Where to write the review file | `patrons/reports/` |
| `--dry-run` | flag | Print previews and counts; write nothing | Writes files |

### Workflow

```bash
python data_fetcher.py wx_abc --patrons --recent      # newest full patron report -> reports/ABC/patrons/
python check_source.py wx_abc --dry-run               # preview counts
python check_source.py wx_abc                         # writes patron_updates.txt + patrons/reports/ABC_source_review_YYYYMMDD.txt
python circ_patron_reload.py wx_abc --offline         # reload ONLY the patrons in patron_updates.txt
# review patrons/reloads/ABCpatronreload.txt, then
python circ_patron_reload.py wx_abc --upload-file patrons/reloads/ABCpatronreload.txt
```
`--use-source-value` is not needed on the reload: idAtSource/sourceSystem come from `patron_updates.txt`. Remove `patron_updates.txt` when done.

### How Patrons Are Classified

Each patron gets exactly one status, checked in this order:

| Status | Rule | Goes to |
|--------|------|---------|
| `expired` | `Patron_Expiration_Date` before today | log count only |
| `excluded_category` | `Patron_Borrower_Category` contains none of the include list | log count only |
| `wms_roles` | `User_Account_Roles` is not blank (staff accounts) | review file |
| `verified` | a campus email and the campus sourceSystem sit at the same position in the two source lists | skipped (already correct) |
| `reload_from_email` | `Patron_Email_Address` is exactly one campus address | `patron_updates.txt` |
| `reload_from_username` | else `Patron_Username` is exactly one campus address | `patron_updates.txt` |
| `review_excluded_email` | the only campus address is an excluded one (e.g. `library@...`) | review file |
| `review_no_campus_email` | no campus address in email or username | review file |
| `review_shared_email` | two or more reload candidates share the same email (cannot be a unique idAtSource) | review file |

"Exactly one campus address" means the whole field matches `^[^\s@,;]+@<domain>$` (same rule as the OpenRefine recipe). If a record's two source lists have different lengths the positional check is impossible; the script then accepts "both lists contain a match" and logs how many records it treated that way.

### Output Files

**`patron_updates.txt`** (tab-delimited, project root):
```
patron_barcode_old	patron_barcode_new	idAtSource	sourceSystem
0038768	0038768	jforsty@bethanywv.edu	https://sts.windows.net/e7f0b6cf-3723-46f1-a1ea-e81e6753374d/
```
The barcode is unchanged; only the source fields are added.

**`patrons/reports/ABC_source_review_YYYYMMDD.txt`** (tab-delimited): `barcode, familyName, givenName, borrowerCategory, expirationDate, email, username, current_idAtSource, current_sourceSystem, reason`. Share this with the library to collect campus addresses for the `review_*` rows; the `wms_roles` rows are listed so staff accounts are not silently skipped.

### Troubleshooting

**"Campus source settings not found for ABC"** - add `ABC_CAMPUS_DOMAIN` and `ABC_CAMPUS_SOURCE_SYSTEM` to `.env`, or pass `--domain` and `--source-system`.

**"No ABC.Circulation_Patron_Report_Full... found"** - run `python data_fetcher.py wx_abc --patrons --recent` or pass `--patron-file`.

**Many patrons land in `excluded_category`** - check the exact category names in the report (`Patron_Borrower_Category`) and pass `--include-category` for each one you want.

**A patron you expected to reload shows `verified`** - the record already has a campus pair somewhere in its lists; check `current_idAtSource`/`current_sourceSystem` in the report. Only records with **no** campus pair are reloaded.

---

## strip_barcode_prefix.py - Remove a Barcode Prefix

Builds a `patron_updates.txt` that removes a prefix from patron barcodes (e.g. `kc179467` -> `179467`). Use it after a library has moved to campus single sign-on and the prefix is no longer needed for OCLC IDM logins.

OCLC finds the existing record by `idAtSource` + `sourceSystem` and then applies the new barcode, so only patrons that already carry the campus pair are renamed. Run `check_source.py` and reload first.

```bash
python data_fetcher.py wx_abc --patrons --recent
python strip_barcode_prefix.py wx_abc --prefix kc --dry-run
python strip_barcode_prefix.py wx_abc --prefix kc
python circ_patron_reload.py wx_abc --offline          # reload ONLY the patrons in patron_updates.txt
# review patrons/reloads/ABCpatronreload.txt, then
python circ_patron_reload.py wx_abc --upload-file patrons/reloads/ABCpatronreload.txt
```
Do not add `--use-expiration-date` to that reload unless you mean to reset every expiration date. Remove `patron_updates.txt` when done.

| Flag | Description | Default |
|------|-------------|---------|
| `--prefix` | Barcode prefix to remove (not case-sensitive); required | - |
| `--domain` / `--source-system` | Campus domain / sourceSystem | `<SYM>_CAMPUS_DOMAIN` / `<SYM>_CAMPUS_SOURCE_SYSTEM` from `.env` |
| `--keep-username` | Never change usernames | A username equal to the old barcode becomes the new barcode |
| `--patron-file` | Full patron report to read | Newest downloaded report |
| `--output-file` | Where to write the updates file | `patron_updates.txt` |
| `--review-dir` | Where to write the review file | `patrons/reports/` |
| `--dry-run` | Print previews and counts; write nothing | Writes files |

**`patron_updates.txt`** columns: `patron_barcode_old, patron_barcode_new, username, idAtSource, sourceSystem`. `username` is blank (left unchanged) when the current username is not the old barcode.

**`patrons/reports/ABC_barcode_prefix_review_YYYYMMDD.txt`** lists prefixed barcodes that were not changed, with the reason:

| Reason | Meaning |
|--------|---------|
| no campus idAtSource/sourceSystem pair on the record | OCLC could not match the record, so a new barcode would create a second patron. Add the pair first (`check_source.py`) |
| barcode after the prefix is not all digits | Not a prefix + ID number barcode; change by hand if needed |
| new barcode is already used by another patron / would be shared | Resolve the conflict in WMS first |

Expired patrons and WMS staff accounts are included; a barcode change does not depend on either.

---

## kpy_new_patrons.py - New KCU Patrons from a Workbook

A step-by-step runbook for this tool is in [KPY_README.md](KPY_README.md).

Builds an OCLC patron load file (46 columns, tab-delimited) for **new** KCU (KPY) patrons from the "Library Accounts" `.xlsb` workbook the Library Director uploads to OneHub. The other patron scripts start from an OCLC patron report; this one starts from campus data, so it is KCU-specific.

### Configuration

In `.env`:
```env
KPY_INSTITUTION_ID=...
KPY_CAMPUS_DOMAIN=kcu.edu
KPY_CAMPUS_SOURCE_SYSTEM=https://sts.windows.net/<tenant>/
ONEHUB_USER=...            # only for --fetch
ONEHUB_PASSWORD=...        # only for --fetch
KPY_HOME_BRANCH=...        # WMS branch ID written to every new patron
KPY_ONEHUB_INBOX=...       # only for --fetch: OneHub folder the workbook arrives in
KPY_ONEHUB_ARCHIVE=...     # only for --fetch: OneHub folder a processed workbook is moved to
EXPIRATION_DATE=YYYY-MM-DD # only for --use-expiration-date
```
Requires `pyxlsb` (`pip install -r requirements.txt`). `--fetch` also needs `onehub_utils.py`, a local-only helper that is not in this repository; without it, download the workbook by hand and use `--input-file`.

### The Workbook

- **Sheet 1**: one patron per row, with headers `ID#`, `Last:`, `First:`, `Division:`, `Degree:`, `Email:` (`Degree:` is not used).
- **Sheet 2**: the list behind the `Division:` drop-down. It is read on every run, so a category added there is accepted without a code change. Spelling and capitalization in the load file come from this list (`Affiliated` is the only capitalized one).

Expected file name on OneHub: `MM.DD.YY_Library Accounts<anything>.xlsb`. The downloaded copy is saved as `patrons/downloads/KPY_Library_Accounts_YYYYMMDD.xlsb`.

### Field Mapping

| Load file column | Source |
|------------------|--------|
| `givenName` / `familyName` | `First:` / `Last:` (trimmed) |
| `institutionId` | `KPY_INSTITUTION_ID` |
| `barcode` | `ID#` - spaces removed, lowercase |
| `idAtSource` | `Email:` - only when it is exactly one `@KPY_CAMPUS_DOMAIN` address |
| `sourceSystem` | `KPY_CAMPUS_SOURCE_SYSTEM` - only when `idAtSource` is set |
| `borrowerCategory` | `Division:` matched (ignoring case) to the Sheet 2 list; `UG` -> `undergrad`, `G1` and `D1` -> `grad` |
| `oclcExpirationDate` | today + years for the category (below), or `EXPIRATION_DATE` with `--use-expiration-date` |
| `homeBranch` | `KPY_HOME_BRANCH` |
| `emailAddress` | `Email:` - spaces removed, lowercase |
| `username` | same as `barcode` (blank with `--no-username`) |
| everything else | blank |

| Category | Years | Category | Years |
|----------|-------|----------|-------|
| adj fac | 5 | grad | 4 |
| Affiliated | 1 | reciprocal | 1 |
| community | 1 | staff | 5 |
| corporate | 1 | undergrad | 4 |
| faculty | 5 | | |

A category added to Sheet 2 also needs a line in `EXPIRATION_YEARS` at the top of the script; until then its patrons go to the review file (unless `--use-expiration-date` is used). Registrar-code translations are in `CATEGORY_TRANSLATIONS` in the same place.

### CLI Flags

| Flag | Description | Default |
|------|-------------|---------|
| `lib_code` | Credential key (used for the OCLC upload and the `KPY_` settings) | `wx_kpy` |
| `--input-file` | Workbook to read; repeatable, oldest first | Newest Library Accounts `.xlsb` in `patrons/downloads/` or the project root |
| `--fetch` | Download every waiting workbook from the OneHub folder `KPY_ONEHUB_INBOX`, then move it to `KPY_ONEHUB_ARCHIVE` once the load file is built | Off |
| `--no-archive` | With `--fetch`: leave the workbook in place on OneHub | Archives |
| `--include-existing` | Also load rows whose email is already in OCLC under a different barcode | Left out, listed for review |
| `--no-username` | Leave `username` blank | `username` = ID# |
| `--barcode-prefix` | Text put in front of ID# for `barcode` and `username` (e.g. `kc`) | None |
| `--use-expiration-date` | Use `EXPIRATION_DATE` from `.env` for every patron | Calculated per category |
| `--upload` / `--upload-test` | Upload the load file to OCLC production / test | No upload |
| `--dry-run` | Preview and counts only; nothing written, archived, or uploaded | Writes files |

### Workflow

```bash
python onehub_utils.py <KPY_ONEHUB_INBOX>     # optional: list the OneHub folder (read-only connection test)
python kpy_new_patrons.py --fetch --dry-run   # download + preview; OneHub is left untouched
python kpy_new_patrons.py --fetch             # build files, then archive the workbook on OneHub
# review patrons/reloads/KPYnewpatrons_YYYYMMDD.txt, then
python circ_patron_reload.py wx_kpy --upload-file patrons/reloads/KPYnewpatrons_YYYYMMDD.txt
```
Scheduled (unattended) form: `python kpy_new_patrons.py --fetch --upload`. It exits 0 when there is nothing waiting and 1 on any error; on an error the workbook stays in the inbox folder so the next run picks it up.

### Review File

`patrons/reports/KPY_new_patron_review_YYYYMMDD.txt` (tab-delimited): `source_file, row, barcode, familyName, givenName, division, email, loaded, reason`. `row` is the Excel row number.

| `loaded` | Reason |
|----------|--------|
| no | No ID#, no name, `Division:` blank or not on the Sheet 2 list, or no expiration rule for the category |
| no | ID# repeated - the later row is used |
| yes | `Email:` is blank or not a campus address - loaded **without** `idAtSource`/`sourceSystem` |
| yes | The same campus email is on more than one row (idAtSource must be unique) - loaded without source values |
| no | Existing patron - the newest downloaded KPY full patron report already has that email (in the email field or the idAtSource list) under a different barcode. Loading the row could change that patron's barcode and username, so it is left out; `--include-existing` loads it anyway. Run `python data_fetcher.py wx_kpy --patrons --recent` first for a current comparison |

### Troubleshooting

**"OneHub credentials not found"** - add `ONEHUB_USER` and `ONEHUB_PASSWORD` to `.env`.

**"No 'MM.DD.YY_Library Accounts*.xlsb' files waiting"** - the file name on OneHub does not start with a date like `11.20.26_Library Accounts`, or it is not an `.xlsb`. Rename it on OneHub, or download it by hand and use `--input-file`.

**"... is missing column(s)"** - the Sheet 1 headers were changed; the script needs `ID#`, `Last:`, `First:`, `Division:`, `Email:`.

---

## delete_expired_patrons.py - Delete Expired Patrons

Generates patron delete files for accounts expiring before a cutoff date, with optional filters to keep WMS staff accounts and a skip list out of the file, and uploads the result (or a file you edited by hand) after confirmation.

### Basic Usage

```bash
python delete_expired_patrons.py <lib_code> [options]
```

**Required**:
- `lib_code` - Your library code (e.g., `wx_abc`)

### CLI Flags

| Flag | Type | Description | Default |
|------|------|-------------|---------|
**Input and filtering**

| Flag | Type | Description | Default |
|------|------|-------------|---------|
| `--offline` | flag | Use the newest `ABC.Circulation_Patron_Report_Full.*` in `patrons/downloads/` instead of downloading | Downloads latest file |
| `--expiration-date` | date | Custom expiration cutoff (YYYY-MM-DD); patrons expiring **before** this date are deleted | Today |
| `--skip-wms-roles` | flag | Exclude expired patrons whose `User_Account_Roles` is not blank (WMS staff accounts that need manual review). Skipped barcodes are listed in the log | Include them |
| `--skip-file [PATH]` | path | Exclude barcodes listed in a tab-delimited skip file. With no PATH, uses `patron_skips.txt`. Only rows whose `lib_code` matches the library symbol apply | Off |
| `--roles-column` | name | Column checked by `--skip-wms-roles` | `User_Account_Roles` |

**Output content**

| Flag | Type | Description | Default |
|------|------|-------------|---------|
| `--sync-illid-to-barcode` | flag | Copy barcode to `illId` field (Tipasa libraries only) | Don't sync |
| `--use-source-value` | flag | Include IdM source fields (`sourceSystem`, `idAtSource`) in delete file | Leave blank |

**Upload**

| Flag | Type | Description | Default |
|------|------|-------------|---------|
| `--upload` | flag | Upload the generated delete file to `/xfer/wms/in/pdelete` (requires confirmation) | Saves locally only |
| `--upload-file PATH` | path | Upload an already-built delete file as-is and exit (no download, no filtering). Checks the header matches `headers_deletes.txt` and no row has a blank barcode, then asks for confirmation | Off |

**Paths and column names** (rarely needed)

| Flag | Type | Description | Default |
|------|------|-------------|---------|
| `--remote-dir` | path | Remote SFTP directory | `/xfer/wms/reports` |
| `--output-dir` | path | Local output directory | `patrons` |
| `--headers-file` | path | Path to delete headers file | `headers_deletes.txt` |
| `--barcode-column` | name | Column name for patron barcode | `Patron_Barcode` |
| `--expiration-column` | name | Column name for expiration date | `Patron_Expiration_Date` |

### Recommended Workflow

Run the tool in two steps so you can look at the delete file before anything is sent to OCLC.

**Step 1 - Build the delete file (nothing is uploaded)**:
```bash
python delete_expired_patrons.py wx_abc --skip-wms-roles --skip-file
```
This downloads the latest full patron report, keeps only patrons expiring before today, drops the OCLC stub row with no barcode, leaves out WMS staff accounts and any barcodes in `patron_skips.txt`, and writes `patrons/deletes/ABCpatronsdelete_MMDDYY.txt`. The log lists every barcode that was skipped and why.

**Step 2 - Review** `patrons/deletes/ABCpatronsdelete_MMDDYY.txt` (OpenRefine, Excel, or a text editor). Check the row count against the log, and look at the barcodes reported under *Skipping ... with WMS roles* to decide whether any of those accounts should be deleted after all.

**Step 3 - Upload** (⚠️ permanently deletes patrons). Pick one:

```bash
# (a) You did not change the file: rebuild from the same download and upload in one go
python delete_expired_patrons.py wx_abc --offline --skip-wms-roles --skip-file --upload

# (b) You edited the file by hand: upload exactly what you saved
python delete_expired_patrons.py wx_abc --upload-file patrons/deletes/ABCpatronsdelete_MMDDYY.txt
```
Both ask you to type `yes` before uploading.

> **Re-running regenerates the file.** Any run without `--upload-file` rewrites `patrons/deletes/ABCpatronsdelete_MMDDYY.txt` (the date in the name is the cutoff date, so the same name is reused all day). If you removed rows by hand, upload with `--upload-file`; do not run the generator again first, or your edits are lost. Better still, put permanently excluded barcodes in `patron_skips.txt` so the generator leaves them out every time.

### Filtering Rules

Rows are removed from the delete file in this order, and the log reports a count for each step:

| Step | Rule | Always / Optional |
|------|------|-------------------|
| 1 | Keep only rows whose `Patron_Expiration_Date` is before the cutoff (`--expiration-date`, default today) | Always |
| 2 | Drop rows with a **blank barcode**. OCLC full patron reports usually contain one incomplete stub row (no name, no barcode, no source); a delete row without a barcode cannot match anything | Always |
| 3 | Drop rows whose `User_Account_Roles` is not blank (WMS staff accounts). Their barcodes are written to the log for manual review | `--skip-wms-roles` |
| 4 | Drop rows whose barcode appears in the skip file for this library symbol | `--skip-file` |

The skip file format is described under [patron_skips.txt](#patron_skipstxt-optional) in Required Files.

### Examples

**Generate delete file for patrons expired today**:
```bash
python delete_expired_patrons.py wx_abc
```
Creates `ABCpatronsdelete_MMDDYY.txt` with patrons expiring before today.

**Use custom expiration date**:
```bash
python delete_expired_patrons.py wx_abc --expiration-date 2025-01-15
```
Deletes patrons expiring before January 15, 2025. The output file is named for the cutoff date (`ABCpatronsdelete_011525.txt`).

**Test with existing file (no download)**:
```bash
python delete_expired_patrons.py wx_abc --offline
```
Uses the most recent file in `patrons/downloads/`.

**Leave out WMS staff accounts**:
```bash
python delete_expired_patrons.py wx_abc --skip-wms-roles
```
Expired patrons with any value in `User_Account_Roles` stay in WMS. The log shows a line like
`Skipping 2 expired patron(s) with WMS roles (review manually): w111737, w112744`.

**Leave out barcodes in a skip list**:
```bash
python delete_expired_patrons.py wx_abc --skip-file                      # uses patron_skips.txt
python delete_expired_patrons.py wx_abc --skip-file lists/abc_keep.txt   # a different file
```
Only rows whose `lib_code` column equals `ABC` (case-insensitive) are applied, so one `patron_skips.txt` can serve all your libraries.

**Build and upload in one run** (⚠️ This permanently deletes patrons):
```bash
python delete_expired_patrons.py wx_abc --skip-wms-roles --skip-file --upload
```
You'll be prompted to type 'yes' to confirm. Shows file statistics before upload.

**Upload a delete file you hand-edited** (⚠️ This permanently deletes patrons):
```bash
python delete_expired_patrons.py wx_abc --upload-file patrons/deletes/ABCpatronsdelete_MMDDYY.txt
```
Nothing is downloaded or regenerated; the file is uploaded exactly as saved, after the same 'yes' confirmation. The script refuses the file if it is missing or empty, if the header does not match `headers_deletes.txt` (for example a raw patron report), or if any row has a blank barcode.

**For Tipasa libraries (include illId)**:
```bash
python delete_expired_patrons.py wx_abc --sync-illid-to-barcode
```

**Include IdM source identifiers**:
```bash
python delete_expired_patrons.py wx_abc --use-source-value
```
By default, this extracts the **first** value from pipe-delimited source fields. If you need the **last** (most recent) value instead, you can edit the script using the same process as described in the "Extracting IdM Source Values" section under Advanced Usage - just edit `delete_expired_patrons.py` instead of `circ_patron_reload.py`.

### Delete File Format

Generated delete files contain 5 fields:

| Field | Source | Notes |
|-------|--------|-------|
| `institutionId` | From `.env` (e.g., `ABC_INSTITUTION_ID`) | Your library's WMS institution ID |
| `barcode` | `Patron_Barcode` | Patron barcode to delete |
| `sourceSystem` | `Patron_Source_System` | Blank unless `--use-source-value` |
| `idAtSource` | `Patron_User_ID_At_Source` | Blank unless `--use-source-value` |
| `illId` | From barcode | Blank unless `--sync-illid-to-barcode` |

**Example delete file**:
```
institutionId	barcode	sourceSystem	idAtSource	illId
12345	987654321			
12345	111222333			
```

### Institution ID Setup

Your `.env` file must contain the institution ID for delete operations:

```env
ABC_INSTITUTION_ID=12345
```

Find your institution ID in OCLC WMS under Settings → Library Information.

### Output Location

Delete files are saved to:
```
patrons/
├── downloads/              # Downloaded source files
└── deletes/
    └── ABCpatronsdelete_MMDDYY.txt  # Generated delete file (MMDDYY = cutoff date; rewritten on every run)
```

Logs are saved to:
```
logs/
└── ABCpatronsdelete_MMDDYY.log  # Detailed operation log
```

### Safety Confirmation

When using `--upload` or `--upload-file`, you'll see a confirmation prompt:

```
============================================================
⚠️  UPLOAD CONFIRMATION REQUIRED
============================================================
Delete file: ABCpatronsdelete_100725.txt
Location:    patrons/deletes/ABCpatronsdelete_100725.txt

File size:         1,234 bytes
Records to delete: 156 patrons

Destination: /xfer/wms/in/pdelete/

⚠️  WARNING: This will PERMANENTLY DELETE patron records!
Please review the file carefully before proceeding.

Type 'yes' to upload, 'no' to cancel:
```

**IMPORTANT**: Review your delete file before uploading! Once processed by OCLC, deletions cannot be undone.

### Troubleshooting

**"Institution ID not found"**:
- Add `ABC_INSTITUTION_ID=12345` to your `.env` file
- Replace `ABC` with your library symbol (uppercase)
- Replace `12345` with your actual WMS institution ID

**"No patron files found"**:
- Ensure you've downloaded a patron file first using `data_fetcher.py`
- Check that the file matches your library symbol
- Try without `--offline` to download a fresh file

**"Column not found: Patron_Expiration_Date"**:
- Your patron file doesn't include expiration dates
- Ensure you're using a "Full" patron report from OCLC

**"Dropping 1 expired row(s) with a blank barcode"** (warning):
- Expected. This is the incomplete stub row OCLC includes in most full patron reports; it is removed automatically
- A larger number means the report itself has patrons without barcodes; check it in OpenRefine before uploading

**"Column User_Account_Roles not found; --skip-wms-roles has no effect"**:
- The report has no roles column, so staff accounts cannot be detected. Use a current "Full" patron report, or pass `--roles-column` if OCLC renamed the column

**"Skip file not found"** / **"has no 'barcode' column"**:
- `--skip-file` with no path expects `patron_skips.txt` in the project folder; copy `SAMPLE_patron_skips.txt` to create it
- The file must be tab-delimited with a header row that includes `barcode` (see Required Files)

**"Skip file patron_skips.txt: 0 barcode(s) to exclude for ABC"**:
- No row has `lib_code` = `ABC`. The symbol is matched case-insensitively against the `lib_code` column, not against `wx_abc`

**"--upload-file header does not match headers_deletes.txt"**:
- You pointed `--upload-file` at something other than a generated delete file (for example the raw patron report)
- The file must start with the 5 columns in `headers_deletes.txt`

**"--upload-file has N row(s) with a blank barcode at line(s) ..."**:
- Delete the listed lines in the file and run again. Blank lines in the middle of the file are ignored, but a row with fields and no barcode is rejected

---

## idm_blank_patron_tool.py - Blank-Name Patron Review & Delete

Finds and (optionally) deletes "blank-name" patron records -- the ghost records
that cause duplicate-barcode errors on reload -- by looking them up directly in
WMS through OCLC's Identity Management (IDM) API.

### How This Tool Is Different

Unlike every other script in this repo, this tool does **not** use OCLC SFTP. It
talks to OCLC over a web API (SCIM/IDM) using OAuth2, which requires a different
kind of credential (a **WSKey**: a Client ID + Client Secret) than your SFTP
`_USER`/`_PASS` values.

**Why it exists**: Records created directly in WMS Admin (not through a
source-system data load) can end up with no name attached. These blank records
don't appear in your `Circulation_Patron_Report_Full` download, so the other
tools can't see them -- but they still collide on barcode when you reload
patrons with source values, causing a duplicate-barcode error. This tool lets
you check specific barcodes/emails against WMS so you can find and remove them
before a reload.

**One record at a time**: The API can only look up a single barcode or email at
a time -- there's no "give me every blank record" option. That's why this tool
works from a list you provide, rather than scanning everything automatically.

### Prerequisites

Add these to your `.env` file (separate from your SFTP credentials), keyed by
your library symbol (the part after the underscore, uppercased):

```env
ABC_IDM_CLIENT_ID=your-wskey-client-id
ABC_IDM_CLIENT_SECRET=your-wskey-client-secret
```

The tool reuses your existing `ABC_INSTITUTION_ID` value -- the IDM API calls
this the "registry ID" and it's the same number. You must have a WSKey issued by
OCLC with the Identity Management **SCIM** scopes enabled (`SCIM:read_user` for
review, `SCIM:delete_user` for delete).

> **Note**: The OAuth token request uses the standard client-credentials pattern
> with HTTP Basic authentication. If the first run fails with a `401` on the
> token step, confirm with OCLC whether your WSKey expects the client
> credentials as a Basic auth header (what this tool sends) or in the request
> body, and that SCIM scopes are enabled.

### Basic Usage

```bash
# Step 1 - review (read-only)
python idm_blank_patron_tool.py <lib_code> --review <input_file>

# Step 2 - delete (destructive, after editing the review CSV)
python idm_blank_patron_tool.py <lib_code> --delete <review_csv>
```

**Required**:
- `lib_code` - Your library code (e.g., `wx_abc`)
- Exactly one of `--review` or `--delete` (they are mutually exclusive)

### CLI Flags

| Flag | Type | Description | Default |
|------|------|-------------|---------|
| `--review` | path | Text file of barcodes/emails/usernames/PPIDs, one per line (read-only) | — |
| `--delete` | path | A reviewed CSV from a previous `--review` run | — |
| `--output-dir` | path | Where review and delete-log CSVs are written | `patrons/idm_review` |

**Note**: `--review` and `--delete` are mutually exclusive, and one is required.

### Two-Step Safety Workflow

This follows the same review-then-confirm pattern as `delete_expired_patrons.py`.

**Step 1 — Review** (safe, read-only, changes nothing):

```bash
python idm_blank_patron_tool.py wx_abc --review check_list.txt
```

`check_list.txt` is a plain text file you create, with one value per line. Each
line can be a barcode, an email address, an OCLC username, or a principal ID
(PPID). For example:
```
270236
acbethany
knedrow@example.edu
```
This writes a CSV report to `patrons/idm_review/ABC_idm_review_YYYYMMDD_HHMMSS.csv`
showing what was found for each value, including a `blank_name` (Yes/No) column.

**Step 2 — Delete** (destructive, requires manual sign-off twice):

```bash
python idm_blank_patron_tool.py wx_abc --delete patrons/idm_review/ABC_idm_review_YYYYMMDD_HHMMSS.csv
```

Open the review CSV from Step 1 in Excel. For each row where `blank_name = Yes`
that you want removed, type `YES` (all capitals) into the `confirm_delete`
column, then save. The tool deletes **only** rows where **both**
`blank_name = Yes` **and** `confirm_delete = YES` (and a non-empty
`principal_id`), and it prints the exact list and asks you to type `yes` one more
time before deleting anything.

### How Lookups Work

For each value, the tool tries in order:
1. If the value looks like a PPID/UUID, it looks the record up directly by
   principal ID (`GET /Users/{id}`) -- useful for records identifiable only by
   the username/PPID visible in a WMS Admin record's URL.
2. Otherwise it searches `External_ID` (matches a barcode **or** a
   correlation/source-system ID), then `EMAIL_ADDRESS`, stopping at the first
   match. A value is matched by `External_ID` first even if it contains `@`,
   since correlation IDs can look like emails.

If more than one record matches, the row is flagged `MULTIPLE MATCHES FOUND` for
manual review. Calls are paced at ~0.6s each to stay under OCLC's 120 req/min
limit.

### Review From an Exception Report (`--review-exception`)

WVB's campus identity provider keeps creating "ghost" IDM records: `User ID at source` = the patron's `@bethanywv.edu` email, sourceSystem = `https://sts.windows.net/...`, and nothing else - no name, no barcode. The real patron record carries an OCLC GUID correlation. A reload that sends the campus pair matches the ghost, tries to give it the barcode, and fails with `DUPLICATE_BARCODE_ERROR`. The fix is to delete the ghost and reload; OCLC then matches the real record by barcode and adds the campus correlation.

```bash
python data_fetcher.py wx_abc --stats --recent 2
# 1. Confirm the pattern: every failed email should resolve to ONE real record with the expected barcode
python idm_blank_patron_tool.py wx_abc --review-exception reports/ABC/stats/ABC.D20260908.T1015.ABCpatronreload.exception.2026-09-08_101954.txt
#   -> patrons/idm_review/ABC_idm_review_YYYYMMDD_HHMMSS.csv   (one row per record found)
#   -> patrons/idm_review/ABC_ppid_needed_YYYYMMDD_HHMMSS.tsv  (worklist: email, expected name, expected barcode)
# 2. Delete the ghosts in WMS Admin (see "Ghosts are not searchable" below)
# 3. Rebuild patron_updates.txt for just the failed patrons and reload them
python build_patron_updates.py wx_abc --exception-file reports/ABC/stats/ABC.D20260908.T1015.ABCpatronreload.exception.2026-09-08_101954.txt
python circ_patron_reload.py wx_abc --offline
python circ_patron_reload.py wx_abc --upload-file patrons/reloads/ABCpatronreload.txt
```

How it decides:
- For each failed record, the `idAtSource` email is searched with **both** API filters (`External_ID`, then `EMAIL_ADDRESS`) and **every** record returned gets its own CSV row.
- `delete_candidate = Yes` when the record has a **blank name**, or its name **differs** from the exception row **and** it has **no barcode**.
- A record that carries a barcode is treated as the real patron and is **never** pre-flagged, even with a blank or different name; its note says `has barcode ... manual review`.
- `--delete` accepts a row only when `confirm_delete = YES` **and** (`blank_name = Yes` **or** `delete_candidate = Yes`) **and** it has a `principal_id`, then still asks you to type `yes`.

**Ghosts are not searchable - delete them in WMS Admin.** Tested against WVB's WSKey (2026-09-08): `External_ID` matches barcodes only and `EMAIL_ADDRESS` matches the `emails` attribute only, so a ghost (no barcode, no email attribute, just a correlation) is invisible to search; only the real patron comes back. The API has no list or wildcard query either. A ghost can be fetched **only by its PPID**, and nothing OCLC sends us contains that PPID.

What the review run gives you anyway: confirmation that each failed email resolves to exactly one real record with the expected barcode and name (so the failure really is the ghost pattern and the "Not supplied" record is safe to remove), and a worklist:

```
patrons/idm_review/ABC_ppid_needed_YYYYMMDD_HHMMSS.tsv
email	expected_given_name	expected_family_name	expected_barcode	ppid
```

**Recommended:** work down that list in WMS Admin - search **Name, ID, Email** for the address, open the **Not supplied** record, check *Account information* shows the campus sourceSystem + the email as User ID at source, and click **Delete account**. Since you are already on the record, this is faster than copying its PPID.

**Optional batch path:** if you would rather delete through the API (large batch, or you want the delete log CSV), paste each ghost's PPID (**WMS diagnostics → Namespace/PPID**) into the `ppid` column and re-run:

```bash
python idm_blank_patron_tool.py wx_abc --review-exception <exception file> --ppid-file patrons/idm_review/ABC_ppid_needed_YYYYMMDD_HHMMSS.tsv
```
Emails with a PPID are fetched directly and judged against the exception row (a ghost comes back blank-name, no barcode → `delete_candidate = Yes`); rows with a blank or non-UUID `ppid` are skipped. Then confirm with YES and `--delete` as usual. The CSV shows the fetched record's name and barcode, so a mis-pasted PPID pointing at a real patron is visible before you type YES - and `--delete` refuses any record that has a barcode.

### Review CSV Columns

| Column | Meaning |
|--------|---------|
| `searched_value` | The value from your input file |
| `search_type` | Which filter matched (`External_ID`, `email`, direct lookup, or "no match") |
| `match_found` | `Yes`/`No` |
| `principal_id` | The record's PPID (required for deletion) |
| `institution_id` | Registry ID on the record |
| `given_name`, `family_name` | Name fields (blank on ghost records) |
| `oclc_username` | OCLC login username |
| `source_system`, `id_at_source` | Correlation info, if present |
| `created`, `last_modified` | Record timestamps |
| `blank_name` | `Yes` if both name fields are empty |
| `confirm_delete` | **You fill this in** — type `YES` to authorize deletion |
| `notes` | Warnings (e.g. multiple matches, search errors) or the reason for the `delete_candidate` decision |
| `barcode`, `emails` | Barcode and email addresses on the record, if the API returns them (`--review-exception`) |
| `expected_given_name`, `expected_family_name`, `expected_barcode` | Values from the exception row being checked (`--review-exception`) |
| `name_matches` | `Yes` if the record's given+family name equals the exception row (case-insensitive) |
| `has_campus_correlation` | `Yes` if the searched email appears as one of the record's `idAtSource` values |
| `delete_candidate` | `Yes` if the record meets the delete rule above; `--delete` honours this **or** `blank_name` |

### Output Location

```
patrons/
└── idm_review/
    ├── ABC_idm_review_YYYYMMDD_HHMMSS.csv       # From --review
    └── ABC_idm_delete_log_YYYYMMDD_HHMMSS.csv   # From --delete (audit log)
```

### Troubleshooting

**"Missing required .env values"**:
- Add `ABC_IDM_CLIENT_ID`, `ABC_IDM_CLIENT_SECRET`, and `ABC_INSTITUTION_ID`
  (replace `ABC` with your uppercase symbol)

**"Failed to get access token (status 401)"**:
- Verify the WSKey Client ID/Secret are correct
- Confirm with OCLC that the WSKey has SCIM scopes enabled
- Confirm whether OCLC expects Basic auth vs. request-body credentials

**"No rows are marked for deletion"**:
- A row needs `blank_name = Yes` **and** `confirm_delete = YES` (all capitals),
  plus a non-empty `principal_id`, to be deleted

**A record you know exists isn't found**:
- Records with no barcode, no correlation ID, and no email are invisible to
  search. Use the PPID from the record's WMS Admin URL as the input value
  instead (the tool will look it up directly)

---

## Required Files

### headers_formattedpatron.txt

**Purpose**: Defines the 46-column structure for OCLC patron reload files.

**Format**: Tab-delimited, single line with column names.

**Columns** (in order):
```
prefix	givenName	middleName	familyName	suffix	nickname	canSelfEdit	dateOfBirth	gender	institutionId	barcode	idAtSource	sourceSystem	borrowerCategory	circRegistrationDate	oclcExpirationDate	homeBranch	primaryStreetAddressLine1	primaryStreetAddressLine2	primaryCityOrLocality	primaryStateOrProvince	primaryPostalCode	primaryCountry	primaryPhone	secondaryStreetAddressLine1	secondaryStreetAddressLine2	secondaryCityOrLocality	secondaryStateOrProvince	secondaryPostalCode	secondaryCountry	secondaryPhone	emailAddress	mobilePhone	notificationEmail	notificationTextPhone	patronNotes	photoURL	customdata1	customdata2	customdata3	customdata4	username	illId	illApprovalStatus	illPatronType	illPickupLocation
```

**Do not modify** this file unless OCLC changes their patron reload format.

### headers_deletes.txt

**Purpose**: Defines the 5-column structure for OCLC patron delete files.

**Format**: Tab-delimited, single line with column names.

**Columns** (in order):
```
institutionId	barcode	sourceSystem	idAtSource	illId
```

**Do not modify** this file unless OCLC changes their delete file format.

### patron_skips.txt (optional)

**Purpose**: Barcodes that `delete_expired_patrons.py --skip-file` must never put in a delete file, even when the patron has expired (long-term loans, accounts under review, shared desk logins, and so on).

**Format**: Tab-delimited with a header row. `SAMPLE_patron_skips.txt` shows the layout; copy it to `patron_skips.txt` and replace the placeholder rows.

```
lib_code	institutionId	barcode	idAtSource	sourceSystem
ABC	12345	987654321
ABC	12345	111222333
DEF	67890	555666777
```

- `barcode` is the only column the script uses for matching; the others are there so the row is self-describing.
- `lib_code` is the library **symbol** (`ABC`, matched case-insensitively), not the `wx_abc` login. Rows for other symbols are ignored, so one file can hold skips for every library you manage. A row with a blank `lib_code` applies to every library.
- Lines starting with `#` and blank lines are ignored.
- The file is listed in `.gitignore`; keep it out of version control because it names real patrons.

---

## patron_updates.txt Format

Optional file for updating patron fields during reload operations. If this file doesn't exist, `circ_patron_reload.py` processes all patrons without updates.

### File Structure

**Format**: Tab-delimited text file with headers

**Required column**:
- `patron_barcode_old` - Identifies which patrons to update

**Optional update columns** (include only the fields you want to update):
- `patron_barcode_new` - New barcode (can be same as old)
- `familyName` - Last name
- `givenName` - First name
- `borrowerCategory` - Patron type
- `homeBranch` - Home library branch ID
- `emailAddress` - Email address
- `username` - Username
- `canSelfEdit` - Allow self-editing (`true` or `false`)

### Example: Barcode Changes

```
patron_barcode_old	patron_barcode_new
123456	AB123456
789012	CD789012
```

### Example: Multiple Field Updates

```
patron_barcode_old	patron_barcode_new	emailAddress	borrowerCategory
123456	AB123456	newemail@example.com	FACULTY
789012	CD789012	another@example.com	STUDENT
```

### Example: Keep Same Barcode, Update Other Fields

```
patron_barcode_old	emailAddress	homeBranch
123456	updated@example.com	MAIN
789012	changed@example.com	BRANCH
```

### Update Behavior

**Required fields**: Always updated (even if blank in your file):
- `familyName`, `borrowerCategory`, `homeBranch`, `emailAddress`

**Optional fields**: Only updated if non-blank in your file:
- `givenName`, `username`, etc.

This means you can update barcodes without worrying about overwriting first names if you leave `givenName` blank - the original OCLC value will be preserved.

### Creating patron_updates.txt

**Method 1: Excel/Google Sheets**
1. Create spreadsheet with columns
2. Export as "Tab Delimited Text (.txt)"
3. Save as `patron_updates.txt` in your project directory

**Method 2: Text Editor**
1. Create file with tab-separated values
2. Use actual TAB characters (not spaces)
3. Save as `patron_updates.txt`

**Method 3: Export from ILS**
1. Export patron data from your ILS
2. Format with required columns
3. Save as tab-delimited text

### Validation

The script automatically validates barcode updates:

✅ Checks for empty barcodes (warns and skips)  
✅ Warns if barcodes exceed 20 characters  
✅ Warns if barcodes exceed 30 bytes  
✅ Detects duplicate new barcodes  
✅ Warns if new barcode already exists in file  
✅ Flags reserved URL characters

Review all warnings in the log before uploading your reload file.

### Tipasa Libraries

If you use Tipasa for interlibrary loan, add `--sync-illid-to-barcode` flag:

```bash
python circ_patron_reload.py wx_abc --sync-illid-to-barcode
```

This copies updated barcodes to the `illId` field (required for Tipasa functionality).

### Backward Compatibility

The script also recognizes the old filename `barcode_updates.txt` for backward compatibility, but `patron_updates.txt` is preferred.

---

## Advanced Usage

### Offline Mode for Testing

Both `circ_patron_reload.py` and `delete_expired_patrons.py` support `--offline` mode:

```bash
# Process existing file without downloading
python circ_patron_reload.py wx_abc --offline
python delete_expired_patrons.py wx_abc --offline
```

`circ_patron_reload.py --offline` looks in both `patrons/downloads/` and `reports/ABC/patrons/` and uses the newest-dated file; on a date tie `patrons/downloads/` wins (so a hand-edited copy saved there overrides the original). Use `--input-file PATH` to name a file explicitly. `delete_expired_patrons.py --offline` still reads only `patrons/downloads/`. To upload a delete file you edited by hand, use `delete_expired_patrons.py --upload-file PATH` instead of `--offline`, which would regenerate the file.

This is useful for:
- Testing your `patron_updates.txt` without re-downloading
- Processing files multiple times with different flags
- Working without internet connection
- Avoiding API rate limits during development

### Custom Date Ranges

Download files within a specific date range:

```bash
# Get September patron files only
python data_fetcher.py wx_abc --patrons --since 2025-09-01 --recent 30
```

### Batch Processing Multiple Libraries

Create a shell script to process multiple libraries:

```bash
#!/bin/bash
# process_all_libraries.sh

for lib in wx_abc wx_def wx_xyz; do
    echo "Processing $lib..."
    python circ_patron_reload.py $lib --upload
done
```

The same pattern works for expired-patron deletes. Build the files first, review them, then upload in a second pass:

```bash
# Pass 1: build delete files for review (no upload)
for lib in wx_abc wx_def wx_xyz; do
    python delete_expired_patrons.py $lib --skip-wms-roles --skip-file
done

# Pass 2 (after review): rebuild from the downloaded reports and upload; each one asks for 'yes'
for lib in wx_abc wx_def wx_xyz; do
    python delete_expired_patrons.py $lib --offline --skip-wms-roles --skip-file --upload
done
```

Make executable and run:
```bash
chmod +x process_all_libraries.sh
./process_all_libraries.sh
```

### Extracting IdM Source Values

If your library uses an Identity Management system and OCLC has multiple pipe-delimited values:

```bash
python circ_patron_reload.py wx_abc --use-source-value
```

⚠️ **WARNING**: By default, this extracts the **FIRST** part of pipe-delimited values (e.g., `old_id|new_id` → `old_id`). If your IdM system has been updated and OCLC appended new values, old values may appear first. Always review the log output showing what will be extracted:

```
=============================================================
idAtSource: Found 234 records (45.2%) with multiple values
Script will extract FIRST part only
REVIEW OUTPUT before uploading to ensure correct values!
=============================================================
```

The script shows sample values before and after extraction. Review your output file in `patrons/reloads/` before uploading.

#### Extracting the Last (Newest) Value Instead

If you need the **last** value from pipe-delimited data (e.g., `old_id|new_id` → `new_id`), you'll need to make a small edit to the script. This is useful when OCLC appends newer values to the end.

**Step-by-step instructions:**

1. **Open the script in a text editor:**
   - File to edit: `circ_patron_reload.py`
   - Use any text editor (Notepad++, VS Code, or even Windows Notepad)

2. **Find the function to change:**
   - Use your editor's Find feature (Ctrl+F or Cmd+F)
   - Search for: `def process_special_fields`
   - You'll find a function that starts around line 380

3. **Locate the extraction calls:**
   Inside `process_special_fields`, you'll see two lines like this:
   ```python
   df["Patron_User_ID_At_Source"] = df["Patron_User_ID_At_Source"].apply(
       lambda x: extract_first_part_from_pipe_delimited(x, "idAtSource")
   )
   ```

4. **Change "first" to "last":**
   Replace `extract_first_part_from_pipe_delimited` with `extract_last_part_from_pipe_delimited`:
   
   **Before:**
   ```python
   lambda x: extract_first_part_from_pipe_delimited(x, "idAtSource")
   ```
   
   **After:**
   ```python
   lambda x: extract_last_part_from_pipe_delimited(x, "idAtSource")
   ```

5. **Make the same change for sourceSystem:**
   A few lines down, find and change the sourceSystem line:
   
   **Before:**
   ```python
   most_common_value = find_most_common_source_system(df, "Patron_Source_System")
   ```
   
   This line finds the most common FIRST value. If you want the most common LAST value, you'd need to modify `find_most_common_source_system` in the same way, but typically sourceSystem stays constant, so this change is less common.

6. **Save the file** and run your script normally:
   ```bash
   python circ_patron_reload.py wx_abc --use-source-value
   ```

**Important notes:**
- The function `extract_last_part_from_pipe_delimited` already exists in `file_utils.py` - you're just telling the script to use it instead of `extract_first_part_from_pipe_delimited`
- Always test with `--offline` first to see the results before uploading
- Review the log output to verify you're getting the correct values
- Consider documenting your change with a comment in the code

**Example of what changes:**
- Input: `urn:mace:oclc:idm:old_system|urn:mace:oclc:idm:new_system`
- Extract FIRST: `urn:mace:oclc:idm:old_system`
- Extract LAST: `urn:mace:oclc:idm:new_system` ✅

**For beginners:** If you're not comfortable editing Python code, ask a colleague or your IT department to help with this change. It's a simple find-and-replace, but it's important to get it right.

### Setting Expiration Dates

Add to your `.env` file:

```env
# Set specific expiration date
EXPIRATION_DATE=2026-12-31

# Or disable expiration dates
EXPIRATION_DATE=IGNORE
```

Then use the flag:

```bash
python circ_patron_reload.py wx_abc --use-expiration-date
```

### Logging

All operations are logged. Check logs if something goes wrong:

```
logs/
└── ABCpatronsdelete_MMDDYY.log
```

Logs include:
- Timestamp for each operation
- Files downloaded/processed
- Validation warnings
- Rows dropped from a delete file and why (blank barcode, WMS roles, skip file), with the skipped barcodes
- Errors with details
- Upload confirmations

### Version Control Best Practices

**Always commit before major changes**:
```bash
git add .
git commit -m "Before processing ABC library patron updates"
```

**Don't commit sensitive data**:
Add to your `.gitignore`:
```
.env
patron_updates.txt
patrons/
reports/
logs/
```

**Document your workflow**:
Add notes to your commit messages about which library and what operation.

---

## Need Help?

- **Script errors**: Check the log files in `logs/`
- **OCLC questions**: Contact OCLC support
- **GitHub issues**: Open an issue with your error message
- **Security concerns**: Verify fingerprint before trusting connections

