# OCLC WMS Circulation Tools

Python tools for downloading, processing, and managing OCLC WorldShare Management Services (WMS) circulation data.

## Overview

This repository provides utilities to:
- **Download** circulation reports and patron/item data from OCLC SFTP
- **Process** patron records for reload operations (updates, barcode changes)
- **Generate** patron delete files for expired accounts
- **Manage** patron data with validation and safety checks
- **Find & remove** blank "ghost" patron records created by OCLC patron provisioning, from a WMS Analytics report

These tools are designed for library staff working with WMS circulation data, with varying levels of Python experience. Detailed documentation and examples are provided for each tool.

## What's Included

### Patron Management Tools
- **`data_fetcher.py`** - Download circulation reports and patron files from OCLC SFTP
- **`data_fetcher_openrefine.py`** - Download circulation reports and patron files from OCLC SFTP with formatting for openrefine loading
- **`circ_patron_reload.py`** - Build patron reload files with optional updates (barcodes, email, etc.)
- **`build_patron_updates.py`** - Build `patron_updates.txt` from an OCLC upload exception report (COMPLETE_CREATE_FAILURE / username already used)
- **`check_source.py`** - Find patrons missing campus idAtSource/sourceSystem values; build `patron_updates.txt` for them and a review file for the rest
- **`strip_barcode_prefix.py`** - Build `patron_updates.txt` that removes a barcode prefix (e.g. `kc179467` -> `179467`) for patrons that already have the campus source pair
- **`kpy_new_patrons.py`** - Build a load file for NEW KCU (KPY) patrons from the campus "Library Accounts" `.xlsb` workbook (optionally fetched from OneHub)
- **`delete_expired_patrons.py`** - Generate delete files for expired patron accounts
- **`delete_blank_patrons.py`** - Generate a delete file for blank "ghost" patron records from the WMS Analytics "Patron Information Detail" report

### Helper Modules
- **`sftp_utils.py`** - Shared SFTP connection and file transfer functions
- **`file_utils.py`** - File reading, parsing, and data cleaning utilities
- **`data_loader.py`** - Upload processed files back to OCLC sFTP
- **`onehub_utils.py`** - OneHub FTP (TLS) list / download / move-to-archive functions (local-only helper, not in this repository; needed only for `kpy_new_patrons.py --fetch`)
- **`exception_report.py`** - Parse OCLC load exception reports (error type + the echoed record's fields)

### Configuration Files
- **`headers_formattedpatron.txt`** - Column headers for patron reload files (46 fields)
- **`headers_deletes.txt`** - Column headers for patron delete files (5 fields)
- **`patron_updates.txt`** - User-supplied file for patron field updates (optional - use headers_formattedpatron.txt column names (except barcodes old/new) and verify/update mapping in circ_patron_reload.py)
- **`patron_skips.txt`** - User-supplied list of barcodes that `delete_expired_patrons.py --skip-file` must never delete (optional - copy `SAMPLE_patron_skips.txt`; one row per barcode, `lib_code` = library symbol)

📖 **Which file do I need?**
- **New here, or setting up a machine?** Follow the Quick Start and Common Workflows below.
- **Looking up a CLI flag, a field mapping, or an error message?** Go to [PATRON_TOOLS.md](PATRON_TOOLS.md) - it is the single reference for every script's options and troubleshooting.

## Quick Start

### Requirements
- **Python 3.9+**
- **Modules**: `paramiko`, `python-dotenv`, `pandas`, `pyxlsb`

Install dependencies:
```bash
pip install -r requirements.txt
```

### Initial Setup

**1. Clone this repository**
```bash
git clone https://github.com/yourusername/wms-circ-tools.git
cd wms-circ-tools
```

**2. Create your `.env` file**

Copy `sample.env` to `.env` and add your credentials:

```env
# OCLC SFTP Connection
HOST_NAME=sftp.oclc.org
HOST_PORT=22
FINGERPRINT=SHA256:your_verified_fingerprint_here

# Library Credentials (add one set per library)
WX_ABC_USER=your_oclc_username
WX_ABC_PASS=your_oclc_password

# Institution IDs (for delete operations)
ABC_INSTITUTION_ID=12345

# Optional: Expiration date for patron reloads
EXPIRATION_DATE=2026-12-31
```

**Note about naming**: Your credential variables must follow the pattern `{LIB_CODE}_USER` and `{LIB_CODE}_PASS` where LIB_CODE is your OCLC symbol. For example, if your library code is `wx_abc`, use `WX_ABC_USER` and `WX_ABC_PASS`.

**3. Verify OCLC host fingerprint**

For security, verify the SFTP server's identity on first connection:

```bash
python data_fetcher.py --print-fingerprint
```

Add the value to FINGERPRINT in your `.env` file. Required for patron tools.

**4. Test your connection**

Download the most recent patron file to verify setup:

```bash
python data_fetcher.py wx_abc --patrons --recent 1
```

## Common Workflows

### Download Reports
```bash
# Scrape entire directory (default, add CLI flags to specifiy downloads)
python data_fetcher.py wx_abc


# Download the most recent item file (default for --recent)
python data_fetcher.py wx_abc --recent

# Download patron files from specified date (YYYY-MM-DD)
python data_fetcher.py wx_abc --patrons --since 2025-09-01

# Download ten (10) latest available stats (patron load reports)
python data_fetcher.py wx_abc --stats --recent 10

# Download data formatted for OpenRefine import
python data_fetcher_openrefine.py wx_abc --recent 
```

### Update Patron Records
```bash
# Create reload file with updates from patron_updates.txt (no upload)
python circ_patron_reload.py wx_abc

# Same, using the newest already-downloaded patron report (no download, no upload)
python circ_patron_reload.py wx_abc --offline --use-source-value

# Same, using one specific (e.g., hand-edited) patron report
python circ_patron_reload.py wx_abc --input-file patrons/downloads/ABC_edited.txt --use-source-value

# Build and upload to OCLC in one step
python circ_patron_reload.py wx_abc --upload

# Upload a reload file you already built and reviewed, as-is (add --upload-test for the test directory)
python circ_patron_reload.py wx_abc --upload-file patrons/reloads/ABCpatronreload.txt
```
Flag details, file-search rules, and custom-file formatting: see [PATRON_TOOLS.md → circ_patron_reload.py](PATRON_TOOLS.md#circ_patron_reloadpy---patron-reloads). Logs are written to `logs/ABCpatronreload_MMDDYY.log`.

### Fix "username is already used" Load Failures
```bash
# Download the newest full patron report and load reports (incl. the .exception file) to reports/ABC/
python data_fetcher.py wx_abc --patrons --recent
python data_fetcher.py wx_abc --stats --recent 2

# Build patron_updates.txt for every COMPLETE_CREATE_FAILURE patron:
#   old barcode = OCLC's current barcode (patron report), new barcode = incoming barcode (exception row),
#   plus idAtSource + sourceSystem so OCLC can match the existing record
python build_patron_updates.py wx_abc --dry-run
python build_patron_updates.py wx_abc

# Reload ONLY those patrons, then review patrons/reloads/ABCpatronreload.txt before uploading
python circ_patron_reload.py wx_abc --offline --use-source-value
# Remove patron_updates.txt afterwards so it does not filter your next reload
```

### Add Campus Source Values (idAtSource / sourceSystem)
```bash
# Needs ABC_CAMPUS_DOMAIN and ABC_CAMPUS_SOURCE_SYSTEM in .env (see sample.env)
python data_fetcher.py wx_abc --patrons --recent

# Preview, then write patron_updates.txt (patrons missing the campus pair)
# and patrons/reports/ABC_source_review_YYYYMMDD.txt (patrons needing a campus email from the library)
python check_source.py wx_abc --dry-run
python check_source.py wx_abc

# Reload ONLY those patrons; review patrons/reloads/ABCpatronreload.txt before uploading
python circ_patron_reload.py wx_abc --offline
python circ_patron_reload.py wx_abc --upload-file patrons/reloads/ABCpatronreload.txt
```

### Load New KCU Patrons from the Library Accounts Workbook
```bash
# Needs the KPY_ settings in .env - see KPY_README.md and kpy_sample.env
# Preview, then build from the newest workbook in patrons/downloads/ or the project root
python kpy_new_patrons.py --dry-run
python kpy_new_patrons.py

# Or pull the waiting workbook(s) from the OneHub folder KPY_ONEHUB_INBOX first (needs ONEHUB_USER / ONEHUB_PASSWORD);
# after the load file is built they are moved to KPY_ONEHUB_ARCHIVE
python kpy_new_patrons.py --fetch

# Review patrons/reloads/KPYnewpatrons_YYYYMMDD.txt and patrons/reports/KPY_new_patron_review_YYYYMMDD.txt, then upload
python circ_patron_reload.py wx_kpy --upload-file patrons/reloads/KPYnewpatrons_YYYYMMDD.txt
```

### Delete Blank Patron Records / Fix DUPLICATE_BARCODE_ERROR Load Failures
Blank records are created when OCLC patron provisioning is left on. **Ask OCLC Support to turn it off first** (only OCLC can), or they keep coming back. They are not in the OCLC APIs or the sFTP patron files; the only source is WMS Analytics. Background and the full rule list: [PATRON_TOOLS.md → delete_blank_patrons.py](PATRON_TOOLS.md#delete_blank_patronspy---delete-blank-patron-records).
```bash
# Needs ABC_INSTITUTION_ID, ABC_CAMPUS_DOMAIN and ABC_CAMPUS_SOURCE_SYSTEM in .env (see sample.env)
# 1. In WMS Analytics, run "Patron Information Detail" with the filters
#      Patron Expired Flag is N   and   Patron Borrower Category is N/A
#    Export as CSV and save it in this folder (e.g. "Patron Information Detail.csv"; a copy number is fine)

# 2. Preview, then write patrons/deletes/ABCblankpatronsdelete_MMDDYY.txt
#    Only rows that are blank in every field and carry a campus source pair are kept; the rest are logged
python delete_blank_patrons.py wx_abc --dry-run
python delete_blank_patrons.py wx_abc

# 3. Review the file and logs/ABCblankpatronsdelete_MMDDYY.log, then upload (requires confirmation)
python delete_blank_patrons.py wx_abc --upload-file patrons/deletes/ABCblankpatronsdelete_MMDDYY.txt

# 4. If a patron load failed with DUPLICATE_BARCODE_ERROR: once OCLC has processed the delete,
#    rebuild patron_updates.txt for just those patrons (values come from the exception rows) and reload
python build_patron_updates.py wx_abc --exception-file reports/ABC/stats/ABC.[...].exception.[...].txt
python circ_patron_reload.py wx_abc --offline
python circ_patron_reload.py wx_abc --upload-file patrons/reloads/ABCpatronreload.txt
```

### Delete Expired Patrons
```bash
# 1. Build the delete file for patrons expiring before today (no upload).
#    --skip-wms-roles leaves out WMS staff accounts (User_Account_Roles not blank) for manual review;
#    --skip-file leaves out barcodes listed in patron_skips.txt. Rows with no barcode are always dropped.
python delete_expired_patrons.py wx_abc --skip-wms-roles --skip-file

# Use a custom cutoff instead of today (deletes patrons expiring BEFORE YYYY-MM-DD)
python delete_expired_patrons.py wx_abc --expiration-date 2025-01-15 --skip-wms-roles --skip-file

# 2. Review patrons/deletes/ABCpatronsdelete_MMDDYY.txt and the skipped barcodes in logs/

# 3a. Upload: rebuild from the same download and upload (requires confirmation)
python delete_expired_patrons.py wx_abc --offline --skip-wms-roles --skip-file --upload

# 3b. Or, if you removed rows by hand, upload that file as-is (requires confirmation).
#     Do not re-run the generator first: it rewrites the file and your edits are lost.
python delete_expired_patrons.py wx_abc --upload-file patrons/deletes/ABCpatronsdelete_MMDDYY.txt
```

## File Organization

The scripts automatically organize downloaded and processed files:

```
wms-circ-tools/
├── patrons/
│   ├── deletes/                # Generated delete files (expired patrons and blank patron records)
│   ├── downloads/              # Patron files downloaded by reload/delete scripts, or hand-edited copies
│   ├── reloads/                # Generated reload files
│   └── reports/                # Generated reports from patron scripts (skipped-patron and source-review files)
├── openrefine/                 # OpenRefine histories / export option codes (reference specs, tracked)
├── reports/
│   └── ABC/                    # Per-library folders
│       ├── items/              # Item inventory reports
│       ├── items_openrefine/   # Item inventory reports with hashmarks replaced with '[hashmark]'
│       ├── stats/              # Circulation statistics
│       ├── patrons/            # Patron reports
│       └── patrons_openrefine/ # Patron reports with hashmarks replaced with '[hashmark]'
└── logs/                       # Operation logs (delete history)
```

## Safety Features

These tools include multiple safety checks:

✅ **Fingerprint verification** - Ensures connection to legitimate OCLC server  
✅ **Data validation** - Checks barcode lengths, formats, and duplicates  
✅ **Confirmation prompts** - Requires explicit confirmation for delete operations  
✅ **Delete-file checks** - Rows with no barcode never reach a delete file; WMS staff accounts and a skip list can be excluded; `--upload-file` refuses a file whose header is not the delete layout  
✅ **Detailed logging** - Records all operations with timestamps  
✅ **Offline mode** - Test processing with existing files before uploading  
✅ **Whitespace trimming** - Prevents phantom mismatches from extra spaces

## Documentation

- **[PATRON_TOOLS.md](PATRON_TOOLS.md)** - Detailed patron script documentation with all CLI flags and examples
- **Item tools** - Coming soon

## Troubleshooting

### Connection Issues

**"Missing credentials" error**
- Verify your `.env` file has `{LIB_CODE}_USER` and `{LIB_CODE}_PASS` variables
- Check that variable names are uppercase: `WX_ABC_USER`, not `wx_abc_user`

**"Host key verification failed"**
- Run `python data_fetcher.py --print-fingerprint`
- Verify the fingerprint matches what FileZilla shows
- Update `FINGERPRINT` in your `.env` file, including SHA256: prefix

**"SSH connection failed"**
- Verify your OCLC credentials are correct
- Check your network allows connections to `sftp.oclc.org:22`
- Ensure you have active SFTP access with OCLC

### Processing Issues

Script-specific errors ("No matching barcodes found", "Column not found", "No exception report found", etc.) are covered in the **Troubleshooting** section under each script in [PATRON_TOOLS.md](PATRON_TOOLS.md). Start there; the log file in `logs/` shows which input file was chosen and every warning raised.

## Version Control Tips

**For beginners**: This project uses Git for version control. Some helpful commands:

```bash
# See what files have changed
git status

# Stage your changes
git add filename.py

# Commit with a descriptive message
git commit -m "Fix barcode validation for leading zeros"

# Push to GitHub
git push origin main
```

## License

MIT License - adapt freely for your library or consortium.

## Support

For questions about:
- **These tools**: Open a GitHub issue [open an issue](https://github.com/yourusername/your-repo/issues)!
- **OCLC SFTP/WMS**: Contact OCLC support
- **Your library's setup**: Consult your systems team
---

**Need more details?** See [PATRON_TOOLS.md](PATRON_TOOLS.md) for comprehensive documentation of all patron management scripts, CLI flags, and advanced usage examples.
