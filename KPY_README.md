# KCU New Patron Loads

How to turn the library's "Library Accounts" workbook into an OCLC WMS patron load file and send it to OCLC. Written for whoever runs the process for KCU (OCLC symbol **KPY**).

Every flag and rule is documented in [PATRON_TOOLS.md](PATRON_TOOLS.md#kpy_new_patronspy---new-kcu-patrons-from-a-workbook). This page is the short version.

## What the Process Does

1. Reads the workbook (`.xlsb`) the library fills in.
2. Writes a tab-delimited patron load file in OCLC's 46-column format.
3. Writes a review file listing any rows that need a person to look at them.
4. Uploads the load file to OCLC's SFTP server (a separate step, unless you ask for it).

OCLC processes uploaded patron files continuously rather than on a set schedule, and a file is usually processed soon after upload. OCLC does not publish an expected turnaround, and busy periods such as the start of a school year can cause delays.

## One-Time Setup

Requires Python 3.10 or newer.

```bash
git clone <this repository>
cd wms-circ-tools
python -m venv .venv
.venv\Scripts\activate          # Windows;  macOS/Linux: source .venv/bin/activate
pip install -r requirements.txt
```

Then copy `kpy_sample.env` to `.env` and fill it in:

| Setting | What it is |
|---------|------------|
| `HOST_NAME`, `HOST_PORT`, `FINGERPRINT` | OCLC SFTP server. Get the fingerprint with `python data_fetcher.py --print-fingerprint` |
| `WX_KPY_USER`, `WX_KPY_PASS` | KCU's OCLC SFTP account |
| `KPY_INSTITUTION_ID` | KCU's OCLC institution (registry) ID |
| `KPY_HOME_BRANCH` | WMS branch ID given to every new patron |
| `KPY_CAMPUS_DOMAIN` | Campus email domain |
| `KPY_CAMPUS_SOURCE_SYSTEM` | The identity-provider value OCLC uses for single sign-on |

`.env` holds passwords and is never committed.

## The Workbook

The library uses a template, so the layout should not change.

- **Sheet 1** - one person per row: `ID#`, `Last:`, `First:`, `Division:`, `Degree:`, `Email:`
- **Sheet 2** - the list of allowed `Division:` values (it feeds the drop-down on Sheet 1)

`Degree:` is kept so the layout matches the registrar's files. It is not used in the load and may be left blank.

| Workbook | Becomes |
|----------|---------|
| `ID#` | barcode and username (spaces removed, lowercase) |
| `Last:`, `First:` | familyName, givenName |
| `Division:` | borrowerCategory. Registrar codes are translated: `UG` to `undergrad`, `G1` and `D1` to `grad` |
| `Email:` | emailAddress. A campus address also becomes idAtSource, paired with the sourceSystem setting, which is what lets the patron sign in with campus credentials |

The expiration date is calculated from the category: 5 years for `faculty`, `staff` and `adj fac`; 4 years for `undergrad` and `grad`; 1 year for `Affiliated`, `community`, `corporate` and `reciprocal`.

## Each Run

Run these from the project folder with the virtual environment active.

```bash
# 1. Preview. Nothing is written or sent.
python kpy_new_patrons.py --input-file "path/to/Library Accounts.xlsb" --dry-run

# 2. Build the files.
python kpy_new_patrons.py --input-file "path/to/Library Accounts.xlsb"

# 3. Open and check both files (see "The Review File" below):
#      patrons/reloads/KPYnewpatrons_YYYYMMDD.txt
#      patrons/reports/KPY_new_patron_review_YYYYMMDD.txt

# 4. Upload the load file to OCLC.
python circ_patron_reload.py wx_kpy --upload-file patrons/reloads/KPYnewpatrons_YYYYMMDD.txt
```

To try a file without affecting real patron records, add `--upload-test` to step 4. It goes to OCLC's test directory.

## The Review File

Each row says whether the person was put in the load file (`loaded` = yes or no) and why it is listed.

| `loaded` | Reason | What to do |
|----------|--------|------------|
| no | No ID#, no name, or `Division:` is blank or not on the Sheet 2 list | Fix the row in the workbook and run again |
| no | No expiration rule for the category | A category was added to Sheet 2; add it to `EXPIRATION_YEARS` near the top of `kpy_new_patrons.py` |
| no | ID# repeated | Only the later row was used; confirm that is the right one |
| yes | Email is blank or not a campus address | Fine for community and other outside borrowers. A campus patron needs a campus email, or they cannot use single sign-on |
| yes | Same campus email on more than one row | Each person needs their own address; fix and run again |
| no | Already in OCLC as barcode ... | OCLC already has this email under a different barcode. The row is left out so the existing patron's barcode is not changed. Nothing to do unless the barcode on the existing record is wrong |

The existing-patron check compares against the newest patron report in `reports/KPY/patrons/`. Refresh it before a run with:

```bash
python data_fetcher.py wx_kpy --patrons --recent
```

## Running It on a Schedule

```bash
python kpy_new_patrons.py --input-file "path/to/Library Accounts.xlsb" --upload
```

`--upload` sends the load file to OCLC production with no review step, so use it only once the manual runs have been clean for a while. The command exits with 0 on success and 1 on any error, and writes a log to `logs/KPYnewpatrons_MMDDYY.log`. The review file is still written and should still be read.

## Getting the Workbook from OneHub

The library currently uploads the workbook to a shared OneHub folder. `--fetch` downloads whatever is waiting there, builds the files, and then moves the workbook to an archive folder on OneHub:

```bash
python kpy_new_patrons.py --fetch
```

This needs the `ONEHUB_` and `KPY_ONEHUB_` settings in `.env`, plus a helper file (`onehub_utils.py`) that is not in this repository. If the workbook reaches you another way, skip `--fetch` and use `--input-file`.

## Other Options

| Flag | Effect |
|------|--------|
| `--include-existing` | Also load rows whose email is already in OCLC under a different barcode |
| `--no-username` | Leave the username column blank |
| `--barcode-prefix kc` | Put text in front of ID# for barcode and username |
| `--use-expiration-date` | Give every patron the `EXPIRATION_DATE` from `.env` instead of a calculated date |

## Common Errors

| Message | Fix |
|---------|-----|
| `Missing in .env: ...` | Add the named settings to `.env` |
| `Python module 'pyxlsb' is not installed` | Activate the virtual environment, or run `pip install -r requirements.txt` |
| `... is missing column(s)` | The Sheet 1 headers were changed; restore `ID#`, `Last:`, `First:`, `Division:`, `Email:` |
| `--upload-file header does not match` | The file is not a load file built by this tool |
