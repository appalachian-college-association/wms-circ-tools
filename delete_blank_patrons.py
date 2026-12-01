#!/usr/bin/env python3
"""
delete_blank_patrons.py
-----------------------
Build (and optionally upload) a patron delete file for the BLANK patron records
that OCLC patron provisioning creates, using the WMS Analytics report
"Patron Information Detail" as the source.

WHAT THE BLANK RECORDS ARE (per OCLC)
-------------------------------------
- They are created when patron provisioning is set to "ON" in OCLC-managed
  configuration. Provisioning is meant to be on only briefly, for SAML account
  testing (OCLC can configure ongoing provisioning for Tipasa libraries, but for
  most WMS libraries it is not available for creating valid patrons). When it is
  left on by mistake, a blank record is created every time someone enters an
  email on the SAML WAYFette that is mistyped or has no matching patron.
- Only OCLC can turn provisioning off - the setting is not available to library
  staff or admins. CONTACT OCLC FIRST, or new blank records keep appearing.
- The records carry the campus source pair (User ID at Source = the email that
  was typed, Source System = the campus identity provider) and nothing else. A
  later patron load that sends the same source pair matches the blank record
  instead of the real patron and fails with DUPLICATE_BARCODE_ERROR.
- They are NOT in the OCLC APIs or the sFTP Circulation_Patron_Report_Full
  files. The only place to find them is WMS Analytics.

GETTING THE REPORT
------------------
In WMS Analytics, run "Patron Information Detail" with these filters:

    Patron Expired Flag is N            (default)
    Patron Borrower Category is N/A     (select manually)

Export it as CSV and save it in the project folder. The browser's copy number
is fine: "Patron Information Detail.csv", "Patron Information Detail (1).csv",
... - the newest one is used. The file holds patron emails and is gitignored.

WHAT THIS SCRIPT KEEPS
----------------------
Only rows that match the blank-record signature EXACTLY (see NA_COLUMNS,
EMPTY_COLUMNS, FIXED_VALUES below) AND carry one campus source pair AND whose
Patron ILL Identifier equals that campus ID. Every other row is skipped and
logged with the first rule it failed. Source pairs on OCLC's own source system
(urn:mace:oclc:idm:...) are ignored; a row that has only those is skipped.

CONFIGURATION (per library symbol, same values check_source.py uses)
--------------------------------------------------------------------
In .env:
    ABC_INSTITUTION_ID=12345
    ABC_CAMPUS_DOMAIN=abc.edu
    ABC_CAMPUS_SOURCE_SYSTEM=https://sts.windows.net/<tenant-id>/
or pass --domain / --source-system (CLI wins).

USAGE
-----
    python delete_blank_patrons.py wx_abc --dry-run     # preview, write nothing
    python delete_blank_patrons.py wx_abc               # write the delete file
    python delete_blank_patrons.py wx_abc --upload      # write, then upload (asks for 'yes')

    # Upload a delete file you already built and reviewed, as-is
    python delete_blank_patrons.py wx_abc --upload-file patrons/deletes/ABCblankpatronsdelete_MMDDYY.txt

OUTPUT
------
    patrons/deletes/ABCblankpatronsdelete_MMDDYY.txt   (MMDDYY = today)
    logs/ABCblankpatronsdelete_MMDDYY.log

The delete file uses the layout in headers_deletes.txt. barcode and illId are
left blank; OCLC matches each record on sourceSystem + idAtSource.
"""

import argparse
import csv
import logging
import os
import re
import sys
from datetime import datetime
from pathlib import Path
from typing import Optional

from dotenv import load_dotenv

from check_source import SourceConfig, _derive_symbol, _same_system, campus_email
from data_loader import upload_patron_delete
from file_utils import load_headers

load_dotenv()

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# The report
# ---------------------------------------------------------------------------

REPORT_GLOB = "Patron Information Detail*.csv"
# "Patron Information Detail.csv", "Patron Information Detail (1).csv", ...
REPORT_NAME_RE = re.compile(r"^Patron Information Detail( ?\(\d+\))?\.csv$", re.IGNORECASE)

HEADER_FIRST_CELL = "Patron Given Name"
REQUIRED_FILTERS = [
    "Patron Expired Flag is N",
    "Patron Borrower Category is N/A",
]

COL_ID_AT_SOURCE = "Patron User ID At Source"
COL_SOURCE_SYSTEM = "Patron Source System"
COL_ILL_ID = "Patron ILL Identifier"
COL_CREATED = "Patron Created Date"

OCLC_IDM_PREFIX = "urn:mace:oclc:idm:"

# ---------------------------------------------------------------------------
# The blank-record signature. A row is kept only if EVERY rule holds.
# ---------------------------------------------------------------------------

# Columns that must be exactly "N/A"
NA_COLUMNS = [
    "Patron Given Name",
    "Patron Family Name",
    "Patron Barcode",
    "Patron Borrower Category",
    "Patron Street Address 1",
    "Patron Street Address 2",
    "Patron City/Locality",
    "Patron State/Province",
    "Patron Postal Code",
    "Patron Country",
    "Patron Address Type",
    "Patron Phone Number",
    "Patron Phone Type",
    "Patron Email Address",
    "Patron Email Address Type",
    "Patron Home Branch Name",
    "Patron Membership Policy Name",
    "Patron Membership Status",
    "Patron Custom Category 1",
    "Patron Custom Category 2",
    "Patron Custom Category 3",
    "Patron Custom Category 4",
    "Patron ILL Patron Type",
    "Patron ILL Pickup Location",
    "Patron Public Notes",
    "Patron Staff Notes",
]

# Columns that must be empty
EMPTY_COLUMNS = [
    "Patron Date of Birth",
    "Patron Expiration Date",
    "Patron Suspended Until Date",
    "Patron Membership Start Date",
    "Patron Membership Expiration Date",
]

# Columns that must hold one specific value
FIXED_VALUES = {
    "Patron Gender": "U",
    "Patron Last Modified User": "OCLC application",
    "Patron Expired Flag": "N",
    "Patron Verified Flag": "N",
    "Patron Blocked Flag": "N",
    "Patron ILL Approved Flag": "N",
    "Patron ILL Blocked Flag": "N",
}

REQUIRED_COLUMNS = (
    NA_COLUMNS + EMPTY_COLUMNS + list(FIXED_VALUES)
    + [COL_ID_AT_SOURCE, COL_SOURCE_SYSTEM, COL_ILL_ID]
)


# ---------------------------------------------------------------------------
# Reading the report
# ---------------------------------------------------------------------------

def find_report(search_dir: Path) -> Path:
    """Return the newest "Patron Information Detail*.csv" in search_dir (by modified time)."""
    candidates = [
        p for p in search_dir.glob(REPORT_GLOB)
        if p.is_file() and REPORT_NAME_RE.match(p.name)
    ]
    if not candidates:
        raise FileNotFoundError(
            f'No "Patron Information Detail.csv" found in {search_dir.resolve()}. '
            "Export the report from WMS Analytics and save it there, or pass --input-file."
        )
    candidates.sort(key=lambda p: p.stat().st_mtime, reverse=True)
    for p in candidates[1:]:
        logger.info("  older copy ignored: %s", p.name)
    return candidates[0]


def read_report(path: Path) -> tuple[list[str], list[dict]]:
    """
    Read the Analytics CSV.

    The file starts with an "Applied filters:" block (one quoted, multi-line
    cell) followed by a blank line, then the header row and the data.

    Returns:
        (filter lines found before the header, data rows as dicts)

    Raises:
        ValueError: if no header row (first cell "Patron Given Name") is found
    """
    with open(path, "r", newline="", encoding="utf-8-sig") as fh:
        records = list(csv.reader(fh))

    header_idx = next(
        (i for i, rec in enumerate(records) if rec and rec[0].strip() == HEADER_FIRST_CELL),
        None,
    )
    if header_idx is None:
        raise ValueError(
            f'{path.name}: no header row starting with "{HEADER_FIRST_CELL}" was found. '
            'Is this a CSV export of the "Patron Information Detail" report?'
        )

    filter_lines = []
    for rec in records[:header_idx]:
        for cell in rec:
            filter_lines.extend(line.strip() for line in cell.splitlines() if line.strip())

    header = [h.strip() for h in records[header_idx]]
    rows = []
    for rec in records[header_idx + 1:]:
        if not any(cell.strip() for cell in rec):
            continue
        # Pad short rows so every column is present
        values = [cell.strip() for cell in rec] + [""] * (len(header) - len(rec))
        rows.append(dict(zip(header, values)))
    return filter_lines, rows


def check_filters(filter_lines: list[str]) -> list[str]:
    """Return the required filters that are missing; log any extra ones."""
    found = {line.lower() for line in filter_lines}
    missing = [f for f in REQUIRED_FILTERS if f.lower() not in found]
    required = {f.lower() for f in REQUIRED_FILTERS}
    for line in filter_lines:
        if line.lower() not in required and not line.lower().startswith("applied filters"):
            logger.info("Additional report filter: %s", line)
    return missing


# ---------------------------------------------------------------------------
# Judging one row
# ---------------------------------------------------------------------------

def campus_pair(row: dict, cfg: SourceConfig) -> tuple[Optional[tuple[str, str]], str]:
    """
    Find the single campus source pair on a row.

    Patron User ID At Source and Patron Source System can each hold several
    pipe-delimited values, paired by position. Pairs on OCLC's own source
    system (urn:mace:oclc:idm:...) are ignored.

    Returns:
        ((idAtSource, sourceSystem), "") when exactly one campus pair exists,
        otherwise (None, reason the row is skipped)
    """
    ids = [p.strip() for p in row[COL_ID_AT_SOURCE].split("|")]
    systems = [p.strip() for p in row[COL_SOURCE_SYSTEM].split("|")]
    if len(ids) != len(systems):
        return None, (
            f"REVIEW MANUALLY: {len(ids)} User ID At Source value(s) but "
            f"{len(systems)} Source System value(s)"
        )

    pairs = [(i, s) for i, s in zip(ids, systems) if not s.lower().startswith(OCLC_IDM_PREFIX)]
    if not pairs:
        return None, "only OCLC IDM source values"

    campus = []
    for id_part, sys_part in pairs:
        if campus_email(id_part, cfg)[0] and _same_system(sys_part, cfg):
            if (id_part, sys_part) not in campus:
                campus.append((id_part, sys_part))
    if not campus:
        return None, "no campus source pair (User ID At Source / Source System)"
    if len(campus) > 1:
        return None, f"REVIEW MANUALLY: {len(campus)} different campus source pairs"
    return campus[0], ""


def judge_row(row: dict, cfg: SourceConfig) -> tuple[Optional[tuple[str, str]], str]:
    """
    Apply the blank-record signature to one report row.

    Returns:
        ((idAtSource, sourceSystem), "") if the row is a blank record to delete,
        otherwise (None, the first rule it failed)
    """
    for col in NA_COLUMNS:
        if row[col] != "N/A":
            return None, f"{col} is '{row[col]}', not N/A"
    for col in EMPTY_COLUMNS:
        if row[col] != "":
            return None, f"{col} is '{row[col]}', not empty"
    for col, expected in FIXED_VALUES.items():
        if row[col] != expected:
            return None, f"{col} is '{row[col]}', not {expected}"

    pair, reason = campus_pair(row, cfg)
    if pair is None:
        return None, reason

    if row[COL_ILL_ID].lower() != pair[0].lower():
        return None, f"{COL_ILL_ID} '{row[COL_ILL_ID]}' does not match User ID At Source"
    return pair, ""


def select_blank_records(rows: list[dict], cfg: SourceConfig) -> list[tuple[str, str]]:
    """Return the unique (idAtSource, sourceSystem) pairs to delete; log every skipped row."""
    kept: list[tuple[str, str]] = []
    seen = set()
    skipped = duplicates = 0

    for line_no, row in enumerate(rows, start=1):
        pair, reason = judge_row(row, cfg)
        if pair is None:
            skipped += 1
            label = row[COL_ID_AT_SOURCE] or "(no User ID At Source)"
            log = logger.warning if reason.startswith("REVIEW MANUALLY") else logger.info
            log("Skipped row %d [%s]: %s", line_no, label, reason)
            continue
        key = (pair[0].lower(), pair[1].rstrip("/").lower())
        if key in seen:
            duplicates += 1
            logger.info("Duplicate row %d [%s]: already listed", line_no, pair[0])
            continue
        seen.add(key)
        kept.append(pair)

    logger.info(
        "Report rows: %d; blank records to delete: %d; skipped: %d; duplicates: %d",
        len(rows), len(kept), skipped, duplicates,
    )
    return kept


# ---------------------------------------------------------------------------
# Writing and uploading
# ---------------------------------------------------------------------------

def write_delete_file(pairs: list[tuple[str, str]], headers: list[str],
                      institution_id: str, out_path: Path) -> None:
    """Write the tab-delimited delete file (barcode and illId stay blank)."""
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with open(out_path, "w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh, delimiter="\t", quoting=csv.QUOTE_MINIMAL, lineterminator="\n")
        writer.writerow(headers)
        for id_at_source, source_system in pairs:
            values = {
                "institutionId": institution_id,
                "sourceSystem": source_system,
                "idAtSource": id_at_source,
            }
            writer.writerow([values.get(h, "") for h in headers])


def validate_delete_file(delete_file: Path, expected_headers: list[str]) -> int:
    """
    Check an already-built blank-patron delete file before uploading it as-is.

    Every row must have a blank barcode (a row with a barcode is a real patron
    and belongs to delete_expired_patrons.py) and both source values.

    Returns:
        Number of delete rows

    Raises:
        ValueError: describing the first problem found
    """
    if not delete_file.exists():
        raise ValueError(f"--upload-file not found: {delete_file}")
    with open(delete_file, "r", newline="", encoding="utf-8") as fh:
        records = [rec for rec in csv.reader(fh, delimiter="\t") if any(c.strip() for c in rec)]
    if not records:
        raise ValueError(f"--upload-file is empty: {delete_file}")

    header = [h.strip() for h in records[0]]
    if header != expected_headers:
        raise ValueError(
            f"--upload-file header does not match the delete layout "
            f"({len(header)} columns found, {len(expected_headers)} expected). "
            "Is this a formatted delete file?"
        )
    if len(records) == 1:
        raise ValueError(f"--upload-file has a header but no delete rows: {delete_file}")

    for line_no, rec in enumerate(records[1:], start=2):
        row = dict(zip(header, [c.strip() for c in rec] + [""] * (len(header) - len(rec))))
        if row.get("barcode"):
            raise ValueError(
                f"--upload-file line {line_no} has a barcode ({row['barcode']}). Blank patron "
                "records have none - this looks like a different delete file."
            )
        if not row.get("sourceSystem") or not row.get("idAtSource"):
            raise ValueError(
                f"--upload-file line {line_no} is missing sourceSystem or idAtSource; "
                "OCLC could not match the record."
            )
        if not row.get("institutionId"):
            raise ValueError(f"--upload-file line {line_no} is missing institutionId.")
    return len(records) - 1


def upload(lib_code: str, delete_file: Path) -> None:
    """Upload a delete file to /xfer/wms/in/pdelete after the 'yes' confirmation."""
    remote_path = upload_patron_delete(
        lib_code, delete_file, verify_fingerprint=True, require_confirmation=True
    )
    if remote_path:
        logger.info("Upload completed successfully: %s", remote_path)
    else:
        logger.info("Upload cancelled by user")


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def build_parser() -> argparse.ArgumentParser:
    """Build argument parser with all CLI options."""
    p = argparse.ArgumentParser(
        description='Build a delete file for blank patron records from the WMS Analytics '
                    '"Patron Information Detail" report'
    )
    p.add_argument("lib_code", help="Library code (e.g., wx_abc)")
    p.add_argument("--input-file", type=Path, default=None, metavar="PATH",
                   help='Report to read (default: newest "Patron Information Detail*.csv" '
                        "in the project folder)")
    p.add_argument("--domain",
                   help="Campus email domain (default: <SYM>_CAMPUS_DOMAIN in .env)")
    p.add_argument("--source-system",
                   help="Campus sourceSystem value (default: <SYM>_CAMPUS_SOURCE_SYSTEM in .env)")
    p.add_argument("--output-dir", default="patrons",
                   help="Local base output directory (the file goes in its deletes/ subfolder)")
    p.add_argument("--headers-file", default="headers_deletes.txt",
                   help="Path to delete file headers")
    p.add_argument("--dry-run", action="store_true",
                   help="Show what would be deleted and skipped; write nothing")
    p.add_argument("--upload", action="store_true",
                   help="Upload the delete file to /xfer/wms/in/pdelete (asks for confirmation)")
    p.add_argument("--upload-file", type=Path, default=None, metavar="PATH",
                   help="Upload an already-built blank-patron delete file as-is and exit: "
                        "no report is read. Still asks for confirmation.")
    return p


def build_config(args: argparse.Namespace, symbol: str) -> SourceConfig:
    """Resolve the campus domain / sourceSystem from CLI flags, falling back to .env."""
    domain_var = f"{symbol}_CAMPUS_DOMAIN"
    system_var = f"{symbol}_CAMPUS_SOURCE_SYSTEM"
    domain = args.domain or os.getenv(domain_var, "")
    source_system = args.source_system or os.getenv(system_var, "")

    missing = [name for name, val in ((domain_var, domain), (system_var, source_system)) if not val]
    if missing:
        logger.error(
            "Campus source settings not found for %s. Add %s to .env "
            "(or pass --domain / --source-system).", symbol, " and ".join(missing)
        )
        sys.exit(1)

    # No exclude list / category list: those are check_source.py concerns
    cfg = SourceConfig(domain, source_system, [], [])
    logger.info("Campus domain: %s", cfg.domain)
    logger.info("Campus sourceSystem: %s", cfg.source_system)
    return cfg


def setup_logging(symbol: str, date_str: str, to_file: bool) -> None:
    """Log to the console, and to logs/<SYM>blankpatronsdelete_MMDDYY.log unless dry-run."""
    handlers: list[logging.Handler] = [logging.StreamHandler(sys.stdout)]
    if to_file:
        log_dir = Path("logs")
        log_dir.mkdir(exist_ok=True)
        handlers.append(logging.FileHandler(
            log_dir / f"{symbol}blankpatronsdelete_{date_str}.log", encoding="utf-8"
        ))
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s", handlers=handlers
    )


def main(argv=None) -> None:
    """Main execution function."""
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.dry_run and (args.upload or args.upload_file):
        parser.error("--dry-run cannot be combined with --upload or --upload-file")
    if args.upload and args.upload_file:
        parser.error("use either --upload or --upload-file, not both")

    symbol = _derive_symbol(args.lib_code)
    date_str = datetime.today().strftime("%m%d%y")
    setup_logging(symbol, date_str, to_file=not args.dry_run)

    logger.info("=" * 60)
    logger.info("Starting delete blank patrons process for %s", symbol)
    logger.info("=" * 60)

    headers = load_headers(Path(args.headers_file))

    # --upload-file: push an existing delete file as-is and stop
    if args.upload_file is not None:
        try:
            row_count = validate_delete_file(args.upload_file, headers)
        except ValueError as e:
            logger.error("%s", e)
            sys.exit(1)
        logger.info("Uploading existing delete file as-is: %s (rows: %d)",
                    args.upload_file, row_count)
        upload(args.lib_code, args.upload_file)
        return

    institution_var = f"{symbol}_INSTITUTION_ID"
    institution_id = os.getenv(institution_var, "").strip()
    if not institution_id:
        logger.error("Institution ID is REQUIRED for delete operations. Set %s in .env "
                     "(e.g., %s=12345)", institution_var, institution_var)
        sys.exit(1)
    cfg = build_config(args, symbol)

    try:
        report_path = args.input_file if args.input_file else find_report(Path("."))
        logger.info("Reading report: %s", report_path)
        filter_lines, rows = read_report(report_path)
    except (FileNotFoundError, ValueError) as e:
        logger.error("%s", e)
        sys.exit(1)

    missing_filters = check_filters(filter_lines)
    if missing_filters:
        logger.error(
            "The report was not run with the required filter(s): %s. Re-run "
            '"Patron Information Detail" in WMS Analytics with both filters and export again.',
            "; ".join(missing_filters),
        )
        sys.exit(1)
    logger.info("Report filters verified: %s", "; ".join(REQUIRED_FILTERS))

    missing_cols = [c for c in REQUIRED_COLUMNS if rows and c not in rows[0]]
    if missing_cols:
        logger.error("Column(s) not found in the report: %s", ", ".join(missing_cols))
        sys.exit(1)

    pairs = select_blank_records(rows, cfg)
    if not pairs:
        logger.info("No blank patron records found. Nothing to write.")
        return

    out_path = Path(args.output_dir) / "deletes" / f"{symbol}blankpatronsdelete_{date_str}.txt"
    if args.dry_run:
        logger.info("DRY RUN - would write %d row(s) to %s:", len(pairs), out_path)
        for id_at_source, source_system in pairs:
            logger.info("  %s\t%s", source_system, id_at_source)
        return

    write_delete_file(pairs, headers, institution_id, out_path)
    logger.info("Delete file created: %s (rows: %d)", out_path, len(pairs))

    if args.upload:
        logger.info("Uploading delete file...")
        upload(args.lib_code, out_path)
    else:
        logger.info("No upload requested. Review the file, then run with "
                    "--upload-file %s", out_path)


if __name__ == "__main__":
    main()
