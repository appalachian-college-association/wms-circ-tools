#!/usr/bin/env python3
"""
kpy_new_patrons.py
------------------
Build an OCLC patron load file (tab-delimited, 46 columns) for NEW Kentucky
Christian University (KPY) patrons from the "Library Accounts" .xlsb workbook
the Library Director uploads to OneHub.

Unlike circ_patron_reload.py (which reloads patrons OCLC already has), this
script starts from the campus workbook, so it is KCU-specific.

INPUT WORKBOOK
--------------
Sheet 1 - one patron per row, headers:  ID#  Last:  First:  Division:  Degree:  Email:
Sheet 2 - the list behind the Division: drop-down (one entry per row). This
          list is read on every run, so a category added to the template is
          accepted without editing this script (see EXPIRATION_YEARS below).

FIELD MAP
---------
    givenName           First:
    familyName          Last:
    institutionId       KPY_INSTITUTION_ID            (.env)
    barcode             ID#       (spaces removed, lowercase)
    idAtSource          Email:    only when it is a KPY_CAMPUS_DOMAIN address
    sourceSystem        KPY_CAMPUS_SOURCE_SYSTEM      (.env; only with idAtSource)
    borrowerCategory    Division: (registrar codes translated: UG, G1, D1)
    oclcExpirationDate  today + years for the category (or EXPIRATION_DATE)
    homeBranch          KPY_HOME_BRANCH               (.env)
    emailAddress        Email:    (spaces removed, lowercase)
    username            ID#       (omit with --no-username)
All other columns are written blank.

WHAT GOES TO THE REVIEW FILE (patrons/reports/KPY_new_patron_review_YYYYMMDD.txt)
--------------------------------------------------------------------------------
  NOT loaded : no ID#, no name, Division: blank / not on the Sheet 2 list /
               no expiration rule, or an earlier row with a repeated ID#
  Loaded, but WITHOUT idAtSource/sourceSystem : Email: is not a campus
               address, or the same campus address is on more than one row
  NOT loaded, existing patron : the newest downloaded KPY full patron report
               already has that email under a different barcode (loading the
               row could change that patron's barcode); --include-existing
               loads these anyway

USAGE
-----
    python kpy_new_patrons.py --dry-run                  # newest local workbook, preview only
    python kpy_new_patrons.py                            # write load file + review file
    python kpy_new_patrons.py --input-file "11.20.26_Library Accounts (5).xlsb"
    python kpy_new_patrons.py --fetch                    # download from OneHub, build, archive on OneHub
    python kpy_new_patrons.py --fetch --upload           # ...and upload to OCLC (scheduled run)

    Optional flags:
      --include-existing     Also load rows already in OCLC under another barcode
      --no-username          Leave the username column blank
      --barcode-prefix kc    Put text in front of ID# for barcode and username
      --use-expiration-date  Use EXPIRATION_DATE from .env for every patron
      --no-archive           With --fetch: leave the workbook in the OneHub inbox folder
      --upload / --upload-test   Upload the load file to OCLC production / test

AFTER RUNNING (manual)
----------------------
    Review patrons/reloads/KPYnewpatrons_YYYYMMDD.txt, then
    python circ_patron_reload.py wx_kpy --upload-file patrons/reloads/KPYnewpatrons_YYYYMMDD.txt
"""

import argparse
import csv
import ftplib
import logging
import os
import re
import sys
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path
from typing import Optional

import pandas as pd
from dotenv import load_dotenv

from check_source import SourceConfig, campus_email
from file_utils import load_headers

load_dotenv()

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# KCU-specific settings
# ---------------------------------------------------------------------------

DEFAULT_LIB_CODE = "wx_kpy"

# OneHub folders, from .env (needed only for --fetch):
#   KPY_ONEHUB_INBOX   - where the Library Director uploads the workbook
#   KPY_ONEHUB_ARCHIVE - where a processed workbook is moved
ONEHUB_INBOX = os.getenv("KPY_ONEHUB_INBOX", "").strip()
ONEHUB_ARCHIVE = os.getenv("KPY_ONEHUB_ARCHIVE", "").strip()

# "MM.DD.YY_Library Accounts<anything>.xlsb", e.g. "11.20.26_Library Accounts (5).xlsb"
ACCOUNTS_FILE_RE = re.compile(
    r"^(\d{1,2})\.(\d{1,2})\.(\d{2}|\d{4})_Library Accounts.*\.xlsb$", re.IGNORECASE
)

# Registrar codes -> OCLC borrower category (compared in lowercase)
CATEGORY_TRANSLATIONS = {"ug": "undergrad", "g1": "grad", "d1": "grad"}

# Common misspellings -> the spelling used in OCLC / Sheet 2 (compared in lowercase)
CATEGORY_ALIASES = {"affliated": "affiliated"}

# Years until expiration, by OCLC borrower category (lowercase).
# A category added to Sheet 2 also needs a line here, unless you run with
# --use-expiration-date; otherwise its patrons go to the review file.
EXPIRATION_YEARS = {
    "adj fac": 5,
    "affiliated": 1,
    "community": 1,
    "corporate": 1,
    "faculty": 5,
    "grad": 4,
    "reciprocal": 1,
    "staff": 5,
    "undergrad": 4,
}

# Used only if the workbook has no Sheet 2 list
FALLBACK_CATEGORIES = [
    "adj fac", "Affiliated", "community", "corporate", "faculty",
    "grad", "reciprocal", "staff", "undergrad",
]

# Workbook headers (compared after trimming, dropping the trailing ":" and lowercasing)
H_ID, H_LAST, H_FIRST, H_DIVISION, H_EMAIL = "id#", "last", "first", "division", "email"
REQUIRED_HEADERS = [H_ID, H_LAST, H_FIRST, H_DIVISION, H_EMAIL]
# Other spellings accepted for a header (after the same trimming and lowercasing)
HEADER_ALIASES = {"id": H_ID}

REVIEW_COLUMNS = [
    "source_file", "row", "barcode", "familyName", "givenName",
    "division", "email", "loaded", "reason",
]


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------

def _symbol(lib_code: str) -> str:
    """'wx_kpy' -> 'KPY'."""
    return lib_code.split("_")[-1].upper()


def _cell_text(value) -> str:
    """One workbook cell as trimmed text. Whole numbers lose the '.0' Excel adds."""
    if value is None:
        return ""
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return str(value).replace("\xa0", " ").strip()


def _norm_header(value) -> str:
    text = _cell_text(value).rstrip(":").strip().lower()
    return HEADER_ALIASES.get(text, text)


def clean_id(value: str) -> str:
    """ID#: remove every space, lowercase."""
    return re.sub(r"\s+", "", value).lower()


def clean_email(value: str) -> str:
    """Email: remove every space and mail-client wrapping (mailto:, <>, quotes), lowercase."""
    text = re.sub(r"\s+", "", value).lower()
    if text.startswith("mailto:"):
        text = text[len("mailto:"):]
    return text.strip("<>\"',;")


def add_years(start: date, years: int) -> date:
    """Same day N years later (Feb 29 -> Feb 28 when the target year has no leap day)."""
    try:
        return start.replace(year=start.year + years)
    except ValueError:
        return start.replace(year=start.year + years, day=28)


def filename_date(name: str) -> Optional[date]:
    """Date from a 'MM.DD.YY_Library Accounts*.xlsb' filename, or None if it does not match."""
    m = ACCOUNTS_FILE_RE.match(name)
    if not m:
        return None
    month, day, year = int(m.group(1)), int(m.group(2)), int(m.group(3))
    if year < 100:
        year += 2000
    try:
        return date(year, month, day)
    except ValueError:
        return None


# ---------------------------------------------------------------------------
# Borrower categories (from Sheet 2)
# ---------------------------------------------------------------------------

@dataclass
class CategoryRules:
    """Valid OCLC borrower categories, keyed by lowercase, valued as written in Sheet 2."""
    canonical: dict

    @classmethod
    def from_list(cls, entries: list) -> "CategoryRules":
        canonical = {}
        for entry in entries:
            text = " ".join(str(entry).split())
            key = text.lower()
            # Registrar codes are on the drop-down list but are not OCLC categories
            if text and key not in CATEGORY_TRANSLATIONS:
                canonical.setdefault(key, text)
        return cls(canonical)

    def resolve(self, division: str) -> Optional[str]:
        """Division: entry -> OCLC borrowerCategory, or None when it is not valid."""
        key = " ".join(division.split()).lower()
        key = CATEGORY_TRANSLATIONS.get(key, key)
        key = CATEGORY_ALIASES.get(key, key)
        return self.canonical.get(key)


# ---------------------------------------------------------------------------
# Reading the workbook
# ---------------------------------------------------------------------------

def read_workbook(path: Path) -> tuple:
    """
    Return (rows, categories) from the Library Accounts workbook.

    rows       : list of dicts {row, id, last, first, division, email} (raw, trimmed text)
    categories : Sheet 2 entries, or None when the workbook has no second sheet
    """
    from pyxlsb import open_workbook  # imported here so --help works without it

    with open_workbook(str(path)) as wb:
        sheet_count = len(wb.sheets)
        with wb.get_sheet(1) as sheet:
            grid = [[_cell_text(c.v) for c in row] for row in sheet.rows()]
        categories = None
        if sheet_count >= 2:
            with wb.get_sheet(2) as sheet:
                categories = [
                    text for row in sheet.rows()
                    for text in [_cell_text(row[0].v) if row else ""] if text
                ]

    # Header row = first of the top rows that has an "ID#" cell
    header_idx = next(
        (i for i, cells in enumerate(grid[:10]) if H_ID in [_norm_header(c) for c in cells]),
        None,
    )
    if header_idx is None:
        raise ValueError(f"No 'ID#' header found in the first sheet of {path.name}")
    positions = {_norm_header(c): n for n, c in reversed(list(enumerate(grid[header_idx])))}
    missing = [h for h in REQUIRED_HEADERS if h not in positions]
    if missing:
        raise ValueError(
            f"{path.name} is missing column(s): {', '.join(missing)} "
            f"(expected ID#, Last:, First:, Division:, Email:)"
        )

    def cell(cells: list, header: str) -> str:
        n = positions[header]
        return cells[n] if n < len(cells) else ""

    rows = []
    for i, cells in enumerate(grid[header_idx + 1:], start=header_idx + 2):
        if not any(cells):
            continue
        rows.append({
            "row": i,  # row number as shown in Excel
            "id": cell(cells, H_ID),
            "last": cell(cells, H_LAST),
            "first": cell(cells, H_FIRST),
            "division": cell(cells, H_DIVISION),
            "email": cell(cells, H_EMAIL),
        })
    return rows, categories


# ---------------------------------------------------------------------------
# Building patron rows
# ---------------------------------------------------------------------------

@dataclass
class BuildConfig:
    """Everything needed to turn a workbook row into an OCLC patron row."""
    institution_id: str
    home_branch: str
    source: SourceConfig
    include_username: bool = True
    barcode_prefix: str = ""
    fixed_expiration: Optional[str] = None  # EXPIRATION_DATE override, else calculated
    today: date = field(default_factory=date.today)


def _review(source_file: str, raw: dict, loaded: bool, reason: str) -> dict:
    return {
        "source_file": source_file,
        "row": raw["row"],
        "barcode": clean_id(raw["id"]),
        "familyName": raw["last"],
        "givenName": raw["first"],
        "division": raw["division"],
        "email": raw["email"],
        "loaded": "yes" if loaded else "no",
        "reason": reason,
    }


def build_patron(raw: dict, rules: CategoryRules, cfg: BuildConfig) -> tuple:
    """
    One workbook row -> (patron_fields, problem).

    patron_fields is None when the row cannot be loaded (problem says why).
    Otherwise problem is "" or the reason the source values were left out.
    """
    barcode = clean_id(raw["id"])
    if not barcode:
        return None, "no ID#"
    if cfg.barcode_prefix and not barcode.startswith(cfg.barcode_prefix):
        barcode = cfg.barcode_prefix + barcode
    if not raw["last"] and not raw["first"]:
        return None, "no name"

    if not raw["division"]:
        return None, "Division: is blank"
    category = rules.resolve(raw["division"])
    if category is None:
        return None, f"Division: '{raw['division']}' is not a valid borrower category"

    if cfg.fixed_expiration:
        expiration = cfg.fixed_expiration
    else:
        years = EXPIRATION_YEARS.get(category.lower())
        if years is None:
            return None, (f"no expiration rule for category '{category}' "
                          f"(add it to EXPIRATION_YEARS or use --use-expiration-date)")
        expiration = add_years(cfg.today, years).isoformat()

    email = clean_email(raw["email"])
    campus, _ = campus_email(email, cfg.source)
    problem = ""
    if not campus:
        shown = f"'{email}'" if email else "blank"
        problem = (f"Email: {shown} is not an @{cfg.source.domain} address - "
                   f"loaded without idAtSource/sourceSystem")

    patron = {
        "givenName": raw["first"],
        "familyName": raw["last"],
        "institutionId": cfg.institution_id,
        "barcode": barcode,
        "idAtSource": campus or "",
        "sourceSystem": cfg.source.source_system if campus else "",
        "borrowerCategory": category,
        "oclcExpirationDate": expiration,
        "homeBranch": cfg.home_branch,
        "emailAddress": email,
        "username": barcode if cfg.include_username else "",
    }
    return patron, problem


def build_all(inputs: list, cfg: BuildConfig) -> tuple:
    """
    Process workbooks in the order given (oldest first).

    inputs: list of (path, display_name). Returns (entries, review_rows), where
    each entry is (patron_fields, source_file, workbook_row).
    A repeated ID# keeps the LAST row seen; a campus email used by more than
    one patron is not unique, so those patrons load without source values.
    """
    patrons = {}  # barcode -> (patron, source_file, raw)
    review = []

    for path, display_name in inputs:
        rows, sheet_categories = read_workbook(path)
        if sheet_categories:
            rules = CategoryRules.from_list(sheet_categories)
            logger.info("%s: %d row(s); categories from Sheet 2: %s",
                        display_name, len(rows), ", ".join(rules.canonical.values()))
        else:
            rules = CategoryRules.from_list(FALLBACK_CATEGORIES)
            logger.warning("%s: no category list on Sheet 2; using the built-in list",
                           display_name)

        for raw in rows:
            patron, problem = build_patron(raw, rules, cfg)
            if patron is None:
                review.append(_review(display_name, raw, False, problem))
                continue
            barcode = patron["barcode"]
            if barcode in patrons:
                _, old_file, old_raw = patrons[barcode]
                review.append(_review(
                    old_file, old_raw, False,
                    f"ID# repeated; used the later row ({display_name} row {raw['row']})",
                ))
            patrons[barcode] = (patron, display_name, raw)
            if problem:
                review.append(_review(display_name, raw, True, problem))

    # A superseded duplicate may already have a "loaded" note; drop notes for rows not kept
    kept = {(src, raw["row"]) for _, src, raw in patrons.values()}
    review = [r for r in review
              if r["loaded"] == "no" or (r["source_file"], r["row"]) in kept]

    # idAtSource must be unique
    by_email = {}
    for patron, src, raw in patrons.values():
        if patron["idAtSource"]:
            by_email.setdefault(patron["idAtSource"], []).append((patron, src, raw))
    for email, group in by_email.items():
        if len(group) < 2:
            continue
        for patron, src, raw in group:
            patron["idAtSource"] = patron["sourceSystem"] = ""
            review.append(_review(
                src, raw, True,
                f"Email: {email} is on {len(group)} rows - "
                f"loaded without idAtSource/sourceSystem",
            ))

    return list(patrons.values()), review


# ---------------------------------------------------------------------------
# Input files: local or OneHub
# ---------------------------------------------------------------------------

def find_local_workbook(search_dirs: list) -> Path:
    """Newest 'MM.DD.YY_Library Accounts*.xlsb' / KPY_Library_Accounts_*.xlsb by file time."""
    found = []
    for d in search_dirs:
        if d.exists():
            found += [p for p in d.glob("*.xlsb")
                      if "library" in p.name.lower() and not p.name.startswith("~$")]
    if not found:
        raise FileNotFoundError(
            "No Library Accounts .xlsb found in: "
            + ", ".join(str(d) for d in search_dirs)
            + ". Pass --input-file or use --fetch."
        )
    return max(found, key=lambda p: p.stat().st_mtime)


def fetch_from_onehub(hub, downloads_dir: Path, symbol: str) -> list:
    """
    Download every pending workbook from the OneHub inbox, oldest first.

    Returns a list of (local_path, remote_name). Local copies get a clean name:
    <SYM>_Library_Accounts_YYYYMMDD.xlsb (plus _2, _3 for same-day files).
    """
    pending = sorted(
        (filename_date(n), n) for n in hub.list_files(ONEHUB_INBOX) if filename_date(n)
    )
    if not pending:
        logger.info("No 'MM.DD.YY_Library Accounts*.xlsb' files waiting in %s", ONEHUB_INBOX)
        return []

    logger.info("%d workbook(s) waiting in %s", len(pending), ONEHUB_INBOX)
    fetched, used = [], set()
    for file_date, remote_name in pending:
        base = f"{symbol}_Library_Accounts_{file_date:%Y%m%d}"
        local_name, n = f"{base}.xlsb", 1
        while local_name in used:
            n += 1
            local_name = f"{base}_{n}.xlsb"
        used.add(local_name)
        local_path = hub.download(ONEHUB_INBOX, remote_name, downloads_dir / local_name)
        fetched.append((local_path, remote_name))
    return fetched


# ---------------------------------------------------------------------------
# Output
# ---------------------------------------------------------------------------

def write_load_file(patrons: list, headers: list, out_path: Path) -> None:
    """Write the 46-column tab-delimited load file; unmapped columns are blank."""
    df = pd.DataFrame([{h: p.get(h, "") for h in headers} for p in patrons], columns=headers)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(out_path, sep="\t", index=False, quoting=csv.QUOTE_MINIMAL)
    logger.info("Wrote load file: %s (rows: %d)", out_path, len(df))


def write_review_file(review: list, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=REVIEW_COLUMNS, delimiter="\t")
        writer.writeheader()
        writer.writerows(review)
    logger.info("Wrote review file: %s (rows: %d)", path, len(review))


EXISTING_REASON = "already in OCLC as barcode"


def check_existing_patrons(entries: list, symbol: str, include_existing: bool) -> tuple:
    """
    Compare the new patrons with the newest downloaded full patron report and
    return (entries_to_load, review_rows).

    An "existing patron" is a workbook row whose email is already in OCLC under
    a DIFFERENT barcode - found in Patron_Email_Address or in the idAtSource
    list. OCLC matches an incoming row by idAtSource + sourceSystem when the
    record has that pair (otherwise by barcode), so loading such a row either
    CHANGES the existing patron's barcode and username or creates a second
    record. They are therefore left out unless include_existing is set.

    A row whose barcode already exists is an ordinary update and is loaded.
    """
    from file_utils import find_latest_patron_report, safe_read_txt
    try:
        report, _ = find_latest_patron_report(
            symbol, [Path("patrons") / "downloads", Path("reports") / symbol / "patrons"]
        )
        df = safe_read_txt(report)
        barcodes = df["Patron_Barcode"].astype(str).str.strip()
        emails = df["Patron_Email_Address"].astype(str).str.strip().str.lower()
        id_lists = df["Patron_User_ID_At_Source"].astype(str).str.lower()
    except (FileNotFoundError, ValueError, KeyError) as e:
        logger.warning("=" * 60)
        logger.warning("EXISTING-PATRON CHECK SKIPPED: %s", e)
        logger.warning("Patrons already in OCLC under another barcode were NOT left out.")
        logger.warning("Run: python data_fetcher.py wx_%s --patrons --recent", symbol.lower())
        logger.warning("=" * 60)
        return entries, []

    existing = set(barcodes.str.lower())
    by_email = {}
    for barcode, email, id_list in zip(barcodes, emails, id_lists):
        for value in {email, *(part.strip() for part in id_list.split("|"))}:
            if "@" in value:
                by_email.setdefault(value, set()).add(barcode)

    kept, notes, updates = [], [], 0
    for entry in entries:
        patron, src, raw = entry
        others = set()
        if patron["barcode"] in existing:
            updates += 1
        elif patron["emailAddress"]:
            others = by_email.get(patron["emailAddress"], set())
        if not others:
            kept.append(entry)
            continue
        found = ", ".join(sorted(others))
        if include_existing:
            kept.append(entry)
            notes.append(_review(src, raw, True,
                                 f"{EXISTING_REASON} {found}; loaded (--include-existing)"))
        else:
            notes.append(_review(src, raw, False,
                                 f"{EXISTING_REASON} {found}; left out so the existing "
                                 f"barcode is not changed"))
    logger.info("Compared with %s: %d row(s) match an existing barcode (updates), "
                "%d row(s) are existing patrons under another barcode (%s)",
                report.name, updates, len(notes),
                "loaded" if include_existing else "left out")
    return kept, notes


def print_summary(patrons: list, review: list, out_path: Optional[Path],
                  review_path: Optional[Path], dry_run: bool) -> None:
    not_loaded = sum(1 for r in review if r["loaded"] == "no")
    no_source = sum(1 for p in patrons if not p["idAtSource"])
    categories = pd.Series([p["borrowerCategory"] for p in patrons], dtype=str).value_counts()
    print()
    print("=" * 60)
    print("SUMMARY" + ("  (DRY RUN - nothing written)" if dry_run else ""))
    print("=" * 60)
    print(f"Patrons in load file            : {len(patrons)}")
    for category, n in categories.items():
        print(f"  {category:<30}: {n}")
    print(f"  loaded without source values  : {no_source}")
    print(f"Rows NOT loaded (see review)    : {not_loaded}")
    existing = sum(1 for r in review
                   if r["loaded"] == "no" and r["reason"].startswith(EXISTING_REASON))
    print(f"  existing patrons left out     : {existing}")
    if out_path is not None:
        print(f"Load file   -> {out_path.as_posix()}")
    if review_path is not None:
        print(f"Review file -> {review_path.as_posix()} ({len(review)} rows)")
    print("=" * 60)
    print()


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def _build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="Build an OCLC patron load file for new KCU (KPY) patrons from the "
                    "Library Accounts .xlsb workbook."
    )
    p.add_argument("lib_code", nargs="?", default=DEFAULT_LIB_CODE,
                   help=f"Library credential key (default: {DEFAULT_LIB_CODE}).")
    p.add_argument("--input-file", type=Path, action="append",
                   help="Workbook to read; repeatable, oldest first (default: newest "
                        "Library Accounts .xlsb in patrons/downloads/ or the project root).")
    p.add_argument("--fetch", action="store_true",
                   help="Download the waiting workbook(s) from the OneHub folder "
                        "KPY_ONEHUB_INBOX (.env), and move them to KPY_ONEHUB_ARCHIVE "
                        "after the load file is built.")
    p.add_argument("--no-archive", action="store_true",
                   help="With --fetch: leave the workbook(s) where they are on OneHub.")
    p.add_argument("--include-existing", action="store_true",
                   help="Also load rows whose email is already in OCLC under a different "
                        "barcode (default: leave them out and list them for review).")
    p.add_argument("--no-username", action="store_true",
                   help="Leave the username column blank (default: username = ID#).")
    p.add_argument("--barcode-prefix", default="", metavar="TEXT",
                   help="Text to put in front of ID# for barcode and username, e.g. kc "
                        "(default: none - barcode = ID#).")
    p.add_argument("--use-expiration-date", action="store_true",
                   help="Use EXPIRATION_DATE from .env for every patron instead of "
                        "calculating it from the borrower category.")
    p.add_argument("--headers-file", type=Path, default=Path("headers_formattedpatron.txt"),
                   help="Path to headers (46 columns).")
    p.add_argument("--output-dir", type=Path, default=Path("patrons"),
                   help="Local base output directory (default: patrons).")
    p.add_argument("--upload", action="store_true",
                   help="Upload the load file to OCLC PRODUCTION (/xfer/wms/in/patron).")
    p.add_argument("--upload-test", action="store_true",
                   help="Upload the load file to the OCLC TEST directory instead.")
    p.add_argument("--dry-run", action="store_true",
                   help="Print previews and counts; write nothing, archive nothing, "
                        "upload nothing.")
    return p


def _setup_logging(symbol: str) -> None:
    log_dir = Path("logs")
    log_dir.mkdir(exist_ok=True)
    log_path = log_dir / f"{symbol}newpatrons_{datetime.today():%m%d%y}.log"
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
        handlers=[logging.FileHandler(log_path, encoding="utf-8"),
                  logging.StreamHandler(sys.stdout)],
    )


def _load_config(args: argparse.Namespace, symbol: str) -> BuildConfig:
    """Read the .env values; exit with a clear message when a required one is missing."""
    names = [f"{symbol}_INSTITUTION_ID", f"{symbol}_CAMPUS_DOMAIN",
             f"{symbol}_CAMPUS_SOURCE_SYSTEM", f"{symbol}_HOME_BRANCH"]
    values = [os.getenv(n, "").strip() for n in names]
    missing = [n for n, v in zip(names, values) if not v]
    if missing:
        logger.error("Missing in .env: %s", ", ".join(missing))
        sys.exit(1)
    institution_id, domain, source_system, home_branch = values

    fixed_expiration = None
    if args.use_expiration_date:
        fixed_expiration = os.getenv("EXPIRATION_DATE", "").strip()
        if not fixed_expiration or fixed_expiration.upper() == "IGNORE":
            logger.error("--use-expiration-date needs EXPIRATION_DATE (YYYY-MM-DD) in .env")
            sys.exit(1)
        logger.info("Using EXPIRATION_DATE from .env for every patron: %s", fixed_expiration)

    logger.info("Institution ID: %s | homeBranch: %s | campus domain: %s",
                institution_id, home_branch, domain)
    return BuildConfig(
        institution_id=institution_id,
        home_branch=home_branch,
        source=SourceConfig(domain, source_system, [], []),
        include_username=not args.no_username,
        barcode_prefix=clean_id(args.barcode_prefix or ""),
        fixed_expiration=fixed_expiration,
    )


def _preview(patrons: list, review: list, limit: int = 10) -> None:
    cols = ["givenName", "familyName", "barcode", "idAtSource", "borrowerCategory",
            "oclcExpirationDate", "homeBranch", "emailAddress", "username"]
    print(f"\nload file rows ({len(patrons)}; showing up to {limit}, mapped columns only):")
    print("\t".join(cols))
    for p in patrons[:limit]:
        print("\t".join(str(p[c]) for c in cols))
    print(f"\nreview rows ({len(review)}; showing up to {limit}):")
    print("\t".join(REVIEW_COLUMNS))
    for r in review[:limit]:
        print("\t".join(str(r[c]) for c in REVIEW_COLUMNS))


def _run(args: argparse.Namespace, symbol: str, hub) -> None:
    """Everything after the (optional) OneHub connection is open."""
    cfg = _load_config(args, symbol)
    headers = load_headers(args.headers_file)
    if len(headers) != 46:
        raise ValueError(f"Expected 46 headers, found {len(headers)} in {args.headers_file}")

    # 1. Locate the workbook(s)
    remote_names = []
    if hub is not None:
        fetched = fetch_from_onehub(hub, args.output_dir / "downloads", symbol)
        if not fetched:
            return
        inputs = [(path, remote) for path, remote in fetched]
        remote_names = [remote for _, remote in fetched]
    elif args.input_file:
        for path in args.input_file:
            if not path.exists():
                raise FileNotFoundError(f"--input-file not found: {path}")
        inputs = [(path, path.name) for path in args.input_file]
    else:
        path = find_local_workbook([args.output_dir / "downloads", Path(".")])
        inputs = [(path, path.name)]
    for path, _ in inputs:
        logger.info("Using workbook: %s", path)

    # 2. Build
    entries, review = build_all(inputs, cfg)
    if entries:
        entries, existing_notes = check_existing_patrons(
            entries, symbol, args.include_existing
        )
        review += existing_notes
    patrons = [patron for patron, _, _ in entries]

    stamp = f"{datetime.today():%Y%m%d}"
    out_path = args.output_dir / "reloads" / f"{symbol}newpatrons_{stamp}.txt"
    review_path = args.output_dir / "reports" / f"{symbol}_new_patron_review_{stamp}.txt"

    if args.dry_run:
        _preview(patrons, review)
        print_summary(patrons, review, out_path if patrons else None,
                      review_path if review else None, dry_run=True)
        return

    # 3. Write
    if patrons:
        write_load_file(patrons, headers, out_path)
    else:
        logger.warning("No loadable patrons; load file not written")
        out_path = None
    if review:
        write_review_file(review, review_path)
    else:
        logger.info("Nothing to review; review file not written")
        review_path = None

    # 4. Upload to OCLC (only when asked)
    if out_path is not None and (args.upload or args.upload_test):
        from data_loader import upload_patron_reload
        remote_dir = "/xfer/wms/test/in/patron" if args.upload_test else "/xfer/wms/in/patron"
        logger.warning("UPLOADING TO %s: %s",
                       "TEST" if args.upload_test else "PRODUCTION", remote_dir)
        uploaded = upload_patron_reload(args.lib_code, out_path, remote_dir=remote_dir)
        logger.info("Uploaded successfully: %s", uploaded)

    # 5. Archive on OneHub - last, so a failed run leaves the workbook waiting
    if hub is not None and not args.no_archive:
        for remote_name in remote_names:
            hub.move(ONEHUB_INBOX, remote_name, ONEHUB_ARCHIVE)

    print_summary(patrons, review, out_path, review_path, dry_run=False)
    if out_path is not None and not (args.upload or args.upload_test):
        print("NEXT STEP:")
        print(f"  Review {out_path.as_posix()}, then run:")
        print(f"    python circ_patron_reload.py {args.lib_code} --upload-file {out_path.as_posix()}")
        print()


def main(argv=None) -> None:
    """Entry point."""
    args = _build_arg_parser().parse_args(argv)
    symbol = _symbol(args.lib_code)
    _setup_logging(symbol)
    logger.info("=" * 60)
    logger.info("Starting %s new patron load build", symbol)
    logger.info("=" * 60)

    if args.fetch and args.input_file:
        logger.error("Use either --fetch or --input-file, not both")
        sys.exit(1)
    if args.fetch and not (ONEHUB_INBOX and (ONEHUB_ARCHIVE or args.no_archive)):
        logger.error("--fetch needs KPY_ONEHUB_INBOX and KPY_ONEHUB_ARCHIVE in .env")
        sys.exit(1)

    # Check optional modules up front, before anything is downloaded
    try:
        import pyxlsb  # noqa: F401  (reads the .xlsb workbook)
        if args.fetch:
            from onehub_utils import OneHubClient
    except ModuleNotFoundError as e:
        if e.name == "onehub_utils":
            logger.error("--fetch needs onehub_utils.py (a local helper that is not in the "
                         "repository). Download the workbook by hand and use --input-file.")
        else:
            logger.error("Python module '%s' is not installed for %s. Activate the project "
                         "virtual environment, or run: pip install -r requirements.txt",
                         e.name, sys.executable)
        sys.exit(1)

    try:
        if args.fetch:
            with OneHubClient() as hub:
                _run(args, symbol, hub)
        else:
            _run(args, symbol, None)
    except (FileNotFoundError, ValueError, ConnectionError, RuntimeError,
            *ftplib.all_errors) as e:
        logger.error("%s", e)
        sys.exit(1)


if __name__ == "__main__":
    main()
