#!/usr/bin/env python3
"""
strip_barcode_prefix.py
-----------------------
Build a patron_updates.txt that removes a prefix from patron barcodes
(e.g. kc179467 -> 179467), for patrons that already carry the campus IdM
source pair.

PURPOSE
-------
After a library moves to campus single sign-on, a barcode prefix that only
existed for OCLC IDM logins can be dropped. OCLC finds the existing record by
idAtSource + sourceSystem and then applies the new barcode, so a patron can
only be renamed safely once the campus pair is on the record (see
check_source.py). This script therefore:

  1. Takes every patron whose barcode starts with the prefix.
  2. Keeps those where the rest of the barcode is all digits, the new barcode
     is not already in use, and the record has a verified campus pair.
  3. Writes a patron_updates.txt row for each:
         patron_barcode_old = current barcode       (kc179467)
         patron_barcode_new = barcode without prefix (179467)
         username           = new barcode, when the current username equals
                              the old barcode; otherwise blank (unchanged)
         idAtSource         = the campus email from the verified pair
         sourceSystem       = the campus sourceSystem
  4. Lists everything else in a review file with the reason.

Expired patrons and WMS staff accounts are included: a barcode change does not
depend on either.

USAGE
-----
    python data_fetcher.py wx_kpy --patrons --recent          # newest full patron report
    python strip_barcode_prefix.py wx_kpy --prefix kc --dry-run
    python strip_barcode_prefix.py wx_kpy --prefix kc         # write patron_updates.txt + review file

    Optional flags:
      --domain / --source-system   Override <SYM>_CAMPUS_DOMAIN / <SYM>_CAMPUS_SOURCE_SYSTEM
      --keep-username              Never change usernames
      --patron-file                Full patron report to read (default: newest downloaded)
      --output-file                Where to write patron_updates.txt (default: project root)
      --review-dir                 Where to write <SYM>_barcode_prefix_review_YYYYMMDD.txt
      --dry-run                    Print what would be written; write nothing

AFTER RUNNING
-------------
    python circ_patron_reload.py wx_kpy --offline
    # review patrons/reloads/KPYpatronreload.txt, then
    python circ_patron_reload.py wx_kpy --upload-file patrons/reloads/KPYpatronreload.txt

Do NOT add --use-expiration-date to that reload unless you mean to reset every
expiration date. Remove patron_updates.txt when finished.
"""

import argparse
import logging
import os
import re
import sys
from datetime import datetime
from pathlib import Path
from typing import Optional

import pandas as pd
from dotenv import load_dotenv

from check_source import (
    COL_BARCODE, COL_CATEGORY, COL_EMAIL, COL_FAMILY, COL_GIVEN, COL_ID_AT_SOURCE,
    COL_SOURCE_SYSTEM, COL_USERNAME,
    SourceConfig, campus_email, _derive_symbol, _find_patron_report, _print_preview,
    _same_system, _write_tsv, load_patron_df,
)

load_dotenv()

logger = logging.getLogger(__name__)

UPDATES_COLUMNS = [
    "patron_barcode_old", "patron_barcode_new", "username", "idAtSource", "sourceSystem",
]
REVIEW_COLUMNS = [
    "barcode", "new_barcode", "familyName", "givenName", "borrowerCategory",
    "email", "username", "reason",
]


def paired_campus_email(id_field, ss_field, cfg: SourceConfig) -> Optional[str]:
    """
    The campus email that sits at the same position as the campus sourceSystem
    in the two pipe-delimited source lists, or None.

    If the lists have different lengths, positions cannot be paired; then the
    first campus email is used, provided the campus sourceSystem is present.
    (Same rule as check_source.has_verified_pair.)
    """
    ids = [p.strip() for p in str(id_field).split("|")]
    systems = [p.strip() for p in str(ss_field).split("|")]

    if len(ids) == len(systems):
        for id_part, sys_part in zip(ids, systems):
            email, _ = campus_email(id_part, cfg)
            if email and _same_system(sys_part, cfg):
                return email
        return None

    if not any(_same_system(p, cfg) for p in systems):
        return None
    return next((e for e in (campus_email(p, cfg)[0] for p in ids) if e), None)


def classify(df: pd.DataFrame, prefix: str, cfg: SourceConfig, keep_username: bool) -> tuple:
    """Return (update_rows, review_rows) for every barcode that starts with prefix."""
    barcodes = df[COL_BARCODE].astype(str).str.strip()
    existing = set(barcodes.str.lower())
    has_prefix = barcodes.str.lower().str.startswith(prefix.lower())

    # First pass: proposed new barcode per prefixed patron
    proposed = {}
    for idx in df.index[has_prefix]:
        proposed[idx] = barcodes[idx][len(prefix):]
    counts = pd.Series(list(proposed.values()), dtype=str).str.lower().value_counts()

    updates, review, username_kept = [], [], 0
    for idx, new_barcode in proposed.items():
        row = df.loc[idx]
        old_barcode = barcodes[idx]
        username = str(row.get(COL_USERNAME, "")).strip()

        def to_review(reason: str) -> None:
            review.append({
                "barcode": old_barcode,
                "new_barcode": new_barcode,
                "familyName": row.get(COL_FAMILY, ""),
                "givenName": row.get(COL_GIVEN, ""),
                "borrowerCategory": row.get(COL_CATEGORY, ""),
                "email": row.get(COL_EMAIL, ""),
                "username": username,
                "reason": reason,
            })

        if not re.fullmatch(r"\d+", new_barcode):
            to_review(f"barcode after '{prefix}' is not all digits")
            continue
        if new_barcode.lower() in existing:
            to_review("new barcode is already used by another patron")
            continue
        if counts[new_barcode.lower()] > 1:
            to_review("new barcode would be shared by more than one patron")
            continue
        email = paired_campus_email(
            row.get(COL_ID_AT_SOURCE, ""), row.get(COL_SOURCE_SYSTEM, ""), cfg
        )
        if not email:
            to_review("no campus idAtSource/sourceSystem pair on the record "
                      "(run check_source.py and reload first)")
            continue

        new_username = ""
        if not keep_username and username.lower() == old_barcode.lower():
            new_username = new_barcode
        else:
            username_kept += 1
        updates.append({
            "patron_barcode_old": old_barcode,
            "patron_barcode_new": new_barcode,
            "username": new_username,
            "idAtSource": email,
            "sourceSystem": cfg.source_system,
        })

    logger.info("Barcodes starting with '%s': %d of %d patrons",
                prefix, len(proposed), len(df))
    if username_kept:
        logger.info("%d username(s) left unchanged (%s)", username_kept,
                    "--keep-username" if keep_username else "username is not the old barcode")
    return updates, review


def _print_summary(updates: list, review: list, lib_code: str, updates_path: Path,
                   review_path: Optional[Path], dry_run: bool) -> None:
    reasons = pd.Series([r["reason"] for r in review], dtype=str).value_counts()
    print()
    print("=" * 60)
    print("SUMMARY" + ("  (DRY RUN - nothing written)" if dry_run else ""))
    print("=" * 60)
    print(f"Barcode changes -> {updates_path.as_posix()}: {len(updates)}")
    print(f"  with username change          : {sum(1 for u in updates if u['username'])}")
    print(f"Review rows{f' -> {review_path.as_posix()}' if review_path else ''}: {len(review)}")
    for reason, n in reasons.items():
        print(f"  {n:>5}  {reason}")
    if updates and not dry_run:
        print()
        print("NEXT STEP:")
        print(f"  Review {updates_path.as_posix()}, then run:")
        print(f"    python circ_patron_reload.py {lib_code} --offline")
        print(f"  Remove {updates_path.as_posix()} when done so it does not filter your next reload.")
    print("=" * 60)
    print()


def _build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="Build patron_updates.txt that removes a barcode prefix for patrons "
                    "that already have the campus idAtSource/sourceSystem pair."
    )
    p.add_argument("lib_code", help="Library credential key, e.g. wx_kpy.")
    p.add_argument("--prefix", required=True,
                   help="Barcode prefix to remove, e.g. kc (not case-sensitive).")
    p.add_argument("--domain", help="Campus email domain (default: <SYM>_CAMPUS_DOMAIN in .env).")
    p.add_argument("--source-system",
                   help="Campus sourceSystem value (default: <SYM>_CAMPUS_SOURCE_SYSTEM in .env).")
    p.add_argument("--keep-username", action="store_true",
                   help="Never change usernames (default: a username equal to the old "
                        "barcode is changed to the new barcode).")
    p.add_argument("--patron-file", type=Path,
                   help="Full patron report to read (default: newest in patrons/downloads/ "
                        "or reports/<SYM>/patrons/).")
    p.add_argument("--output-file", type=Path, default=Path("patron_updates.txt"),
                   help="Output path for patron_updates.txt (default: patron_updates.txt).")
    p.add_argument("--review-dir", type=Path, default=Path("patrons/reports"),
                   help="Directory for <SYM>_barcode_prefix_review_YYYYMMDD.txt.")
    p.add_argument("--dry-run", action="store_true", help="Print results; write nothing.")
    return p


def main(argv=None) -> None:
    """Entry point."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(levelname)s: %(message)s",
        handlers=[logging.StreamHandler(sys.stdout)],
    )
    args = _build_arg_parser().parse_args(argv)
    symbol = _derive_symbol(args.lib_code)

    prefix = args.prefix.strip()
    if not prefix:
        logger.error("--prefix cannot be blank")
        sys.exit(1)

    domain = args.domain or os.getenv(f"{symbol}_CAMPUS_DOMAIN", "")
    source_system = args.source_system or os.getenv(f"{symbol}_CAMPUS_SOURCE_SYSTEM", "")
    if not domain or not source_system:
        logger.error("Add %s_CAMPUS_DOMAIN and %s_CAMPUS_SOURCE_SYSTEM to .env "
                     "(or pass --domain / --source-system).", symbol, symbol)
        sys.exit(1)
    cfg = SourceConfig(domain, source_system, [], [])

    try:
        patron_path = _find_patron_report(symbol, args.patron_file)
        logger.info("Using patron report: %s", patron_path)
        df = load_patron_df(patron_path)
    except (FileNotFoundError, ValueError) as e:
        logger.error("%s", e)
        sys.exit(1)

    updates, review = classify(df, prefix, cfg, args.keep_username)
    review_path = args.review_dir / f"{symbol}_barcode_prefix_review_{datetime.today():%Y%m%d}.txt"

    if args.dry_run:
        _print_preview("patron_updates.txt rows", updates, UPDATES_COLUMNS)
        _print_preview("review rows", review, REVIEW_COLUMNS)
        _print_summary(updates, review, args.lib_code, args.output_file, review_path, True)
        return

    if updates:
        _write_tsv(updates, UPDATES_COLUMNS, args.output_file)
    else:
        logger.info("No barcode changes; %s not written", args.output_file)
    if review:
        _write_tsv(review, REVIEW_COLUMNS, review_path)
    else:
        review_path = None
    _print_summary(updates, review, args.lib_code, args.output_file, review_path, False)


if __name__ == "__main__":
    main()
