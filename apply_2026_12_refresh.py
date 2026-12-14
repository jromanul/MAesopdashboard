#!/usr/bin/env python3
"""
December 2026 refresh: bring every form year, 2014-2025, up to DOL's December 1,
2026 EFAST2 release. Reads the bulk files at run time (DOL_CACHE_DIR), so it
carries no copied figures. Idempotent; backs up the database first.

WHAT WAS CHECKED
----------------
DOL republished every form year's bulk files (Latest and All versions of the
Form 5500, 5500-SF and Schedules H and I, 2013-2025) on December 1, 2026; the
database had been reconciled to the September 30 release. scan_dol_filers was
run for every form year, 2014-2025, against the new files: every MA ESOP
return DOL holds was compared with the database, and every stored row with its
own return and schedules. 2014-2022 are unchanged: no return added, removed or
amended, and every stored field still matches. Every candidate below was
reviewed by hand against its return, its schedules and the plan's other years.

WHAT IT FOUND
-------------
1. FORM YEAR 2025: 63 returns, taking it from 57 tracked filings to 120. Most
   are calendar-year plans that filed by the October 15, 2026 extended deadline.
   - 57 continue a tracked plan under its own plan number. Halloran Consulting
     Group's is filed under plan 001 (as its 2020-2022 returns were; 2023-2024
     used 002): it is the ESOP by name and code, its opening 136 participants
     and $3,710,647 equal its 2024 closing figures, and its 401(k), filed under
     001 two days later, displaced it from the Latest file.
   - Five sponsors are new to the dataset: Winchester Savings Bank (an ESOP
     effective January 1, 2025, coded 2O and holding $3.5M of employer
     securities; bank ESOPs are counted, owner's decision of 2026-10-28), The O'Connell
     Companies (Holyoke; a leveraged ESOP effective 2025 with 224 participants
     and $22.4M of company stock), SVN International (Brookline) and Sage
     Analysis Group (Boston), both leveraged ESOPs effective 2025, and Hobbs
     Madison (see 2). Their names are in scan_dol_filers.NEW_COMPANY_NAMES.
   - Boston Brace International's final return. The company was sold in
     January 2024; the ESOP's company stock left the plan during that year
     ($4.2M at the start, none at the end, $7.4M paid out), and its 2025
     return, distributing the last $2.1M, is coded 2I2E only, so the code test
     cannot see it. Recorded in scan_dol_filers.ESOP_WITHOUT_CODE, as Picis's
     uncoded final return is.
   2025 stays the open form year. [Corrected by the December 2026 audit,
   apply_2026_12_audit.py; this paragraph first said 102 of 122 and named four
   calendar-year plans as unfiled.] 103 of the 122 plans active in 2024 have
   a 2025 return in the database (RCM Services' under its new EIN 043402479;
   Northern Construction's under plan 003), and Abt Global's, mailed from
   Maryland, joined them in the audit (104). Of the other 18, 16 run fiscal
   plan years whose 2025 returns are not due, with an extension, until 2027
   (among them Shawmut Group, both New England Biolabs plans, Web Industries,
   Physical Sciences and International Data Group). Brait Builders filed a
   2025 return for the plan renamed a profit-sharing plan, with no ESOP code
   (not counted; scan_dol_filers.KNOWN_NOT_TRACKED). Only Atlantic Sintered,
   a calendar-year plan, has filed nothing for 2025. Counting 2025 now would
   show a false decline on the Trends page.

2. HOBBS MADISON, INC. (Harvard), 2023 AND 2024: its ESOP (plan 002, a
   leveraged S-corporation ESOP effective January 1, 2022) filed its 2023,
   2024 and 2025 returns in October 2026. The two late returns join form years
   2023 and 2024 (30 and 33 participants); its 401(k) is plan 001.

3. AMENDED 2024 RETURNS
   - The L.S. Starrett Company, both ESOPs (plans 002 and 004). The returns
     accepted in April 2026 reported no participants at June 30, 2025 while the
     plans still held $1,031,368 and $142,314. Amendments filed October 15,
     2026 report 265 participants (165 active) and 272 (all active), and each
     plan's final return for July-December 2025 opens with those counts and
     pays out the remaining balance. Both rows now carry the amended counts,
     contributions and distributions; both therefore count as active plans in
     2024 (they had been counted as winding down).
   - CourtSmart Digital Systems: an amendment filed October 14, 2026 records
     the plan's revaluation in 2024. Assets $15,624,641 -> $19,323,645, net
     income $75,559 -> $3,774,563; employer securities stay as filed
     ($15,615,017). Its 2025 return opens from the amended balance.

EFFECT ON THE DASHBOARD (form year 2024, the headline year)
   Filed plans 133 -> 134; active plans 119 -> 122; participants in active plans
   27,856 -> 28,426; assets of active plans $3.988B -> $3.993B. Form year 2023:
   134 -> 135 filed, 120 -> 121 active (first given as 121 -> 122, a count that
   left in Green International Affiliates, which ZOMBIE_PLAN_EINS excludes).
   No figure for 2014-2022 changes.

NOT CHANGED, FOR THE OWNER TO REVIEW
   - Industry codes of the five new sponsors are as filed (not yet checked
     against company websites, as the owner's May 2026 review did). Sage
     Analysis Group's 541600 is a padded code; its sector, Professional &
     Technical Services, is right either way.

HOW IT RUNS
-----------
The same passes, under the same rules, as the October 2026 refresh and sweep;
this script only chains them:
   1. Every form year's MA ESOP returns that the database does not hold are
      imported through scan_dol_filers (classify, then import_rows), so the
      reviewed exclusion, duplicate and Massachusetts-based rules apply.
   2. Every stored row is matched again to the return it represents
      (dol_bulk.canonical_return) and that return's own schedules, joined by
      ACK_ID. Rows whose return is not a Massachusetts-based company's are
      removed; financials are re-derived strictly from end-of-year fields;
      participant counts are taken from the same return as the dollars.
   3. Identity: cities from each row's own return (spelled as
      scan_dol_filers.CITY_SPELLINGS has them); open-year rows take the
      casing and curated industry of the plan's earlier rows; the reviewed
      industry codes, sponsor names and town spellings of the October
      company-information audit are applied to every row, new ones included.
   4. The filtered schedule rows (data/form5500/) are rewritten, unreported
      employer securities stay NULL, and the annual summaries are recomputed
      (the open form year, 2025, still gets none).

Usage:
    DOL_CACHE_DIR=/path/to/zips python3 apply_2026_12_refresh.py [--dry-run]
"""
from __future__ import annotations

import os
import shutil
import sqlite3
import sys
from datetime import datetime, timezone

import config
import form5500_analysis as fa
import refetch_dol_financials as refetch
import scan_dol_filers as scan
from apply_2026_10_company_audit import fix_names as fix_company_names
from apply_2026_10_company_audit import fix_town_spellings
from apply_2026_10_page_audit import restore_verified_naics
from apply_2026_10_refresh import (align_open_year_identity, fix_address_from_own_return,
                                   fix_participant_pairs, fix_sponsor_names)
from apply_2026_10_sweep import import_missing_returns

import safe_console

safe_console.enable_utf8_stdout()

DB = config.DB_PATH


def main():
    dry_run = "--dry-run" in sys.argv
    if not dry_run:
        bak = DB + ".pre-2026-12-refresh.bak"
        if not os.path.exists(bak):
            with sqlite3.connect(DB) as c:
                c.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            shutil.copy2(DB, bak)
            print(f"backup -> {bak}")
    conn = sqlite3.connect(DB)
    conn.row_factory = sqlite3.Row

    print("=== 1. returns the database does not hold (2014-2025) ===")
    n_new = import_missing_returns(conn, dry_run)

    print("\n=== locating each row's return ===")
    located = refetch.locate_returns(conn)
    print(f"  {len(located)} rows located")

    print("\n=== 2. rows of companies not based in Massachusetts; cities ===")
    n_moved, n_removed = fix_address_from_own_return(conn, located, dry_run)
    located = {k: v for k, v in located.items()
               if scan.is_ma_based(v[1]["ein"], v[1]["pn"], v[0], v[1])}

    print("\n=== financials re-derived strictly ===")
    stats = refetch.rederive(conn, located, dry_run)

    print("\n=== participant counts from the same return as the dollars ===")
    n_pairs = fix_participant_pairs(conn, located, dry_run)

    print("\n=== 3. open-year identity; industry codes; names; towns ===")
    n_ident = align_open_year_identity(conn, located, dry_run)
    n_naics = restore_verified_naics(conn, dry_run)
    n_names = fix_company_names(conn, dry_run) + fix_sponsor_names(conn, dry_run)
    n_towns = fix_town_spellings(conn, dry_run)

    if not dry_run:
        now = datetime.now(timezone.utc).isoformat()
        conn.execute("UPDATE form5500_filings SET fetched=? WHERE fetched IS NULL OR fetched=''",
                      (now,))
        for k, v in (("last_import", now), ("refresh_2026_12_applied", now),
                     ("dol_release", config.DOL_RELEASE_DATE)):
            conn.execute("INSERT OR REPLACE INTO form5500_meta(key, value) VALUES (?, ?)", (k, v))
        conn.commit()
    conn.close()

    if not dry_run:
        print("\n=== 4. schedules, unreported securities, summaries ===")
        refetch.save_filtered_schedules(located)
        fa.nullify_unreported_employer_securities()
        fa.recompute_annual_summaries()
        # The app opens the database in WAL mode; fold the log into the main
        # file, which is what gets committed (the -wal file is gitignored).
        with sqlite3.connect(DB) as c:
            c.execute("PRAGMA wal_checkpoint(TRUNCATE)")

    print(f"\nimported {n_new}; non-MA rows removed {n_removed}; cities corrected {n_moved}; "
          f"financial rows changed {stats['changed']}; participant pairs fixed {n_pairs}; "
          f"open-year identity aligned {n_ident}; industry rows {n_naics}; names {n_names}; "
          f"towns {n_towns}" + (" (dry run, nothing written)" if dry_run else ""))


if __name__ == "__main__":
    main()
