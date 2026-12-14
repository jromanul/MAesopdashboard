#!/usr/bin/env python3
"""
December 2026 audit: an independent check of the December 2026 refresh
(apply_2026_12_refresh.py) against DOL's December 1, 2026 release, and the
fixes it called for. Reads the bulk files at run time (DOL_CACHE_DIR), so it
carries no copied figures. Idempotent; backs up the database first.

HOW IT WAS CHECKED
------------------
Nine auditors worked independently, each with its own reader of the raw DOL
files (not dol_bulk or scan_dol_filers), and their findings went to separate
reviewers who tried to refute them. The audit was stopped before every
finding had been through review; each one acted on here that no reviewer had
yet confirmed was checked by hand against the raw files or public sources.
What the auditors covered:
   - every return DOL received from August 2026 on, in all 52 Form 5500 and
     5500-SF files (form years 2013-2025, Latest and All), that is
     Massachusetts-addressed or filed under a tracked EIN: 11,803 returns, each
     accounted for;
   - form years 2025 and 2023-2024 rebuilt from scratch by several search
     angles (ESOP codes, the 5500-SF, ESOP-like plan names, employer
     securities without an ESOP code, out-of-state filers, year-to-year
     continuity): the rebuilt sets equal the database's plan-years except
     for the two 2025 returns of points 1 and 2;
   - all 1,554 rows, field by field, against the return each represents and
     its own schedules: 0 differences;
   - industry codes, names, towns and duplicates across all years; every
     dashboard page, the 2024 download, the Policy Tracker export and its
     handoff notes, the seed CSVs (a rebuilt database matches the committed
     one) and the schedule extracts; every claim in the refresh's notes; and
     public sources for the judgment calls.
Every earlier pass (the ten of October 2026, the December refresh and
refetch_dol_financials) was also re-run in --dry-run against the refreshed
database: none changes anything. On December 14, 2026 DOL still served the
December 1 files (same Last-Modified dates and sizes), so that release is
still the newest; config.DATA_AS_OF moves to December 14.

WHAT IT FOUND AND CHANGES
-------------------------
1. ABT GLOBAL, 2025 (added). Its 2025 ESOP return (2,827 participants, 2,007
   active, $59.4M, filed October 15, 2026) is mailed from the company's
   Rockville, MD office, so the address test dropped it without a word and
   the refresh called Abt unfiled. The owner's October 2026 review keeps Abt
   as a Cambridge company (apply_2026_10_owner_rules.py), and Abt's other 2025
   returns - the same EIN's welfare plan and its profit-sharing plan - are
   still mailed from 10 Fawcett St, Cambridge, as every earlier ESOP return
   was: the Gillette case. scan_dol_filers.MA_BASED_OVERRIDES now holds the
   decision for 2025, with Cambridge as the home city. Only the 2025 Filers
   page changes (2025 is the open year). FOR THE OWNER: Abt's 2018 news
   release on the Rockville office and several company profiles call
   Rockville its headquarters (the October review weighed that office); if
   the ruling should change, set the entry to False and Abt leaves the
   dataset from 2025.

2. BRAIT BUILDERS, 2025 (left out, now recorded). Its ESOP paid out $31.6M
   during 2024 and held no company stock at the end of that year; its 2025
   return renames plan 003 a profit-sharing plan, with no ESOP code, no
   company stock and no final-return mark. As with Haberman from 2018 and MIS
   Training Institute from 2016, that is an ordinary plan, not counted
   (scan_dol_filers.KNOWN_NOT_TRACKED). Boston Brace's 2025 return, which is
   counted, differs: it is the ESOP's own final return, still named an ESOP.

3. THE SCANNER NOW REPORTS WHAT IT LEAVES OUT. A plan tracked the year
   before whose new return fails the ESOP-code or Massachusetts-address test
   is listed as REVIEW (or EXCLUDED, with the reason, where a reviewed list
   decides it) instead of being skipped silently, which is how points 1 and 2
   were missed (scan_dol_filers.tracked_returns_left_out). It reads the
   plan's 5500-SF returns too, since a plan that moves to the short form can
   drop its code (Haberman's 2018 return is one), and follows a plan stored
   under a new EIN or plan number (form5500_analysis.plan_key, point 6).
   Re-run over every form year, it flags one more plan, MIS Training
   Institute's 2016 return: the renamed profit-sharing plan the owner's
   precedent already leaves out, now on KNOWN_NOT_TRACKED with Haberman's.
   No other form year has anything to review.

4. THE REFRESH'S NOTES, CORRECTED (apply_2026_12_refresh.py):
   - Continuity: 103 of the 122 plans active in 2024, not 102, had a 2025
     return in the database (RCM Services' is filed under its new EIN
     043402479), and only Atlantic Sintered has filed nothing; with Abt, 104.
   - Form year 2023 went from 120 to 121 active plans, not 121 to 122.
   - Boston Brace: the company was sold in January 2024 and the ESOP's stock
     left the plan that year; the return shows it paid out, not sold.

5. INDUSTRY CODES
   - East Boston Savings Bank 2022, Georgetown Savings Bank 2017-2018 and
     Central Co-operative Bank 2014, filed by the banks that acquired them
     (Rockland Trust, Salem Five), had taken the acquirer's 522110; their own
     returns report 522120, the code each bank carries in its other years.
     scan_dol_filers.PLAN_NAICS keys these by plan, since the acquirer's EIN
     files several banks' plans. Peoples Federal's 522110 is as filed.
   - The O'Connell Companies (2025): 551112 -> 236220, coded by its operating
     business, the general contractor Daniel O'Connell's Sons, as the other
     construction holding companies are (Management of Companies ->
     Construction on the 2025 Filers page).
   - Sage Analysis Group (2025): the padded 541600 -> 541611, the primary code
     of its federal (SAM) registration (same sector).

6. SMALLER FIXES, NO FIGURE CHANGES
   - dol_bulk.canonical_return breaks a tie between versions received the
     same day by ACK_ID, so the choice no longer depends on file order (five
     stored plan-years had such ties; each already holds the later version).
   - The Industry page's balance table breaks plan-count ties by name, as the
     sector chart beside it does (Finance & Insurance and Wholesale Trade both
     had 12 plans in 2024 and were listed in opposite orders).
   - The export's headline ksop_plans counts the active plans its block is
     labelled with (5 either way).
   - form5500_analysis.plan_key follows three plans renumbered or re-EINed in
     2025 (RCM Services, Northern Construction, Halloran Consulting) back to
     their 2024 key, so the Trends page's year-over-year split will not read
     them as one plan ending and another starting once 2025 closes.
   - scan_dol_filers.NEW_COMPANY_NAMES gives FE Holdings the name the company
     audit applies; ZOMBIE_PLAN_EINS's comment now says what the list does in
     earlier years; dol_bulk names the rejected-only returns that are counted.

FOR THE OWNER (reviewed, not changed)
   - Abt Global's headquarters (point 1).
   - "Active" in 2024 counts every plan reporting active participants, under
     the documented rule, including plans whose company was sold during or
     before the year and which were winding down: both L.S. Starrett ESOPs
     (terminated at the June 2024 take-private; their amended 2024 returns
     repeat the 2023 year-end counts), Boston Brace (company sold January 2024),
     Brait Builders and Brockway-Smith. Without the two Starrett plans and
     Boston Brace, 2024 would read 119 active plans and 27,585 participants
     rather than 122 and 28,426.
   - Six owner-verified industry codes are IRS codes ending in 0 rather than
     6-digit NAICS codes (Feinmann and Rick Roy Construction 236110, Lampin
     333510, Boston Brace and Dale Medical 339110, Green Tech Enterprises
     453990); each sector is right.
   - Starrett's original ESOP is stored as effective July 1, 1994, as its
     returns give it; Starrett's SEC filings call it the 1984 ESOP.

ALSO REVIEWED, NOTHING TO CHANGE
   - Turn Two Corporation's 2019 5500-SF, named an 'Employee Stock Ownership
     Fund': coded 2E only, four participants and flat assets; not an ESOP
     under the code rule.
   - 1A Auto stays out (Nashua, NH, owner's ruling), although its 401(k) files
     from Pepperell, MA.
   - Massachusetts plans holding company stock without an ESOP code: rollover
     start-up 401(k)s and public companies' savings plans; none is an ESOP.

STILL TO COME
   - 2024: Aerodyne Research and James Monroe Wire & Cable (fiscal years) have
     not filed. 2022: Hobbs Madison's and two other ESOPs' first plan years
     (AHA Consulting Engineers, Raycon) have no return at DOL, though their
     2023 returns open with balances.
   - 2025: 16 fiscal-year plans are due, with extensions, between January and
     September 2027; Atlantic Sintered has not filed.

Usage:
    DOL_CACHE_DIR=/path/to/zips python3 apply_2026_12_audit.py [--dry-run]
"""
from __future__ import annotations

import os
import shutil
import sqlite3
import sys
from datetime import datetime, timezone

import config
import dol_bulk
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


def show_reviewed_returns():
    """Print the two 2025 returns this audit decided, straight from the bulk files."""
    keys = {("934368162", "2"), ("43200597", "3")}
    returns = dol_bulk.returns_for_year(2025, extra_keys=keys)
    sched = dol_bulk.schedules_for_returns({k: returns[k] for k in keys if k in returns})
    for k in sorted(keys):
        if k not in returns:
            print(f"  {k}: no 2025 return in the bulk files")
            continue
        x = dol_bulk.canonical_return(2025, returns[k])
        money, src = dol_bulk.financials(sched.get(x["ack_id"], {}))
        print(f"  {x['sponsor_name']} EIN {x['ein_raw']} PN {x['pn_raw']}: {x['plan_name']}; "
              f"codes {x['codes'] or '-'}; {x['sponsor_city']}, {x['state']}; "
              f"received {x['date_received']}; {x['total_participants']} participants, "
              f"{x['active_participants']} active; assets {money.get('total_assets')}, "
              f"employer securities {money.get('employer_securities')} [{src}]; "
              f"counted: {scan.is_ma_based(k[0], k[1], 2025, x) and not scan.not_tracked_reason(k[0], k[1], 2025, x['plan_name'])}")


def apply_plan_naics(conn, dry_run: bool) -> int:
    """Industry codes of plans filed under another company's EIN
    (scan_dol_filers.PLAN_NAICS), which the EIN-keyed lists cannot hold."""
    n = 0
    for (ein, pn), naics in scan.PLAN_NAICS.items():
        sector = fa.NAICS_SECTORS.get(naics[:2], "")
        for r in conn.execute(
                "SELECT id, filing_year, sponsor_name, naics_code FROM form5500_filings "
                "WHERE ltrim(ein,'0')=? AND ltrim(plan_num,'0')=? "
                "AND (naics_code IS NOT ? OR industry_sector IS NOT ?)",
                (ein, pn, naics, sector)).fetchall():
            n += 1
            print(f"  {r['filing_year']} {r['sponsor_name']}: {r['naics_code']} -> {naics}")
            if not dry_run:
                conn.execute("UPDATE form5500_filings SET naics_code=?, industry_sector=? "
                             "WHERE id=?", (naics, sector, r["id"]))
    if not dry_run:
        conn.commit()
    return n


def main():
    dry_run = "--dry-run" in sys.argv
    if not dry_run:
        bak = DB + ".pre-2026-12-audit.bak"
        if not os.path.exists(bak):
            with sqlite3.connect(DB) as c:
                c.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            shutil.copy2(DB, bak)
            print(f"backup -> {bak}")

    print("=== the two 2025 returns decided here ===")
    show_reviewed_returns()

    conn = sqlite3.connect(DB)
    conn.row_factory = sqlite3.Row

    print("\n=== returns the database does not hold (2014-2025) ===")
    n_new = import_missing_returns(conn, dry_run)

    print("\n=== locating each row's return ===")
    located = refetch.locate_returns(conn)
    print(f"  {len(located)} rows located")

    print("\n=== rows of companies not based in Massachusetts; cities ===")
    n_moved, n_removed = fix_address_from_own_return(conn, located, dry_run)
    located = {k: v for k, v in located.items()
               if scan.is_ma_based(v[1]["ein"], v[1]["pn"], v[0], v[1])}

    print("\n=== financials re-derived strictly (ties now broken by ACK_ID) ===")
    stats = refetch.rederive(conn, located, dry_run)

    print("\n=== participant counts from the same return as the dollars ===")
    n_pairs = fix_participant_pairs(conn, located, dry_run)

    print("\n=== open-year identity; industry codes; names; towns ===")
    n_ident = align_open_year_identity(conn, located, dry_run)
    n_naics = restore_verified_naics(conn, dry_run) + apply_plan_naics(conn, dry_run)
    n_names = fix_company_names(conn, dry_run) + fix_sponsor_names(conn, dry_run)
    n_towns = fix_town_spellings(conn, dry_run)

    if not dry_run:
        now = datetime.now(timezone.utc).isoformat()
        conn.execute("UPDATE form5500_filings SET fetched=? WHERE fetched IS NULL OR fetched=''",
                      (now,))
        for k, v in (("last_import", now), ("audit_2026_12_applied", now),
                     ("dol_release", config.DOL_RELEASE_DATE)):
            conn.execute("INSERT OR REPLACE INTO form5500_meta(key, value) VALUES (?, ?)", (k, v))
        conn.commit()
    conn.close()

    if not dry_run:
        print("\n=== schedules, unreported securities, summaries ===")
        refetch.save_filtered_schedules(located)
        fa.nullify_unreported_employer_securities()
        fa.recompute_annual_summaries()
        with sqlite3.connect(DB) as c:
            c.execute("PRAGMA wal_checkpoint(TRUNCATE)")

    print(f"\nimported {n_new}; non-MA rows removed {n_removed}; cities corrected {n_moved}; "
          f"financial rows changed {stats['changed']}; participant pairs fixed {n_pairs}; "
          f"open-year identity aligned {n_ident}; industry rows {n_naics}; names {n_names}; "
          f"towns {n_towns}" + (" (dry run, nothing written)" if dry_run else ""))


if __name__ == "__main__":
    main()
