#!/usr/bin/env python3
"""
Scan DOL EFAST2 bulk data for a form year: find MA ESOP filers missing from our
database, verify stored fields against the authoritative source, and optionally
import new filers (used to keep the open form year current, e.g. 2025).

What it does per --year:
  1. Downloads F_5500, F_5500_SF, F_SCH_H and F_SCH_I for the year into
     DOL_CACHE_DIR (default /tmp/dol; --no-download reuses the cache).
  2. Filters to MA sponsors whose TYPE_PENSION_BNFT_CODE contains 2O, 2P or 2Q
     (ESOP / leveraged ESOP / S-corporation ESOP) — same rule as the dataset.
  3. Diffs against form5500_filings for that filing_year, bucketing:
       NEW (EIN never seen in DB) / RETURNING (EIN known from other years)
       / POSSIBLE_DUPE (another EIN already holds this plan for the year —
       the acquired plan filed under the acquirer's number, or a re-filing
       under a second plan number) / EXCLUDED (reviewed and deliberately not
       tracked; see EXCLUDED_EINS and KNOWN_NOT_TRACKED).
  4. Verifies every common row field by field against the return that row
     represents (dol_bulk.canonical_return) and that return's own schedule,
     joined by ACK_ID: participants, active participants, city, and the
     end-of-year financials.
  5. --import-new: backs up the DB and inserts the NEW/RETURNING rows (never
     the dupes or exclusions) with their financials, sponsor casing and curated
     industry inherited from the plan's earlier rows. The open form year never
     gets an annual-summary row (see recompute_annual_summaries).

Usage:
    python3 scan_dol_filers.py --year 2024
    python3 scan_dol_filers.py --year 2025 --import-new
    python3 scan_dol_filers.py --year 2025 --no-download --import-new
"""
from __future__ import annotations

import argparse
import csv
import os
import re
import shutil
import sqlite3
import ssl
import sys
import urllib.request
from datetime import datetime, timezone

import config
import dol_bulk
import form5500_analysis as fa

import safe_console

safe_console.enable_utf8_stdout()

DB_PATH = config.DB_PATH
CACHE_DIR = dol_bulk.CACHE_DIR
KINDS = ("F_5500", "F_5500_SF", "F_SCH_H", "F_SCH_I")
MONEY_FIELDS = dol_bulk.MONEY_FIELDS


# EINs whose ESOP-coded filings are deliberately NOT tracked, keyed by normalized
# (leading-zero-stripped) EIN. These are large publicly traded employers whose
# broad 401(k)/savings plan carries an ESOP code (2O/2P alongside 2J/2K). In most
# (Raytheon, UTC/RTX, State Street, Cabot, Crane NXT) the company-stock fund is
# formally designated an ESOP, for the dividend deduction or to deliver the
# match; GE's and Waters' show no ESOP component. Either way company stock is one
# investment option among many (typically 3-8% of assets), not the
# employee-ownership vehicle a tracked KSOP is, and the owner decided on
# 2026-10-28 that these savings plans are not counted (each would add tens of
# thousands of participants). The owner confirmed the exclusion on 2026-10-30,
# knowing that most of these plans designate their stock fund an ESOP. Listed
# here so a later `--import-new` run cannot silently re-add them. See
# FORM5500_METHODOLOGY.
EXCLUDED_EINS: dict[str, str] = {
    "42271897": "Cabot Corporation (NYSE: CBT) - 'CABOT 401(K) PLAN', 2O alongside 2J/2K",
    "43234558": "Waters Technologies (NYSE: WAT) - 'THE WATERS EMPLOYEE INVESTMENT PLAN'",
    "880706021": "Crane NXT, Co. (NYSE: CXT) - 'CRANE NXT, CO. SAVINGS AND INVESTMENT PLAN'",
    "42456637": "State Street Corporation (NYSE: STT) - 'SALARY SAVINGS PROGRAM', 2O alongside 2J/2K",
    "951778500": "Raytheon Company - 'RAYTHEON SAVINGS AND INVESTMENT PLAN', 2O alongside 2J/2K",
    "60570975": "RTX / United Technologies - 'EMPLOYEE SAVINGS PLAN', 2P alongside 2J/2K",
    "140689340": "General Electric (NYSE: GE) - 'GE RETIREMENT SAVINGS PLAN', 2O alongside 2J/2K",
}

# Individual plans reviewed and deliberately not tracked, keyed by normalized
# (EIN, plan number). Unlike EXCLUDED_EINS these sponsors may have other plans,
# or other years of the same plan, that ARE tracked, so the key is the plan and
# an optional set of years limits it further. Reviewed 2026-10-26 against the
# September 2026 DOL release; each was surfaced by a full 2014-2025 rescan.
# An entry may carry a third element, a plan-name substring: the exclusion then
# applies only to returns whose PLAN_NAME contains it, so a second plan filed
# under the same EIN and plan number is not excluded with it.
KNOWN_NOT_TRACKED: dict[tuple[str, str], tuple] = {
    # Not ESOPs, whatever the code says.
    ("352223136", "1"): (None, "Ranella Hirsch MD PC 401(k): two-person 401(k); 2Q with no ESOP code"),
    ("42765092", "1"): (None, "Berman Donovan Stern & Wood, LLP profit-sharing plan: a partnership "
                              "has no stock for an ESOP to hold; 2P is a coding error"),
    ("42193872", "3"): (None, "Nypro Inc. Defined Contribution Plan: not an ESOP - no employer "
                              "securities on any return; 2P appears on the 2014 return only"),
    ("41782600", "2"): (None, "Rockland Trust 'EE Savings PS and Stock Ownership Plan': a 401(k) "
                              "savings plan with no ESOP code at a public bank (surfaces only in "
                              "the name-based coverage check)"),
    ("42079638", "1"): ({2018, 2019, 2020, 2021, 2022, 2023, 2024, 2025},
                        "Haberman Insurance: the 401(k) and ESOP was renamed '401(K) PROFIT SHARING' "
                        "and sold its company stock during 2017 (counted for 2017); from 2018 it is "
                        "an ordinary 401(k)"),
    ("471084653", "2"): ({2016, 2017},
                         "MIS Training Institute: the ESOP repaid its loan and was renamed a "
                         "profit-sharing plan during 2015 (counted for 2015); its 2016 return and "
                         "2017 final return are on the 5500-SF, which a plan holding company stock "
                         "cannot file, coded 2E with no ESOP code. An ordinary plan from 2016"),
    # Bank ESOPs at publicly traded or acquired banks are counted like every
    # other ESOP (owner's decision, 2026-10-28): Wellesley Bank, Peoples Federal
    # and Chicopee's 2017 final return, once excluded here as "investor-owned",
    # are tracked.
    # The same plan filed under a second EIN or plan number in a transition
    # year. The copy already tracked carries identical figures.
    ("41366970", "7"): ({2021}, "The Gillette Company: original 2021 return under the old EIN; the "
                                "plan year is tracked from its amended re-filing under EIN 813268325"),
    ("42401206", "2"): ({2020}, "Northern Tree Holdco: duplicate of the EIN 851665706 return"),
    ("884313116", "2"): ({2022}, "Feinmann, Inc.: duplicate of the EIN 043104386 return"),
    ("42606179", "2"): ({2022}, "Erland Construction, Inc.: duplicate of the EIN 043579044 return"),
    ("861384153", "2"): ({2020}, "CourtSmart Digital Systems: duplicate of the EIN 043358086 return"),
    ("43067724", "3"): ({2024, 2025}, "Cambridge Bancorp ESOP filed under Eastern Bank's EIN and "
                                      "plan number after the acquisition; Cambridge's own EIN "
                                      "042777442 return is tracked. Scoped by plan name: Eastern's "
                                      "own ESOP files under the same number and IS tracked",
                        "CAMBRIDGE BANCORP"),
    ("43298009", "3"): ({2024}, "Northern Construction Holding: administrative re-filing of the "
                                "PN 002 return already tracked"),
    ("332432954", "1"): ({2024}, "Green Tech Enterprises: superseded original; corrected re-filing "
                                 "is tracked as PN 002"),
    ("43395834", "2"): ({2025}, "Avidia Bank ESOP: its 2025 return was first filed under the 401(k)'s "
                                "plan number 002 and rejected, then re-filed as plan 004, which is "
                                "tracked. Scoped by plan name: the 401(k) files under 002 every year",
                        "EMPLOYEE STOCK OWNERSHIP"),
    # Reviewed December 2026 against DOL's December 1, 2026 release.
    ("43200597", "3"): ({2025}, "Brait Builders: the ESOP paid out $31.6M during 2024 and held no "
                                "company stock at the end of that year; its 2025 return renames plan "
                                "003 a profit-sharing plan, coded 3I2I2E with no ESOP code and no "
                                "company stock, and is not a final return. An ordinary plan from 2025, "
                                "as Haberman's from 2018 and MIS Training Institute's from 2016"),
}

# ESOP plan-years whose return carries no ESOP code (2O/2P/2Q), reviewed one by
# one. The code test would otherwise skip them. Keyed by (EIN, plan number):
# (years, filed on the 5500-SF?, reason). The 5500-SF cannot carry an ESOP
# code, so an ESOP that files it is invisible to the code test.
ESOP_WITHOUT_CODE: dict[tuple[str, str], tuple] = {
    ("412126830", "2"): ({2014, 2015, 2016, 2017, 2018, 2019}, True,
                         "BBN Technologies ESOP: the residual plan of BBN's ESOP after Raytheon's "
                         "2009 acquisition, coded 2E3H; its 2019 final return is on the 2018 5500-SF"),
    ("43221989", "2"): ({2015}, False, "RCM Services ESOP: its 2015 return is coded 2E only"),
    ("42318619", "2"): ({2017}, False, "TRO ESOP: its 2017 return is coded 2E only"),
    ("843556185", "2"): ({2023}, False, "Needham Bank ESOP: its 2023 return carries only 2I; "
                                        "2I2P3I from 2024"),
    ("43490470", "2"): ({2019}, True,
                        "New England Discount Retailers ESOP: its first return (plan year from "
                        "September 30, 2019) was filed on the 5500-SF, coded 2E"),
    ("364375169", "3"): ({2014}, True,
                         "Picis's ESOP (Medical Systems Management, Inc. ESOP; Wakefield): its "
                         "final return, for January-April 2014, was filed on the 2013 5500-SF"),
    ("471084653", "2"): ({2015}, False,
                         "MIS Training Institute ESOP: the plan held company stock into 2015, "
                         "repaid its ESOP loan, and was renamed a profit-sharing plan (coded 2E)"),
    ("43175021", "2"): ({2025}, False,
                        "Boston Brace International ESOP: the company was sold in January 2024 "
                        "and the plan's company stock left it that year ($7.4M paid out); its "
                        "final return, for 2025 (0 participants, the last $2.1M distributed), "
                        "is coded 2I2E only; its 2014-2024 returns carry 2O or 2P with 2Q"),
}


def is_reviewed_esop(ein: str, pn: str, year: int) -> bool:
    hit = ESOP_WITHOUT_CODE.get((ein, pn))
    return bool(hit and year in hit[0])


# Plans confirmed to be a different plan from the one already tracked under the
# same EIN, so a return is not held back as a possible duplicate merely because
# its EIN files another tracked plan that year. Keyed by (EIN, plan number).
DISTINCT_PLANS: dict[tuple[str, str], str] = {
    ("41782600", "1"): "Peoples Federal Savings Bank ESOP, filed by Rockland Trust after the 2015 "
                       "acquisition; Rockland's plan 004 is the Central Co-operative Bank ESOP",
    ("43130808", "4"): "Meetinghouse Bank ESOP, filed by East Boston Savings Bank after the 2017 "
                       "acquisition; EBSB's own ESOP is plan 003",
    ("41858810", "4"): "United Bank's own ESOP (effective 2005); plan 003 under the same EIN is the "
                       "New England Bank ESOP it acquired in 2012",
    # Companies with two ESOPs of their own, each counted.
    ("41866480", "2"): "The L.S. Starrett Company ESOP; plan 004 is its separate 2013 ESOP",
    ("41866480", "4"): "The L.S. Starrett Company 2013 ESOP (filed under EIN 463044208 in 2015-2021)",
    ("463044208", "4"): "The L.S. Starrett Company 2013 ESOP, filed under this EIN in 2015-2021",
    ("42631963", "3"): "New England Biolabs non-voting stock ownership plan; plan 005 is the voting plan",
    ("42631963", "5"): "New England Biolabs voting stock ownership plan; plan 003 is the non-voting plan",
}

# Plan-years whose stored participant counts deliberately differ from the
# return. Empty since the dataset moved to the year-end total (line 6f): the
# three entries it held (Shawmut Group 2017, Forge Group 2022, Sullivan
# Investment 2023) substituted a year-end count for a start-of-year line 5 that
# predated the plan's population, and line 6f now gives those counts directly.
PARTICIPANT_OVERRIDES: dict[tuple[int, str, str], dict] = {}

# Companies new to the dataset have no prior row to inherit casing from, and
# .title() mangles initialisms ("FE" -> "Fe") and camel-cased brands. Keyed by
# EIN, or by (EIN, plan number) where one EIN files more than one company's plan.
NEW_COMPANY_NAMES: dict = {
    ("41782600", "1"): ("Peoples Federal Savings Bank", "Brighton"),  # filed by Rockland Trust
    ("364375169", "3"): ("Picis, Inc. (Optum Clinical Solutions)", "Wakefield"),
    ("41858810", "4"): ("United Bank (United Financial Bancorp)", "West Springfield"),
    ("208447891", "5"): ("LSB Corporation (RiverBank)", "North Andover"),  # filed by People's United
    ("113431358", "5"): ("Essex County Gas Company (National Grid)", "Amesbury"),  # filed by KeySpan
    ("41663150", "20"): ("Essex County Gas Company (National Grid)", "Amesbury"),
    "43444078": ("BostonBean Coffee Company, Inc.", "Woburn"),
    "364615460": ("Helical Drilling, Inc.", "Braintree"),
    "200508239": ("Wildlife Acoustics, Inc.", "Maynard"),
    "921304786": ("FE Holdings, Inc. (InTransit Container)", "Mansfield"),  # as SPONSOR_NAMES
    "931156047": ("Atlantic Holdings, Inc. (Atlantic Sintered)", "Wrentham"),
    # New to the dataset in the December 2026 refresh (DOL release of December 1, 2026).
    "20559687": ("Hobbs Madison, Inc.", "Harvard"),
    "41978230": ("Winchester Savings Bank", "Winchester"),
    "42669288": ("The O'Connell Companies, Inc.", "Holyoke"),
    "330967890": ("SVN International", "Brookline"),
    "813169080": ("Sage Analysis Group, Inc.", "Boston"),
}

# A city as one return spells it (a typo or an abbreviation), and the spelling
# the same sponsor uses on its other returns. Applied on import and accepted by
# verification; map_utils aliases them too.
CITY_SPELLINGS: dict[str, str] = {
    "RANDDOLPH": "Randolph",               # Econocorp 2022
    "SO. LANCASTER": "South Lancaster",    # James Monroe Corp. 2020-2023
    "W. SPRINGFIELD": "West Springfield",  # New England Bank 2014
    "WODBURN": "Woburn",                   # Atlantic Plywood, plan-year-2019 final return
    # Short forms of town names: the municipality's official name, so a company
    # reads the same in every year (Marlboro and Marlborough had both appeared).
    "MARLBORO": "Marlborough",
    "MIDDLEBORO": "Middleborough",
    "SOUTHBORO": "Southborough",
    "WESTBORO": "Westborough",
    "NORTHBORO": "Northborough",
    "FOXBORO": "Foxborough",
    "BOXBORO": "Boxborough",
}

# Industry codes, one per company for every year (industry is a company
# attribute; a code that changed from one return to the next was noise, not a
# change of business). Keyed by EIN; the sector follows the code.
#
# OWNER_VERIFIED_NAICS: the owner's May 31, 2026 review of every company active
# in 2024, each checked against its website (commit 2d5ab22). The twelve the
# owner left as padded codes (a 3- or 4-digit group with zeros appended, such
# as Sullivan Tire's 441300 or Physical Sciences' 541700) carry the specific
# 6-digit code in the same sector, reviewed and confirmed October 2026.
OWNER_VERIFIED_NAICS: dict[str, str] = {
    "934368162": "541910",  # Abt Global, Inc. (Abt Associates)
    "43024663": "541990",   # Acentech Incorporated
    "43130168": "541330",   # AHA Consulting Engineers, Inc.
    "113672395": "334310",  # Artel Video Systems Corporation
    "332601261": "551112",  # ASC Management Holdings, Inc.
    "364488912": "333248",  # Ashworth International, Inc.
    "42501424": "561621",   # B&B Engineering Corporation
    "43497377": "522120",   # BankProv
    "260743647": "561730",  # Barrett Tree Service East, Inc.
    "43026692": "238990",   # Baxter
    "43521482": "339999",   # Blue Q
    "43175021": "339110",   # Boston Brace International, Inc.
    "41110170": "423720",   # Bourneuf Corporation
    "43200597": "236220",   # Brait Builders Corporation
    "43402944": "522110",   # Brookline Bancorp, Inc.
    "42831820": "339992",   # Burkart
    "42777442": "522110",   # Cambridge Bancorp
    "825377573": "459991",  # Canna Provisions, Inc.
    "43005476": "481111",   # Cape Air / Nantucket Airlines (Hyannis Air Service)
    "42272126": "444110",   # Cape Cod Lumber Co., Inc.
    "43401502": "561311",   # Carney, Sandoe & Associates
    "42514329": "332812",   # Central Coating Technologies, Inc.
    "42803764": "541511",   # Charles River Analytics, Inc.
    "473752261": "531390",  # CHMWarnick, Inc.
    "41983105": "522120",   # Colonial Federal Savings Bank
    "43152864": "238290",   # Colonial Systems, Inc.
    "42279997": "334310",   # Comrex Corporation
    "42482120": "444110",   # Concord Lumber Corp.
    "270396940": "236220",  # Consigli Building Group, Inc.
    "43358086": "513210",   # CourtSmart Digital Systems
    "471008886": "561320",  # Creative Financial Staffing, Inc.
    "42300185": "339110",   # Dale Medical Products
    "844259761": "334310",  # David Clark Holdings, Inc.
    "43577380": "541990",   # Daymark Energy Advisors, Inc.
    "43177356": "541310",   # Dietz & Company Architects, Inc.
    "43257145": "561720",   # Donnelly Service Group, Inc.
    "43067724": "522110",   # Eastern Bank
    "42624147": "423610",   # Electro-Term, Inc.
    "42489159": "238210",   # Elm Electrical, Inc.
    "42993095": "541620",   # Environmental Health & Engineering, Inc.
    "743073286": "522120",  # Envision Bank
    "41294820": "522120",   # Everett Co-Operative Bank
    "42274728": "524210",   # Feingold & Feingold Insurance Agency Inc.
    "43104386": "236110",   # Feinmann, Inc.
    "42373147": "423990",   # Fitzgerald Tile
    "42086300": "238220",   # Fraser Engineering Company
    "43041248": "238110",   # G&C Concrete Construction
    "42917465": "541330",   # Gemini Industries Inc.
    "813268325": "332215",  # The Gillette Company
    "43495686": "423440",   # Gillette Restaurant Equipment, Inc.
    "770370729": "445310",  # Global Beer Network, Inc.
    "42301242": "541310",   # Goody, Clancy & Associates
    "42175284": "541330",   # Green International Affiliates, Inc.
    "332432954": "453990",  # Green Tech Enterprises Inc.
    "43408953": "541690",   # Halloran Consulting Group, Inc.
    "41123040": "522130",   # HarborOne Bank
    "42925204": "312120",   # Harpoon Brewery
    "42137249": "423910",   # Imtra Corporation
    "42550058": "441110",   # International Cars
    "43061714": "561312",   # Isaacson Miller, Inc.
    "42348065": "334516",   # Janis Research
    "41866480": "333515",   # The L.S. Starrett Company
    "42774191": "333510",   # Lampin Corporation
    "43340225": "541310",   # LDA Architecture & Interiors
    "43071690": "541330",   # Meridian Associates, Inc.
    "42941854": "523930",   # Middleton & Company, Inc.
    "843556185": "522110",  # Needham Bank
    "42837729": "423610",   # Nelco Products, Inc.
    "43347358": "541511",   # Nevo Technologies, Inc.
    "42389826": "423830",   # New England Controls, Inc.
    "43490470": "445120",   # New England Discount Retailers, Inc.
    "43553283": "541910",   # NMR Group
    "43298009": "237310",   # Northern Construction Holding, Inc.
    "851665706": "561730",  # Northern Tree Service, Inc.
    "42587894": "238220",   # Notch
    "43223296": "423420",   # OEM Connect, Ltd.
    "204270900": "541519",  # Paragus Strategic IT
    "42517090": "541715",   # Physical Sciences Inc.
    "42887710": "541310",   # Prellwitz/Chilinski Associates, Inc.
    "42760904": "333415",   # Process Cooling Systems, Inc.
    "42637381": "335929",   # Quirk Wire Co., Inc.
    "208818800": "238110",  # Raycon Construction
    "43221989": "561720",   # RCM Services, Inc.
    "42804642": "327910",   # Rex Cut Products, Inc.
    "43130236": "236220",   # The Richmond Group, Inc.
    "920450207": "236110",  # Rick Roy Construction
    "42444641": "524210",   # Sallop Insurance
    "41810570": "325510",   # Savogran Company
    "43053085": "541715",   # Scientific Systems Company, Inc.
    "651174540": "333914",  # Seal-Ryt Corp.
    "43027262": "339950",   # Sign Design, Inc.
    "41203530": "423320",   # Spaulding Brick
    "43258366": "541330",   # SPEC Process Engineering & Construction, Inc.
    "42718570": "541715",   # Spectral Sciences, Inc.
    "42741165": "237310",   # SPS New England, Inc.
    "204734036": "327991",  # Stonetek Imports, Inc.
    "42682840": "441340",   # Sullivan Investment Co., Inc. (Sullivan Tire)
    "42943867": "332721",   # Swissturn/USA, Inc.
    "42745179": "541310",   # Symmes Maini & McKee Associates, Inc.
    "43169205": "541330",   # Tata & Howard, Inc.
    "42324804": "332813",   # Tech-Etch, Inc.
    "475615911": "459991",  # Theory Wellness, Inc.
    "42821431": "541330",   # Tighe & Bond, Inc.
    "42630303": "238160",   # Titan Roofing
    "43484613": "237130",   # Tri-Wire Engineering Solutions, Inc.
    "824155907": "238220",  # USI
    "832236376": "459991",  # The Vault
    "42942412": "423720",   # Washburn-Garfield Corporation
    "731627673": "522120",  # Western New England Bancorp, Inc.
    "201998367": "541330",  # Weston & Sampson, Inc.
    "42044378": "327991",   # Williams Stone Co., Inc.
    "208135911": "236220",  # Windover Construction, Inc.
    "42188202": "332618",   # Wirefab, Inc.
    "43531186": "424490",   # Woodland Partners, Inc.
    "42895731": "332119",   # Worcester Manufacturing, Inc.
    "43038026": "337212",   # Wright Architectural Millwork Corporation
}

# REVIEWED_NAICS: the October 2026 review of the companies outside the owner's
# review (most stopped filing before 2024), each checked against company
# sources and confirmed by a second reviewer. Padded codes (339900, 541600, ...)
# became the specific 6-digit code; bank codes were left as filed.
REVIEWED_NAICS: dict[str, str] = {
    "42347643": "541910",   # Abt Associates Inc.
    "42224182": "334519",   # Adcole Corporation
    "42471226": "541715",   # Aerodyne Research, Inc.
    "43035339": "541910",   # Applied Marketing Science, Inc.
    "332588017": "423210",  # At Work Collaborative, Inc.
    "42717456": "423710",   # Atlantic Fasteners
    "931156047": "332117",  # Atlantic Holdings, Inc. (Atlantic Sintered)
    "42547913": "423310",   # Atlantic Plywood Corporation
    "42772059": "325998",   # Barclay Water Treatment Co., Inc.
    "412126830": "541715",  # BBN Technologies
    "43444078": "445298",   # BostonBean Coffee Company, Inc.
    "41123740": "423310",   # Brockway-Smith Company
    "42041968": "334519",   # Brookfield Engineering Laboratories, Inc.
    "42793755": "541620",   # The Cadmus Group
    "822323992": "541620",  # The Cadmus Holding Company, Inc.
    "521405842": "541330",  # Centra Technology, Inc.
    "42041237": "513130",   # Channing Bete Company, Inc.
    "461793579": "541511",  # Charles River Analytics, Inc.
    "42259905": "449122",   # Country Curtains
    "42264013": "424690",   # D.N. Lukens, Inc.
    "42460805": "326112",   # Danafilms, Inc.
    "42932946": "327910",   # Darmann Abrasive Products, Inc.
    "42557451": "334310",   # David Clark Company Incorporated
    "43247749": "334511",   # Diamond Antenna and Microwave Corporation
    "42323460": "333993",   # Econocorp, Inc.
    "61518492": "236220",   # Enfield Enterprises Inc.
    "43050515": "541620",   # Environmental Compliance Services, Inc.
    "43579044": "236220",   # Erland Construction
    "43297570": "423420",   # Expert Laser Services, Inc.
    "42513930": "236210",   # F. H. Chase Inc.
    "41309690": "523991",   # Fiduciary Trust Company
    "41366970": "332215",   # The Gillette Company
    "42079638": "524210",   # Haberman Insurance Group, Inc.
    "364615460": "238910",  # Helical Drilling, Inc.
    "43537120": "541715",   # Infoscitex Corporation
    "43520315": "611430",   # Interaction Associates, Inc.
    "42597651": "513120",   # International Data Group, Inc.
    "42969998": "488510",   # Intral Corporation
    "42472856": "335929",   # James Monroe Corp.
    "42273500": "722310",   # L. P. M. Holding Company, Inc
    "463044208": "333515",  # The L.S. Starrett Company
    "42556035": "459110",   # Landry's Bicycles
    "42745661": "512191",   # Lessard Taylor Communications Inc
    "41549430": "335132",   # Litecontrol Corporation
    "455266171": "335132",  # Litecontrol Corporation
    "43130634": "333310",   # Market Forge Industries, Inc.
    "471084653": "611430",  # MIS Training Institute Holdings, Inc.
    "42298684": "541380",   # The MMR Group, Inc.
    "42746512": "541810",   # Mullen Advertising, Inc.
    "42631963": "325414",   # New England Biolabs, Inc.
    "10367721": "311230",   # New England Natural Bakers, Inc.
    "41682990": "325998",   # Nye Lubricants, Inc.
    # December 2026, new sponsors: O'Connell files the holding company's 551112;
    # coded, as the other construction holding companies are, by its operating
    # business, the general contractor Daniel O'Connell's Sons (Holyoke). Sage
    # files the padded 541600; 541611 is the primary code of its federal (SAM)
    # registration.
    "42669288": "236220",   # The O'Connell Companies, Inc.
    "813169080": "541611",  # Sage Analysis Group, Inc.
    "42699206": "424130",   # Packaging Consultants, Inc.
    "42170946": "339930",   # Paul K. Guillow, Inc.
    "364375169": "513210",  # Picis, Inc. (Optum Clinical Solutions)
    "42278461": "335313",   # Russelectric, Inc.
    "261697053": "334111",  # SCC and Integrated IT Holding Corp.
    "42759985": "236220",   # Shawmut Design and Construction
    "813645861": "236220",  # Shawmut Group
    "455603992": "541820",  # Shift Communications, Inc.
    "311060347": "541330",  # Stevenson & Associates
    "42372206": "325199",   # Strem Chemicals Inc.
    "43316408": "541690",   # Synapse Energy Economics, Inc.
    "43533865": "424910",   # Valley Green, Inc.
    "203724403": "541330",  # Vertex
    "42453227": "541715",   # Visidyne, Incorporated
    "42880295": "322220",   # Web Industries, Inc.
}

VERIFIED_NAICS_FROM = 2014
VERIFIED_NAICS: dict[str, str] = {**REVIEWED_NAICS, **OWNER_VERIFIED_NAICS}

# Industry codes of plans filed under another company's EIN (an acquirer that
# wound the plan down), keyed by (EIN, plan number), since the EIN-keyed lists
# above would give the plan its filer's code. Each is the code the plan's own
# returns report, which is also the bank's code in its earlier years. Reviewed
# December 2026: these rows had taken the acquirer's 522110.
PLAN_NAICS: dict[tuple[str, str], str] = {
    ("41782600", "3"): "522120",  # East Boston Savings Bank, filed by Rockland Trust 2021-2022
    ("41782600", "4"): "522120",  # Central Co-operative Bank, filed by Rockland Trust 2014
    ("41802790", "4"): "522120",  # Georgetown Savings Bank, filed by Salem Five 2017-2018
}

# Plans whose return address is not where the covered company is based. Only
# Massachusetts-based ESOPs are counted (owner's decision, 2026-10-28), and
# "based" means the headquarters of the employer the plan covers - normally,
# but not always, the address on its Form 5500. Keyed by (EIN, plan number):
# (years or None, Massachusetts-based?, (home city, ZIP) or None, reason). A True entry
# counts a Massachusetts company whose parent or administrator files from
# another state; a False entry leaves out a company based elsewhere whose
# return carries a Massachusetts address (an acquirer's, lawyer's or
# administrator's). Each entry was researched and independently reviewed.
MA_BASED_OVERRIDES: dict[tuple[str, str], tuple] = {
    # Massachusetts companies whose ESOP returns are filed from another state.
    ("41366970", "7"): (None, True, ("Boston", "02127"),
                        "The Gillette Company: 2016-2021 returns are mailed from Procter & Gamble's "
                        "Cincinnati benefits office; Gillette stayed at 1 Gillette Park, Boston, "
                        "where the same EIN's other plan files"),
    ("41549430", "3"): (None, True, ("Plympton", "02367"),
                        "Litecontrol Corporation, a Plympton lighting maker bought by Hubbell in "
                        "2014; its 2014 return is mailed c/o Hubbell, Shelton, CT"),
    ("455266171", "3"): (None, True, ("Plympton", "02367"),
                         "Litecontrol's ESOP, final 2015 return filed by Hubbell's Newco Lighting "
                         "from Shelton, CT"),
    ("43050515", "2"): (None, True, ("Agawam", "01001"),
                        "Environmental Compliance Services (Agawam): ESOP wound down in 2017-2018 by "
                        "ECS Holdco from West Hartford, CT after the company's sale"),
    ("41858810", "4"): ({2014}, True, ("West Springfield", "01089"),
                        "United Bank's own ESOP: the bank was in West Springfield until its April "
                        "2014 merger with Rockville Financial; the return is filed from Glastonbury, CT"),
    ("61213065", "19"): (None, True, ("Belmont", "02478"),
                         "Belmont Savings Bank's ESOP, wound down 2018-2020 by People's United "
                         "(Bridgeport, CT) after it acquired BSB Bancorp"),
    ("208447891", "5"): (None, True, ("North Andover", "01845"),
                         "LSB Corporation / RiverBank's ESOP, final 2014 return filed by People's "
                         "United from Bridgeport, CT"),
    ("113431358", "5"): (None, True, ("Amesbury", "01913"),
                         "Essex County Gas Company's legacy ESOP (Amesbury), filed by its parent "
                         "KeySpan from New York"),
    ("41663150", "20"): (None, True, ("Amesbury", "01913"),
                         "the same Essex County Gas Company ESOP, filed by National Grid USA "
                         "Service Company from 2018"),
    ("934368162", "2"): ({2025}, True, ("Cambridge", "021381192"),
                         "Abt Global (Abt Associates): its 2025 ESOP return is mailed from the "
                         "Rockville, MD office, but the owner's October 2026 review found the "
                         "company headquartered in Cambridge, and the same EIN's welfare plan and "
                         "Abt's profit-sharing plan filed their 2025 returns from 10 Fawcett St, "
                         "Cambridge; every earlier ESOP return was mailed from there too"),
    # Massachusetts banks whose ESOP was wound down by a Massachusetts acquirer
    # filing from its own city. They are counted either way; the row carries
    # the bank's home city (from its own last return) as the entries above do,
    # so a bank does not appear in its acquirer's town.
    ("43312097", "9"): ({2014, 2015}, True, ("Springfield", "01103"),
                        "Hampden Bank (19 Harrison Ave, Springfield): ESOP filed by Berkshire Bank "
                        "from Pittsfield after the 2015 acquisition"),
    ("41466100", "3"): ({2019, 2020}, True, ("Hyde Park", "02136"),
                        "Blue Hills Bank: ESOP wound down by Rockland Trust after the 2019 acquisition"),
    ("41174490", "3"): ({2017}, True, ("Chicopee", "01014"),
                        "Chicopee Savings Bank: final return filed by Westfield Bank after the 2016 merger"),
    ("743073286", "3"): ({2022, 2023, 2024}, True, ("Quincy", "02169"),
                         "Envision Bank (Randolph Bancorp): ESOP wound down by Hometown Financial "
                         "from Easthampton after the 2022 acquisition"),
    ("41782600", "3"): ({2021, 2022}, True, ("Peabody", "01960"),
                        "East Boston Savings Bank (Meridian Bancorp, Peabody): ESOP wound down by "
                        "Rockland Trust after the 2021 acquisition"),
    ("43130808", "4"): ({2017, 2018}, True, ("Dorchester", "02124"),
                        "Meetinghouse Bank (Dorchester): ESOP wound down by East Boston Savings Bank "
                        "from Peabody after the 2017 acquisition"),
    ("41802790", "4"): ({2017, 2018}, True, ("Georgetown", "01833"),
                        "Georgetown Savings Bank: ESOP wound down by Salem Five after the 2017 merger"),
    ("41782600", "1"): ({2014, 2015}, True, ("Brighton", "02135"),
                        "Peoples Federal Savings Bank (435 Market St, Brighton, per its own 2013 "
                        "return): ESOP filed by Rockland Trust after the 2015 acquisition"),
    ("41782600", "4"): ({2014}, True, ("Somerville", "02144"),
                        "Central Co-operative Bank (Central Bancorp, 399 Highland Ave, Somerville): "
                        "ESOP wound down by Rockland Trust after the 2012 acquisition"),
    ("42777442", "3"): ({2024, 2025}, True, ("Cambridge", "021383842"),
                        "Cambridge Bancorp (Cambridge Trust, 1336 Massachusetts Ave): ESOP filed by "
                        "Eastern Bank from Boston after the 2024 acquisition"),
    ("611570944", "2"): ({2019}, True, ("Cohasset", "02025"),
                         "Pilgrim Bank (Cohasset): final return filed by Hometown Financial from "
                         "Easthampton after the 2019 acquisition"),
    # Companies based elsewhere whose returns carry a Massachusetts address.
    ("461710155", "3"): (None, False, None,
                         "Coastway Community Bank was based in Warwick, RI; HarborOne wound its "
                         "ESOP down from Brockton in 2018-2019"),
    ("41858810", "3"): ({2014}, False, None,
                        "New England Bank's ESOP: New England Bancshares was an Enfield, CT bank; "
                        "United Bank wound the plan down from West Springfield"),
    ("20452307", "2"): (None, False, None,
                        "Dynamic Air Corporation is in West Kennebunk, ME; its 2020 and 2023 "
                        "returns use a Boston mail-forwarding box"),
    ("880825163", "3"): (None, False, None,
                         "Forge Group, Inc. is a Maryland/DC insurance holding company (Chevy "
                         "Chase / Bethesda); its returns use a Worcester P.O. box"),
    ("842403043", "3"): (None, False, None,
                         "Manganaro North America is run from Beltsville, MD (its executives, back "
                         "office and the same EIN's 401(k) all file from there); the ESOP's Woburn "
                         "address is its Manganaro Northeast subsidiary's office"),
    ("43312097", "5"): (None, False, None,
                        "Beacon Federal's ESOP: an East Syracuse, NY bank's plan, wound down by "
                        "Berkshire Bank from Pittsfield after the 2012 acquisition"),
    ("50309452", "2"): (None, False, None,
                        "Gripnail Corporation is in East Providence, RI; its returns use a Taunton "
                        "address only during the 2019-2022 wind-down"),
}


def is_ksop_codes(codes: str) -> bool:
    """A KSOP is an ESOP with a 401(k) feature: code 2J alongside the ESOP code.
    (2K, a 401(m) match or after-tax arrangement, often accompanies it but is
    not part of the test: Strem Chemicals' and Haberman's 401(k)-and-ESOP plans
    carry 2J without it.)"""
    return "2J" in (codes or "").upper()


def city_spelling(city: str) -> str:
    c = (city or "").strip()
    return CITY_SPELLINGS.get(c.upper(), c)


dol_bulk.EXTRA_PLAN_KEYS.update(k for k, v in MA_BASED_OVERRIDES.items() if v[1])
dol_bulk.SF_PLAN_KEYS.update(k for k, v in ESOP_WITHOUT_CODE.items() if v[1])
dol_bulk.EXTRA_PLAN_KEYS.update(ESOP_WITHOUT_CODE)  # read although their codes fail the test


def _ma_override(ein: str, pn: str, year: int):
    hit = MA_BASED_OVERRIDES.get((ein, pn))
    return hit if hit and (hit[0] is None or year in hit[0]) else None


def is_ma_based(ein: str, pn: str, year: int, rec: dict) -> bool:
    """Is this plan-year's covered company based in Massachusetts? The return's
    mailing address decides (dol_bulk.is_ma_address) unless MA_BASED_OVERRIDES
    holds a reviewed answer for the plan and year."""
    hit = _ma_override(ein, pn, year)
    if hit:
        return hit[1]
    return dol_bulk.is_ma_address(rec["state"], rec["sponsor_zip"])


def not_tracked_reason(ein: str, pn: str, year: int, plan_name: str = "") -> str | None:
    if ein in EXCLUDED_EINS:
        return EXCLUDED_EINS[ein]
    hit = KNOWN_NOT_TRACKED.get((ein, pn))
    if not hit or (hit[0] is not None and year not in hit[0]):
        return None
    if len(hit) > 2 and hit[2].upper() not in (plan_name or "").upper():
        return None
    return hit[1]


def drop_name_scoped_exclusions(year: int, returns: dict) -> dict:
    """Remove the individual returns a plan-name-scoped exclusion covers, so the
    canonical return for that EIN and plan number is chosen from the rest."""
    out = {}
    for key, lst in returns.items():
        hit = KNOWN_NOT_TRACKED.get(key)
        if hit and len(hit) > 2 and (hit[0] is None or year in hit[0]):
            lst = [x for x in lst if hit[2].upper() not in x["plan_name"].upper()]
        if lst:
            out[key] = lst
    return out


def norm_key(ein, pn) -> tuple[str, str]:
    return dol_bulk.norm_ein(ein), dol_bulk.norm_pn(pn)


def norm_name(s) -> str:
    s = re.sub(r"[^a-z0-9 ]", " ", str(s or "").lower())
    stop = {"inc", "incorporated", "corp", "corporation", "llc", "co", "company",
            "the", "and", "of", "employee", "stock", "ownership", "plan", "trust", "esop"}
    return " ".join(t for t in s.split() if t not in stop)


def _download(url: str, dest: str) -> bool:
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    tmp = dest + ".part"
    try:
        with urllib.request.urlopen(req, timeout=600, context=ssl.create_default_context()) as resp, \
                open(tmp, "wb") as f:
            shutil.copyfileobj(resp, f)
        os.replace(tmp, dest)
        return True
    except Exception as exc:
        print(f"    ! {url.rsplit('/', 1)[-1]}: {exc}")
        if os.path.exists(tmp):
            os.remove(tmp)
        return False


def fetch(year: int, no_download: bool):
    """Download the year's Latest and All files. Later form years already in the
    cache are also searched for late returns (dol_bulk.returns_for_year)."""
    os.makedirs(CACHE_DIR, exist_ok=True)
    for variant in dol_bulk.VARIANTS:
        for kind in KINDS:
            if dol_bulk.has_zip(year, kind, variant) or no_download:
                continue
            print(f"    downloading {kind}_{year}_{variant}.zip ...")
            _download(dol_bulk.zip_url(year, kind, variant),
                      dol_bulk.zip_path(year, kind, variant))


def sf_esop_returns(year: int) -> dict:
    """MA ESOP-coded Form 5500-SF returns. ESOPs are not eligible to file the SF,
    so this is normally empty; it is checked so a mis-filed plan is not missed."""
    out: dict = {}
    if not dol_bulk.has_zip(year, "F_5500_SF"):
        return out
    for r in dol_bulk.iter_rows(year, "F_5500_SF"):
        if not dol_bulk.is_ma_address(r.get("SF_SPONS_US_STATE"), r.get("SF_SPONS_US_ZIP")) or \
                not dol_bulk.has_esop_code(r.get("SF_TYPE_PENSION_BNFT_CODE")):
            continue
        k = norm_key(r.get("SF_SPONS_EIN"), r.get("SF_PLAN_NUM"))
        out.setdefault(k, []).append({
            "form": "5500-SF", "ack_id": r["ACK_ID"], "sponsor_name": r["SF_SPONSOR_NAME"],
            "sponsor_city": r["SF_SPONS_US_CITY"], "ein_raw": r["SF_SPONS_EIN"],
            "pn_raw": r["SF_PLAN_NUM"], "plan_year_begin": r["SF_PLAN_YEAR_BEGIN_DATE"],
            "total_participants": dol_bulk.to_num(r.get("SF_TOT_ACT_RTD_SEP_BENEF_CNT"))})
    return out


def sf_returns_for_keys(year: int, keys: set) -> dict:
    """{(ein, pn): [return, ...]} for the year's Form 5500-SF returns (Latest and
    All) filed under the given plan keys, whatever their codes or address: a
    tracked plan that moves to the short form can carry no ESOP code, so it is
    found here rather than by the code test."""
    out: dict = {}
    seen: set = set()
    for variant in dol_bulk.VARIANTS:
        if not keys or not dol_bulk.has_zip(year, "F_5500_SF", variant):
            continue
        for r in dol_bulk.iter_rows(year, "F_5500_SF", variant):
            k = norm_key(r.get("SF_SPONS_EIN"), r.get("SF_PLAN_NUM"))
            if k not in keys or r.get("ACK_ID") in seen:
                continue
            rec = dol_bulk._sf_record(r, year, variant)
            if rec["filing_status"] not in dol_bulk.STATUS_RANK:
                continue
            seen.add(r["ACK_ID"])
            out.setdefault(k, []).append(rec)
    return out


def _prior_row(conn, ein: str, year: int, pn: str | None = None):
    """The most recent earlier row of the EIN (of the plan, when ``pn`` is given);
    failing that, its nearest later one, so a year recovered before a plan's
    first tracked year (a late or dropped return) still reads like the plan's
    other years."""
    cols = "SELECT sponsor_name, sponsor_city, naics_code, industry_sector FROM form5500_filings "
    where, args = "WHERE ltrim(ein,'0')=? ", [ein]
    if pn is not None:
        where, args = where + "AND ltrim(plan_num,'0')=? ", args + [pn]
    return (conn.execute(cols + where + "AND filing_year<? ORDER BY filing_year DESC LIMIT 1",
                         args + [year]).fetchone()
            or conn.execute(cols + where + "AND filing_year>? ORDER BY filing_year LIMIT 1",
                            args + [year]).fetchone())


def inherit_city(prior_city: str | None, filed_city: str) -> str:
    """The earlier row's spelling of the city, unless the plan has since moved.

    Casing is inherited so a plan reads the same in every year, but an address
    change on the return is real information and wins.
    """
    filed_city = city_spelling(filed_city)
    if prior_city and prior_city.strip().lower() == filed_city.lower():
        return prior_city
    return filed_city.strip().title() if filed_city else (prior_city or "")


def build_record(conn, year: int, ret: dict, sched: dict, now: str) -> dict:
    """A form5500_filings row for one return, with inherited casing/industry."""
    money, _src = dol_bulk.financials(sched)
    # The plan's own rows first; then a name reviewed for the plan; then the
    # EIN's other rows (one EIN can file several companies' plans: Rockland
    # Trust files acquired banks' ESOPs) and the prior sponsor's.
    prior = _prior_row(conn, ret["ein"], year, ret["pn"])
    named = NEW_COMPANY_NAMES.get((ret["ein"], ret["pn"]))
    if not prior and not named:
        prior = _prior_row(conn, ret["ein"], year)
        if not prior and ret.get("last_rpt_ein"):
            prior = _prior_row(conn, ret["last_rpt_ein"], year)
    hit = _ma_override(ret["ein"], ret["pn"], year)
    if prior:
        sponsor, naics, sector = prior["sponsor_name"], prior["naics_code"], prior["industry_sector"]
        city = inherit_city(prior["sponsor_city"], ret["sponsor_city"])
    else:
        sponsor, city = named or NEW_COMPANY_NAMES.get(
            ret["ein"], (ret["sponsor_name"].title(), city_spelling(ret["sponsor_city"]).title()))
        naics = ret["naics_code"]
        sector = fa.NAICS_SECTORS.get(naics[:2], "") if naics else ""
    if not naics:
        naics = ret["naics_code"]
        sector = sector or (fa.NAICS_SECTORS.get(naics[:2], "") if naics else "")
    if year >= VERIFIED_NAICS_FROM and ret["ein"] in VERIFIED_NAICS:
        naics = VERIFIED_NAICS[ret["ein"]]
        sector = fa.NAICS_SECTORS.get(naics[:2], "")
    if (ret["ein"], ret["pn"]) in PLAN_NAICS:
        naics = PLAN_NAICS[(ret["ein"], ret["pn"])]
        sector = fa.NAICS_SECTORS.get(naics[:2], "")
    zip_code = ret["sponsor_zip"]
    if hit and hit[1] and hit[2]:
        city, zip_code = hit[2]   # filed from another state; the row carries the company's home
    codes = ret["codes"]
    return {
        "filing_year": year, "ein": ret["ein"], "plan_num": ret["pn"],
        "plan_name": ret["plan_name"], "sponsor_name": sponsor, "sponsor_city": city,
        "sponsor_state": "MA", "sponsor_zip": zip_code,
        "type_plan_entity": ret["type_plan_entity"], "type_pension_bnft": codes,
        "is_esop": 1, "is_ksop": 1 if is_ksop_codes(codes) else 0,
        "total_participants": None if ret["total_participants"] is None else int(ret["total_participants"]),
        "active_participants": None if ret["active_participants"] is None else int(ret["active_participants"]),
        **{f: money.get(f) for f in MONEY_FIELDS},
        "naics_code": naics, "industry_sector": sector,
        "plan_eff_date": ret["plan_eff_date"], "fetched": now,
    }


def gather(year: int, db_keys: set | None = None):
    """Every return that can represent a plan in the form year, and their schedules.

    Reads the year's Latest and All files, later forms for late returns, and the
    previous form for short final years (dol_bulk.returns_for_year).
    ``db_keys`` pulls in the returns of plans already tracked even when their
    latest return dropped its ESOP code, so they are verified, not lost.
    Massachusetts-based plans that file from another state are always read
    (dol_bulk.EXTRA_PLAN_KEYS).
    """
    returns = dol_bulk.returns_for_year(year, extra_keys=db_keys)
    returns = drop_name_scoped_exclusions(year, returns)
    return returns, dol_bulk.schedules_for_returns(returns)


def classify(conn, year: int, returns: dict):
    """Bucket the form year's returns that the database does not hold."""
    db_year = {norm_key(r["ein"], r["plan_num"]): dict(r) for r in conn.execute(
        "SELECT * FROM form5500_filings WHERE filing_year=? AND is_esop=1", (year,))}
    db_eins_all = {dol_bulk.norm_ein(e) for (e,) in conn.execute(
        "SELECT DISTINCT ein FROM form5500_filings")}
    db_names_year = {norm_name(r["sponsor_name"]): k[0] for k, r in db_year.items()}
    db_eins_year = {k[0] for k in db_year}
    new_rows, returning, dupes, excluded = [], [], [], []
    for key, lst in returns.items():
        if key in db_year:
            continue
        rec = dol_bulk.canonical_return(year, lst)
        if not dol_bulk.has_esop_code(rec["codes"]) and not is_reviewed_esop(key[0], key[1], year):
            continue
        if dol_bulk.plan_year(rec["plan_year_begin"]) != str(year):
            continue  # a return that counts in another year (dol_bulk rules 6 and 8)
        if not is_ma_based(key[0], key[1], year, rec):
            hit = _ma_override(key[0], key[1], year)
            if hit:  # reviewed: a company based elsewhere, with a Massachusetts address
                excluded.append((key, rec, f"not Massachusetts-based: {hit[3]}"))
            continue
        why = not_tracked_reason(key[0], key[1], year, rec["plan_name"])
        if why:
            excluded.append((key, rec, why))
            continue
        same_name = db_names_year.get(norm_name(rec["sponsor_name"]))
        if rec["last_rpt_ein"] and rec["last_rpt_ein"] != key[0] and rec["last_rpt_ein"] in db_eins_year:
            dupes.append((key, rec, f"LAST_RPT_SPONS_EIN {rec['last_rpt_ein']} already tracked for {year}"))
        elif same_name and same_name != key[0]:
            dupes.append((key, rec, f"name matches existing {year} EIN {same_name}"))
        elif key[0] in db_eins_year and key not in DISTINCT_PLANS:
            dupes.append((key, rec, f"EIN already tracked for {year} under another plan number"))
        elif key[0] in db_eins_all:
            returning.append((key, rec))
        else:
            new_rows.append((key, rec))
    gone = [k for k in db_year if k not in returns]
    return db_year, new_rows, returning, dupes, excluded, gone


def tracked_returns_left_out(conn, year: int, returns: dict, sf_returns: dict | None = None):
    """Returns of plans tracked the year before that the code or address test
    leaves out this year, so a plan that moved state or dropped its ESOP code is
    reviewed rather than silently lost. classify() skips such a return without a
    word unless a reviewed list covers it: Abt Global's 2025 ESOP return, mailed
    from Maryland, and Brait Builders' renamed 2025 plan went unreported until
    the December 2026 audit.

    ``sf_returns`` adds the plans' 5500-SF returns (sf_returns_for_keys). A plan
    stored this year under a new EIN or plan number (form5500_analysis.plan_key)
    is not reported under its old one.

    Returns (review, reviewed): ``review`` lists (key, rec, why) for returns no
    reviewed list covers; ``reviewed`` the ones KNOWN_NOT_TRACKED or a False
    MA_BASED_OVERRIDES entry already decides, for the report.
    """
    db_year = {fa.plan_key(e, p) for e, p in conn.execute(
        "SELECT ein, plan_num FROM form5500_filings WHERE filing_year=? AND is_esop=1", (year,))}
    prior = {norm_key(e, p) for e, p in conn.execute(
        "SELECT ein, plan_num FROM form5500_filings WHERE filing_year=? AND is_esop=1",
        (year - 1,))}
    review, reviewed = [], []
    for key in sorted(prior):
        if fa.plan_key(*key) in db_year:
            continue
        lst = list(returns.get(key, [])) + list((sf_returns or {}).get(key, []))
        if not lst:
            continue
        rec = dol_bulk.canonical_return(year, lst)
        if dol_bulk.plan_year(rec["plan_year_begin"]) != str(year):
            continue
        coded = dol_bulk.has_esop_code(rec["codes"]) or is_reviewed_esop(key[0], key[1], year)
        ma = is_ma_based(key[0], key[1], year, rec)
        hit = _ma_override(key[0], key[1], year)
        seen_by_classify = any(x["ack_id"] == rec["ack_id"] for x in returns.get(key, []))
        if coded and (ma or hit) and seen_by_classify:
            continue  # classify() buckets it (counted, or EXCLUDED by the override)
        why = not_tracked_reason(key[0], key[1], year, rec["plan_name"])
        if why:
            reviewed.append((key, rec, why))
        elif hit and not hit[1]:
            reviewed.append((key, rec, f"not Massachusetts-based: {hit[3]}"))
        elif not coded:
            review.append((key, rec, f"tracked for {year - 1}; this return carries no ESOP code "
                                     f"(codes {rec['codes'] or '-'}): {rec['plan_name']}"))
        elif ma or hit:
            review.append((key, rec, f"tracked for {year - 1}; this year's return is a "
                                     f"{rec['form']} the code test does not read: {rec['plan_name']}"))
        else:
            review.append((key, rec, f"tracked for {year - 1}; this return is mailed from "
                                     f"{rec['sponsor_city']}, {rec['state']} {rec['sponsor_zip']}"))
    return review, reviewed


def verify(year: int, db_year: dict, returns: dict, sched: dict):
    mismatches, overrides = [], []
    for key, row in db_year.items():
        lst = returns.get(key)
        if not lst:
            continue
        ret = dol_bulk.canonical_return(year, lst)
        label = f"{row['sponsor_name']} (EIN {row['ein']})"
        ov = PARTICIPANT_OVERRIDES.get((year, key[0], key[1]), {})
        for fld in ("total_participants", "active_participants"):
            dolv, dbv = ret[fld], row[fld]
            if dolv is None or dbv is None or int(dolv) == int(dbv):
                continue
            (overrides if fld in ov else mismatches).append(
                (label, fld, dbv, int(dolv), "F_5500"))
        home = _ma_override(key[0], key[1], year)
        filed_elsewhere = bool(home and home[1] and home[2]) or \
            not dol_bulk.is_ma_address(ret["state"], ret["sponsor_zip"])
        if ret["sponsor_city"] and row["sponsor_city"] and not filed_elsewhere and \
                city_spelling(ret["sponsor_city"]).lower() != str(row["sponsor_city"]).strip().lower():
            mismatches.append((label, "sponsor_city", row["sponsor_city"], ret["sponsor_city"], "F_5500"))
        if not filed_elsewhere and (row["sponsor_zip"] or "") != ret["sponsor_zip"].strip():
            mismatches.append((label, "sponsor_zip", row["sponsor_zip"], ret["sponsor_zip"], "F_5500"))
        if (row["type_pension_bnft"] or "") != ret["codes"]:
            mismatches.append((label, "type_pension_bnft", row["type_pension_bnft"], ret["codes"], "F_5500"))
        if int(row["is_ksop"] or 0) != int(is_ksop_codes(ret["codes"])):
            mismatches.append((label, "is_ksop", row["is_ksop"], int(is_ksop_codes(ret["codes"])), "F_5500"))
        money, src = dol_bulk.financials(sched.get(ret["ack_id"], {}))
        for fld in MONEY_FIELDS:
            av, dbv = money.get(fld), row[fld]
            if av is None and dbv is None:
                continue
            if av is None or dbv is None or abs(av - dbv) > 1.0:
                mismatches.append((label, fld, dbv, av, src or "no schedule"))
    return mismatches, overrides


def import_rows(conn, year: int, rows: list, sched: dict) -> int:
    now = datetime.now(timezone.utc).isoformat()
    n = 0
    for key, rec in rows:
        record = build_record(conn, year, rec, sched.get(rec["ack_id"], {}), now)
        cols = ", ".join(record)
        ph = ", ".join(":" + c for c in record)
        cur = conn.execute(f"INSERT OR IGNORE INTO form5500_filings ({cols}) VALUES ({ph})", record)
        if cur.rowcount:
            n += 1
            a = record["total_assets"]
            print(f"  + {record['sponsor_name'][:36]:36} PN={record['plan_num']:>3} "
                  f"tot={record['total_participants']} act={record['active_participants']} "
                  f"assets={('$' + format(a, ',.0f')) if a is not None else '-'}")
    conn.execute("INSERT OR REPLACE INTO form5500_meta(key, value) VALUES (?, ?)",
                 (f"filers_{year}_imported", now))
    conn.commit()
    return n


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--year", type=int, required=True)
    ap.add_argument("--import-new", action="store_true",
                    help="insert NEW/RETURNING filers into the DB (backs up first)")
    ap.add_argument("--no-download", action="store_true", help="reuse the DOL_CACHE_DIR cache")
    args = ap.parse_args()
    y = args.year

    print(f"=== DOL form-year {y}: download & filter ===")
    fetch(y, args.no_download)
    if not dol_bulk.has_zip(y, "F_5500"):
        print(f"No DOL main-form file for {y} (it may not be published yet).")
        sys.exit(0)
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    # The year's tracked plans and the year before's, so a plan whose new return
    # dropped its ESOP code or moved state is read and reported, not lost.
    db_keys = {norm_key(e, p) for e, p in conn.execute(
        "SELECT ein, plan_num FROM form5500_filings WHERE filing_year IN (?, ?) AND is_esop=1",
        (y, y - 1))}
    returns, sched = gather(y, db_keys)
    sf = sf_esop_returns(y)
    print(f"    F_5500: {sum(len(v) for v in returns.values())} returns "
          f"({len(returns)} plans); 5500-SF: {len(sf)}; schedules joined: {len(sched)}")

    db_year, new_rows, returning, dupes, excluded, gone = classify(conn, y, returns)
    prior_keys = {norm_key(e, p) for e, p in conn.execute(
        "SELECT ein, plan_num FROM form5500_filings WHERE filing_year=? AND is_esop=1", (y - 1,))}
    review, reviewed = tracked_returns_left_out(conn, y, returns,
                                                sf_returns_for_keys(y, prior_keys))
    excluded += reviewed

    print(f"\n=== {y} coverage vs DB ===")
    print(f"  DOL bulk MA ESOP plans : {len(returns)}")
    print(f"  in DB for {y}          : {len(db_year)}")
    print(f"  NEW (EIN never in DB)  : {len(new_rows)}")
    print(f"  RETURNING (known EIN, no {y} row): {len(returning)}")
    print(f"  possible dupes (NOT importable): {len(dupes)}")
    print(f"  deliberately excluded  : {len(excluded)}")
    print(f"  in DB but not in bulk  : {len(gone)}")
    print(f"  tracked {y - 1}, left out by the code or address test (REVIEW): {len(review)}")
    for key, rec, why in excluded:
        print(f"    EXCLUDED: {rec['sponsor_name']} EIN={rec['ein_raw']} PN={rec['pn_raw']} - {why}")
    for bucket, lst in (("NEW", new_rows), ("RETURNING", returning)):
        for key, rec in lst:
            print(f"    {bucket}: {rec['sponsor_name']} ({rec['sponsor_city']}) EIN={rec['ein_raw']} "
                  f"PN={rec['pn_raw']} PY={rec['plan_year_begin']} received={rec['date_received']} "
                  f"partcp={rec['total_participants']}")
    for key, rec, why in dupes:
        print(f"    DUPE?: {rec['sponsor_name']} EIN={rec['ein_raw']} PN={rec['pn_raw']} - {why}")
    for key, rec, why in review:
        print(f"    REVIEW: {rec['sponsor_name']} EIN={rec['ein_raw']} PN={rec['pn_raw']} - {why}")
    for k in gone:
        r = db_year[k]
        print(f"    DB-only: {r['sponsor_name']} EIN={r['ein']} PN={r['plan_num']} "
              f"(amended away / withdrawn / different form year?)")
    for k, lst in sf.items():
        x = lst[0]
        print(f"    5500-SF ESOP return (review by hand): {x['sponsor_name']} EIN={x['ein_raw']}")

    # Name-based coverage check: returns named like an ESOP that carry no ESOP
    # code, are not already tracked for this year, and are not known exclusions.
    named = []
    for key, lst in dol_bulk.ma_esop_named_returns_without_code(y).items():
        if key in db_year or not_tracked_reason(key[0], key[1], y,
                                                  lst[0]["plan_name"] if lst else ""):
            continue
        rec = dol_bulk.canonical_return(y, lst)
        if dol_bulk.plan_year(rec["plan_year_begin"]) == str(y):
            named.append((key, rec))
    print(f"\n=== {y} name-based coverage check ===")
    if named:
        print(f"  {len(named)} MA return(s) named like an ESOP but carrying no ESOP code "
              f"(review; not imported automatically):")
        for key, rec in named:
            print(f"    NAME_ONLY: {rec['sponsor_name']} EIN={rec['ein_raw']} PN={rec['pn_raw']} "
                  f"codes={rec['codes'] or '-'} plan={rec['plan_name']}")
    else:
        print("  no MA return is named like an ESOP without carrying an ESOP code ✓")

    mismatches, overrides = verify(y, db_year, returns, sched)
    print(f"\n=== {y} field verification ===")
    if mismatches:
        print(f"  {len(mismatches)} field mismatches:")
        for label, fld, dbv, av, src in mismatches:
            print(f"    {label}: {fld} DB={dbv} DOL={av} [{src}]")
    else:
        print("  all common rows match DOL source values (within $1) ✓")
    for label, fld, dbv, av, src in overrides:
        print(f"    documented override: {label}: {fld} DB={dbv} DOL={av}")

    report = os.path.join(os.path.dirname(__file__) or ".", f"dol_scan_{y}_report.csv")
    with open(report, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["bucket", "sponsor_name", "city", "ein", "plan_num", "source",
                    "participants", "detail"])
        for bucket, lst in (("NEW", new_rows), ("RETURNING", returning)):
            for key, rec in lst:
                w.writerow([bucket, rec["sponsor_name"], rec["sponsor_city"], rec["ein_raw"],
                            rec["pn_raw"], rec["form"], rec["total_participants"],
                            f"plan year {rec['plan_year_begin']}, received {rec['date_received']}"])
        for key, rec, why in dupes:
            w.writerow(["POSSIBLE_DUPE", rec["sponsor_name"], rec["sponsor_city"], rec["ein_raw"],
                        rec["pn_raw"], rec["form"], rec["total_participants"], why])
        for key, rec, why in excluded:
            w.writerow(["EXCLUDED", rec["sponsor_name"], rec["sponsor_city"], rec["ein_raw"],
                        rec["pn_raw"], rec["form"], rec["total_participants"], why])
        for key, rec, why in review:
            w.writerow(["REVIEW", rec["sponsor_name"], rec["sponsor_city"], rec["ein_raw"],
                        rec["pn_raw"], rec["form"], rec["total_participants"], why])
        for k in gone:
            r = db_year[k]
            w.writerow(["DB_ONLY", r["sponsor_name"], r["sponsor_city"], r["ein"],
                        r["plan_num"], "db", r["total_participants"], "not in fresh bulk"])
        for label, fld, dbv, av, src in mismatches:
            w.writerow(["FIELD_MISMATCH", label, "", "", "", src, "", f"{fld}: DB={dbv} DOL={av}"])
        for label, fld, dbv, av, src in overrides:
            w.writerow(["OVERRIDE", label, "", "", "", src, "", f"{fld}: DB={dbv} DOL={av}"])
        for key, rec in named:
            w.writerow(["NAME_ONLY", rec["sponsor_name"], rec["sponsor_city"], rec["ein_raw"],
                        rec["pn_raw"], rec["form"], rec["total_participants"],
                        f"named like an ESOP, codes {rec['codes'] or '-'}: {rec['plan_name']}"])
    print(f"\nReport: {report}")

    if args.import_new and (new_rows or returning):
        bak = DB_PATH + f".pre-{y}import.bak"
        if not os.path.exists(bak):
            shutil.copy2(DB_PATH, bak)
            print(f"DB backed up -> {bak}")
        n = import_rows(conn, y, new_rows + returning, sched)
        print(f"Imported {n} new {y} filings (dupes and exclusions skipped).")
        fa.recompute_annual_summaries()
    conn.close()


# ── Legacy helpers ───────────────────────────────
# Kept only because the one-off apply_2024_refresh.py and import_2025_strays.py
# (already applied; kept as the record of those changes) import them. New code
# should use dol_bulk instead.
SCH_VARIANTS = {"sch_h": ["{y}/Latest/F_SCH_H_{y}_Latest", "{y}/All/F_SCH_H_{y}_All"],
                "sch_i": ["{y}/Latest/F_SCH_I_{y}_Latest", "{y}/All/F_SCH_I_{y}_All"]}
SCH_I_FIELDS = {f: [c] for f, c in dol_bulk.SCH_I_FIELDS.items() if f != "employer_securities"}
to_num = dol_bulk.to_num


def pick_col(headers: list[str], candidates: list[str]) -> str | None:
    up = {h.upper().strip(): h for h in headers}
    for cand in candidates:
        for name in (cand, "SF_" + cand):
            if name in up:
                return up[name]
    return None


def fetch_zip_rows(year: int, variants: list[str], no_download: bool):
    kind = variants[0].rsplit("/", 1)[-1].replace(f"_{year}_Latest", "")
    if not dol_bulk.has_zip(year, kind) and not no_download:
        _download(dol_bulk.zip_url(year, kind), dol_bulk.zip_path(year, kind))
    return dol_bulk.iter_rows(year, kind) if dol_bulk.has_zip(year, kind) else None


def index_schedule(reader, fields: dict, keep_keys=None) -> dict:
    headers = reader.fieldnames or []
    ein_c = pick_col(headers, ["SCH_H_EIN", "SCH_I_EIN", "SPONS_DFE_EIN", "EIN"])
    pn_c = pick_col(headers, ["SCH_H_PN", "SCH_I_PLAN_NUM", "PLAN_NUM", "PN"])
    out = {}
    if not ein_c:
        return out
    fmap = {db: pick_col(headers, cands) for db, cands in fields.items()}
    for row in reader:
        key = norm_key(row.get(ein_c), row.get(pn_c) if pn_c else "1")
        if keep_keys is None or key in keep_keys:
            out[key] = {db: to_num(row.get(c)) for db, c in fmap.items() if c}
    return out


if __name__ == "__main__":
    main()
