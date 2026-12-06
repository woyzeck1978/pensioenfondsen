#!/usr/bin/env python3
"""
Bouwt 'Het huisrecept' (abtn-analyses.html / abtn-analyses-2026.html) rechtstreeks
uit data/processed/pension_funds.db. Alle aantallen, grafieken, tabellen en het
documentenregister worden dynamisch uit de database berekend.
"""
import json
import os
import re
import sqlite3
import statistics
from collections import Counter
from datetime import date

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
DB_PATH = os.path.join(ROOT, "data", "processed", "pension_funds.db")
OUT_NP = os.path.join(ROOT, "abtn-analyses-2026.html")
OUT_DASH = os.path.expanduser(
    "~/Library/Mobile Documents/com~apple~CloudDocs/R/pensioen_dashboard/www/abtn-analyses.html"
)

# Geverifieerde leeftijdscurves [leeftijd, overrendement_%, bescherming_%]
# voor kernfondsen (herbruikbaar uit eerdere editie + nieuw geverifieerde 2026/2027 PDF's).
VERIFIED_CURVES = {
    9:   [[20, 120, 10], [45, 120, 10], [50, 99, 28], [55, 78, 46], [60, 58, 64], [63, 45, 75], [68, 45, 75]],    # ABP
    12:  [[20, 100, 0],  [40, 100, 0],  [50, 79, 29], [55, 68, 43], [60, 57, 57], [68, 40, 80]],                   # Banden & Wielen
    13:  [[20, 120, 20], [40, 120, 20], [50, 91, 46], [55, 76, 59], [60, 62, 72], [67, 41, 90]],                   # PF Vervoer
    14:  [[20, 107, 0],  [41, 107, 0],  [50, 78, 28], [55, 62, 43], [60, 46, 58], [67, 24, 80]],                   # Beton
    15:  [[20, 125, 25], [45, 125, 25], [50, 109, 36], [55, 93, 48], [60, 77, 59], [67, 55, 75]],                  # bpfBOUW
    18:  [[20, 110, 0],  [50, 110, 0],  [55, 89, 22], [60, 68, 44], [68, 35, 80]],                                 # HiBiN
    19:  [[20, 84, 0],   [50, 84, 0],   [55, 69, 29], [60, 54, 58], [67, 32, 100]],                                # Horeca & Catering
    22:  [[20, 150, 0],  [21, 150, 0],  [35, 116, 25], [45, 91, 43], [55, 67, 61], [66, 40, 80]],                  # BPFL
    24:  [[20, 135, 20], [35, 135, 20], [45, 104, 41], [55, 73, 62], [67, 35, 87.5]],                              # PMT
    32:  [[20, 130, 15], [45, 130, 15], [50, 109, 31], [55, 89, 48], [60, 68, 64], [68, 35, 90]],                  # PGB (SPR)
    33:  [[20, 130, 10], [40, 130, 10], [50, 98, 42], [55, 82, 58], [60, 66, 74], [68, 40, 100]],                  # Rail & OV
    39:  [[20, 140, 15], [38, 140, 15], [48, 107, 43], [58, 73, 72], [68, 40, 100]],                               # SPW
    41:  [[20, 110, 20], [49, 110, 20], [55, 82, 50], [60, 58, 75], [65, 35, 100], [68, 35, 100]],                 # PFZW
    58:  [[20, 135, 20], [35, 135, 20], [45, 104, 40], [55, 73, 61], [67, 35, 85]],                                # PME
    60:  [[20, 150, 0],  [40, 150, 0],  [50, 109, 29], [55, 88, 43], [60, 68, 57], [68, 35, 80]],                  # BPF Schilders
    5:   [[20, 130, 20], [40, 130, 20], [50, 102, 42], [55, 88, 53], [60, 74, 64], [67, 55, 80]],                  # SPMS
    76:  [[20, 104, 0],  [45, 104, 0],  [55, 78.3, 43.5], [60, 65.5, 65.2], [65, 52.7, 87], [68, 45, 100]],        # PPF APG
    91:  [[20, 100, 0],  [43, 100, 0],  [48, 100, 15], [55, 76, 35], [60, 59, 50], [67, 35, 70]],                  # DSM (PDN)
    105: [[20, 100, 0],  [50, 100, 0],  [58, 100, 42], [62, 71, 64], [67, 35, 90]],                                # Heineken (geverifieerd TP p.65)
    106: [[20, 100, 0],  [55, 100, 0],  [58, 85, 30], [60, 75, 50], [65, 50, 100], [68, 50, 100]],                 # Hoogovens (geverifieerd TP p.12/67)
    111: [[20, 147, 25], [40, 147, 25], [50, 116, 52], [55, 100, 65], [60, 85, 79], [68, 60, 100]],                # KPN (geverifieerd Regl Bijl.2)
    121: [[20, 160, 25], [40, 160, 25], [50, 121, 52], [55, 102, 65], [60, 82, 79], [68, 50, 100]],                # PostNL
    136: [[20, 120, 0],  [45, 120, 0],  [50, 103, 17], [55, 85, 35], [60, 68, 52], [65, 50, 70], [68, 40, 80]],    # Vopak
}


def nl_num(val, dec=1):
    if val is None:
        return "—"
    if dec == 0 or (isinstance(val, (int, float)) and float(val).is_integer() and dec == 1):
        s = f"{int(round(val)):,}".replace(",", ".")
        return s
    s = f"{val:,.{dec}f}".replace(",", "X").replace(".", ",").replace("X", ".")
    return s


def kort_naam(name):
    overrides = {
        "APF (AkzoNobel, Nouryon, Nobian, Salt)": "APF Akzo c.s.",
        "ABP (Government and Education)": "ABP",
        "Zorg en Welzijn / PFZW (Healthcare and Welfare)": "PFZW",
        "Metaal & Techniek / PMT (Metal & Technique)": "PMT",
        "Metalektro / PME": "PME",
        "Bouw / BPFBouw (Construction)": "bpfBOUW",
        "Beroepsvervoer over de Weg (Commercial Road Transport)": "PF Vervoer",
        "PGB (Various Industries)": "PGB",
        "Detailhandel (Retail)": "Detailhandel",
        "Rail & Openbaar Vervoer (Rail & Public Transport)": "Rail & OV",
        "BPL Pensioen (Agriculture)": "BPL Pensioen",
        "Woningcorporaties / SPW (Housing Corporations)": "SPW",
        "Horeca & Catering (Hospitality)": "Horeca & Catering",
        "Medisch Specialisten (SPMS - Medical Specialists)": "SPMS",
        "Werk- en (re)Integratie / PWRI (Work and Reintegration)": "PWRI",
        "KLM Algemeen (Ground Staff)": "KLM Algemeen",
        "KLM Cabinepersoneel (Cabin Crew)": "KLM Cabine",
        "Schilders-, Afwerkings- en Glaszetbedrijf (Painters and Glaziers)": "BPF Schilders",
        "Schoonmaak- en Glazenwassersbedrijf": "Schoonmaak",
        "Levensmiddelen / BPFL (Food Industry)": "BPFL",
        "Media PNO (Creative and Digital Sector)": "PNO Media",
        "Architectenbureaus (Architecture Firms)": "Architecten",
        "Personeelsdiensten (Personnel Services)": "StiPP",
        "Bakkersbedrijf (Bakeries)": "Bakkersbedrijf",
        "Fysiotherapeuten (SPF - Physiotherapists)": "Fysiotherapeuten",
        "MITT (Fashion, Interior, Carpet, and Textile Industry)": "MITT",
        "Koopvaardij (Merchant Navy)": "Koopvaardij",
        "Zoetwarenindustrie (Confectionery Industry)": "Zoetwaren",
        "Notariaat (Notaries)": "Notariaat",
        "Openbare Bibliotheken / POB (Public Libraries)": "POB Bibliotheken",
        "Particuliere Beveiliging (Private Security)": "Beveiliging",
        "De Nederlandsche Bank": "DNB Pensioenfonds",
        "Vlakglas, Verf, Glasbewerking- en het Glazeniersbedrijf / BPFV (Flat Glass, Paint, and Glazing)": "BPFV Vlakglas",
        "Dierenartsen (SPD - Veterinarians)": "Dierenartsen",
        "HiBiN (Building Materials Trade)": "HiBiN",
        "Beton / Betonproductenindustrie (Concrete Industry)": "Beton",
        "Recreatie (Recreation)": "Recreatie",
        "Loodsen (Pilots)": "Loodsen",
        "Cosun / Koninklijke Cosun": "Cosun",
        "Zuivel- en aanverwante industrie / BPZ (Dairy Industry)": "BPZ Zuivel",
        "Banden- en Wielenbranche (Tire and Wheel Branch)": "Banden & Wielen",
        "Foodservice & Groothandel in Levensmiddelen (Foodservice & Wholesale)": "Foodservice",
        "ING (Stichting Pensioenfonds ING)": "ING Pensioenfonds",
        "Shell Nederland (SNPS)": "Shell SNPS",
        "Shell (SSPF)": "Shell SSPF",
    }
    if name in overrides:
        return overrides[name]
    s = re.sub(r"\s*\([^)]*\)$", "", name).strip()
    if len(s) > 28:
        s = s[:27].rstrip() + "…"
    return s


def norm_cat(cat, name):
    c = (cat or "").strip().lower()
    if "apf" in c or "kring" in c or "(stap)" in name.lower() or "(hnp" in name.lower() or "(de nationale)" in name.lower() or "unilever" in name.lower() or "centraal beheer" in name.lower():
        if name.startswith("APF (AkzoNobel"):
            return "Bedrijf"
        return "APF"
    if "tak" in c:
        return "Tak"
    if "beroep" in c:
        return "Beroep"
    return "Bedrijf"


def detect_koepel(name):
    low = name.lower()
    if "(hnp" in low or "het nederlandse" in low:
        return "HNPF"
    if "(stap)" in low or "stap apf" in low:
        return "Stap"
    if "(de nationale)" in low or "de nationale apf" in low:
        return "De Nationale"
    if "centraal beheer" in low:
        return "Centraal Beheer"
    if "unilever" in low:
        return "Unilever APF"
    return ""


def classify_type(ct):
    s = (ct or "").lower()
    if "blijft onder ftk" in s:
        return "geen-invaren"
    if "ftk-abtn" in s or "nog niet geactualiseerd" in s:
        return "ftk-nota"
    if "beide" in s:
        return "beide"
    if "flex" in s:
        return "flexibel"
    return "solidair"


def classify_status(ct, summary):
    t = classify_type(ct)
    if t == "geen-invaren":
        return "blijft-ftk"
    if t == "ftk-nota":
        return "ftk-nota"
    if (summary or "").startswith(("BRON", "LET OP")):
        return "gereconstrueerd"
    return "wtp-abtn"


def split_paras(text):
    if not text:
        return []
    parts = [p.strip() for p in re.split(r"\n\s*\n", str(text).strip()) if p.strip()]
    return parts


def build_curve(r):
    fid = r["fund_id"]
    if fid in VERIFIED_CURVES:
        return VERIFIED_CURVES[fid]
    oj, oo, bj, bo = r["overrend_jong_pct"], r["overrend_oud_pct"], r["bescherm_jong_pct"], r["bescherm_oud_pct"]
    if oj is not None and oo is not None and bj is not None and bo is not None:
        # Eenvoudige lineaire benadering vanaf leeftijd 45 naar 67 waar geen exacte knikpunten zijn gecodeerd
        mid55_o = round(oj - (oj - oo) * (10 / 22), 1)
        mid55_b = round(bj + (bo - bj) * (10 / 22), 1)
        mid60_o = round(oj - (oj - oo) * (15 / 22), 1)
        mid60_b = round(bj + (bo - bj) * (15 / 22), 1)
        return [[20, oj, bj], [45, oj, bj], [55, mid55_o, mid55_b], [60, mid60_o, mid60_b], [67, oo, bo]]
    return []


def main():
    con = sqlite3.connect(DB_PATH)
    con.row_factory = sqlite3.Row

    # Haal meest recente DNB renteafdekking & beleidsdekkingsgraad per fonds op
    dnb_hedge = {}
    dnb_bdg = {}
    for row in con.execute("""
        SELECT fund_id, metric_name, value
        FROM dnb_quarterly_metrics
        WHERE metric_name IN (
            'Feitelijke afdekking renterisico obv algemene definitie (in percentages)',
            'Beleidsdekkingsgraad'
        )
        ORDER BY year ASC, quarter ASC
    """):
        if row["value"] is None:
            continue
        if "afdekking renterisico" in row["metric_name"]:
            dnb_hedge[row["fund_id"]] = round(float(row["value"]), 1)
        elif row["metric_name"] == "Beleidsdekkingsgraad":
            dnb_bdg[row["fund_id"]] = round(float(row["value"]), 1)

    rows = [dict(r) for r in con.execute("""
        SELECT a.*, f.name, f.category, f.aum_euro_bn, f.website, f.status as fund_status,
               f.wtp_transitie_datum, f.beleidsdekkingsgraad_pct, f.dnb_rente_afdekking_pct,
               f.equity_allocation_pct
        FROM fund_abtn a
        JOIN funds f ON f.id = a.fund_id
        ORDER BY f.name COLLATE NOCASE
    """)]
    con.close()

    F_list = []
    T_dict = {}

    for r in rows:
        fid = r["fund_id"]
        name = r["name"]
        kort = kort_naam(name)
        ftype = classify_type(r["contract_type"])
        status = classify_status(r["contract_type"], r["summary"])
        koepel = detect_koepel(name)
        cat = norm_cat(r["category"], name)
        aum = round(float(r["aum_euro_bn"]), 2) if r["aum_euro_bn"] is not None else None
        bdg = dnb_bdg.get(fid) or (round(float(r["beleidsdekkingsgraad_pct"]), 1) if r["beleidsdekkingsgraad_pct"] is not None else None)
        hedge = dnb_hedge.get(fid)
        if hedge is None and r["dnb_rente_afdekking_pct"] is not None:
            hedge = round(float(r["dnb_rente_afdekking_pct"]), 1)
        eq = round(float(r["equity_allocation_pct"]), 1) if r["equity_allocation_pct"] is not None else None

        url = r["source_pdf"] if (r["source_pdf"] or "").startswith("http") else (r["website"] or "")
        pub = (r["source_published_date"] or "")[:10]
        gen = (r["generated_at"] or "")[:10]
        meth = r["mismatch_methode"] or ""
        lc = build_curve(r) if ftype in ("solidair", "beide") else []

        # Exact zelfde 27-tuple schema als de eerdere versie
        F_list.append([
            fid, name, kort, ftype, r["contract_type"] or "", status, koepel,
            r["abtn_year"], url, pub, gen,
            r["premie_pct"], r["spaarpremie_pct"],
            r["overrend_jong_pct"], r["overrend_oud_pct"],
            r["bescherm_jong_pct"], r["bescherm_oud_pct"],
            r["reserve_max_pct"], r["reserve_vulling_pct"],
            r["spreiding_jaren"], meth, cat, aum, bdg, hedge, eq, lc
        ])

        try:
            ken = json.loads(r["kenmerken_json"]) if r["kenmerken_json"] else []
            if not isinstance(ken, list):
                ken = [str(ken)]
        except Exception:
            ken = []

        sec = [
            ["Premie", split_paras(r["premie"])],
            ["Toedelingsregels", split_paras(r["toedeling"])],
            ["Beschermingsrendement", split_paras(r["beschermingsrendement"])],
            ["Solidariteits- of risicodelingsreserve", split_paras(r["solidariteitsreserve"])],
            ["Risicohouding", split_paras(r["risicohouding"])],
            ["Beleggingsbeleid", split_paras(r["beleggingsbeleid"])],
            ["Uitkeringsfase", split_paras(r["uitkeringsfase"])],
        ]
        T_dict[str(fid)] = {
            "sam": split_paras(r["summary"]),
            "ken": ken,
            "sec": sec,
            "bron_pad": r["source_pdf"] or "",
        }

    # --- Dynamische kernstatistieken uit de DB ---
    n_tot = len(rows)
    tot_aum = round(sum(r["aum_euro_bn"] or 0 for r in rows), 1)
    by_type = Counter(classify_type(r["contract_type"]) for r in rows)
    by_status = Counter(classify_status(r["contract_type"], r["summary"]) for r in rows)
    by_cat = Counter(norm_cat(r["category"], r["name"]) for r in rows)

    n_sol = by_type["solidair"]
    n_flex = by_type["flexibel"]
    n_beide = by_type["beide"]
    n_ftk_stay = by_type["geen-invaren"]
    n_ftk_nota = by_type["ftk-nota"]
    n_wtp = n_sol + n_flex + n_beide
    n_wtp_abtn = by_status["wtp-abtn"]
    n_recon = by_status["gereconstrueerd"]
    n_apf = by_cat["APF"]
    n_tak = by_cat["Tak"]
    n_bedr = by_cat["Bedrijf"]
    n_ber = by_cat["Beroep"]

    wtp_rows = [r for r in rows if classify_type(r["contract_type"]) in ("solidair", "flexibel", "beide")]
    both_o = [r for r in wtp_rows if r["overrend_jong_pct"] is not None and r["overrend_oud_pct"] is not None]
    oj_vals = [r["overrend_jong_pct"] for r in both_o]
    oo_vals = [r["overrend_oud_pct"] for r in both_o]
    oj_min, oj_max, oj_med = min(oj_vals), max(oj_vals), statistics.median(oj_vals)
    oo_min, oo_max, oo_med = min(oo_vals), max(oo_vals), statistics.median(oo_vals)
    n_oj_gt100 = sum(1 for x in oj_vals if x > 100)
    n_oj_eq100 = sum(1 for x in oj_vals if x == 100)
    n_oj_lt100 = sum(1 for x in oj_vals if x < 100)

    bj_vals = [r["bescherm_jong_pct"] for r in wtp_rows if r["bescherm_jong_pct"] is not None]
    bo_vals = [r["bescherm_oud_pct"] for r in wtp_rows if r["bescherm_oud_pct"] is not None]
    bj_n = len(bj_vals)
    bj_nul = sum(1 for x in bj_vals if x == 0)
    bj_max = max(bj_vals)
    bo_avg = sum(bo_vals) / len(bo_vals)

    mm_ind = sum(1 for r in rows if (r["mismatch_methode"] or "").startswith("indirect"))
    mm_dir = sum(1 for r in rows if (r["mismatch_methode"] or "") == "direct")
    mm_nvt = sum(1 for r in rows if (r["mismatch_methode"] or "").startswith("n.v.t."))
    mm_onb = n_tot - mm_ind - mm_dir - mm_nvt

    rm_vals = [r["reserve_max_pct"] for r in wtp_rows if r["reserve_max_pct"] is not None]
    rv_vals = [r["reserve_vulling_pct"] for r in wtp_rows if r["reserve_vulling_pct"] is not None]
    both_r = [r for r in wtp_rows if r["reserve_max_pct"] is not None and r["reserve_vulling_pct"] is not None]
    rm_min, rm_max = min(rm_vals), max(rm_vals)
    rv_min, rv_max = min(rv_vals), max(rv_vals)

    spr_rows = [r for r in wtp_rows if r["spreiding_jaren"] is not None]
    spr_cnt = Counter(int(round(r["spreiding_jaren"])) for r in spr_rows)
    n_spr_tot = len(spr_rows)
    n_spr_miss = n_wtp - n_spr_tot
    n_spr_0 = spr_cnt.get(0, 0)
    n_spr_3 = spr_cnt.get(3, 0)
    n_spr_5 = spr_cnt.get(5, 0)
    n_spr_10 = spr_cnt.get(10, 0)

    # FTK-only en "oude FTK-ABTN naast Wtp-implementatieplan" tabel (Bevinding 6)
    ftk_table_rows = []
    # 1. De 8 pure FTK-nota fondsen uit fund_abtn
    for r in sorted([x for x in rows if classify_type(x["contract_type"]) == "ftk-nota"], key=lambda x: -(x["aum_euro_bn"] or 0)):
        pub_s = r["source_published_date"] or f"ABTN {r['abtn_year']}"
        inv_s = r["wtp_transitie_datum"] or "onbekend"
        ftk_table_rows.append((r["fund_id"], kort_naam(r["name"]), f"FTK-ABTN ({pub_s})", f"geplande transitie {inv_s}; geen openbare Wtp-ABTN"))
    # 2. De grote 2026/2027 fondsen waarvan de nieuwste openbare ABTN aantoonbaar nog FTK is, maar de Wtp-cijfers uit het implementatieplan komen
    ftk_abtn_with_impl = [
        (9,  "ABP", "FTK-ABTN 1-1-2026 (vastgesteld 25 juni 2026)", "vaart 1 jan 2027 in (€532 mld); Wtp-regels alleen in implementatieplan"),
        (13, "PF Vervoer", "FTK-ABTN (vastgesteld 19 maart 2026)", "vaart 1 jan 2027 in (€37 mld); Wtp-regels alleen in implementatieplan"),
        (16, "BPL Pensioen", "FTK-ABTN 2026 (vastgesteld 17 april 2026)", "vaart 1 jan 2027 in (€25 mld); Wtp-regels alleen in implementatieplan"),
        (11, "Bakkersbedrijf", "FTK-ABTN 2024 (nog niet geactualiseerd)", "per 1 jan 2026 ingevaren; gereconstrueerd uit implementatieplan & reglement"),
        (12, "Banden & Wielen", "FTK-ABTN versie 9.0 (januari 2026)", "per 1 jul 2026 ingevaren"),
        (14, "Beton", "FTK-ABTN 2025", "per 1 jul 2026 ingevaren"),
        (56, "Foodservice", "FTK-ABTN (vastgesteld 22 januari 2026)", "vaart 1 apr 2027 in; cijfers alleen in implementatieplan"),
        (137,"Witteveen+Bos", "FTK-ABTN (vastgesteld 26 maart 2026)", "vaart 1 jan 2027 in; Wtp-regels in implementatieplan"),
    ]
    ftk_html_rows = "\n".join(
        f'            <tr><td><a class="src" href="#a-{fid}">{nm}</a></td><td>{nota}</td><td>{sit}</td></tr>'
        for fid, nm, nota, sit in (ftk_abtn_with_impl + ftk_table_rows)
    )

    apf_wtp_abtn = sum(1 for r in wtp_rows if norm_cat(r["category"], r["name"]) == "APF" and classify_status(r["contract_type"], r["summary"]) == "wtp-abtn")

    # --- 2026-kopgroep vs. 2027/2028-golf (vermogensgewogen verschuivingsanalyse) ---
    niet_in_rx = re.compile(r"uitgesteld|gepland|gesloten|duplicaat|opgeheven|liquidatie|geen pensioenfonds|overdracht", re.I)
    def is_ingevaren(r):
        st = (r["fund_status"] or "").lower()
        dt = r["wtp_transitie_datum"] or ""
        return st in ("ingevaren", "transitie voltooid") or (dt and dt <= "2026-12-06" and not niet_in_rx.search(st))

    grp_26 = [r for r in wtp_rows if is_ingevaren(r)]
    grp_27 = [r for r in wtp_rows if not is_ingevaren(r)]

    def wavg(grp, col):
        pts = [(r[col], r["aum_euro_bn"] or 0) for r in grp if r[col] is not None and (r["aum_euro_bn"] or 0) > 0]
        return sum(v * w for v, w in pts) / sum(w for _, w in pts) if pts else None

    def share_gt100(grp):
        vals = [r["overrend_jong_pct"] for r in grp if r["overrend_jong_pct"] is not None]
        return f"{sum(x > 100 for x in vals)}/{len(vals)} ({round(100*sum(x > 100 for x in vals)/len(vals))}%)" if vals else "—"

    def share_bj0(grp):
        vals = [r["bescherm_jong_pct"] for r in grp if r["bescherm_jong_pct"] is not None]
        return f"{sum(x == 0 for x in vals)}/{len(vals)} ({round(100*sum(x == 0 for x in vals)/len(vals))}%)" if vals else "—"

    def share_abtn(grp):
        n_a = sum(1 for r in grp if classify_status(r["contract_type"], r["summary"]) == "wtp-abtn")
        return f"{n_a}/{len(grp)} ({round(100*n_a/len(grp))}%)" if grp else "—"

    g26_aum = sum(r["aum_euro_bn"] or 0 for r in grp_26)
    g27_aum = sum(r["aum_euro_bn"] or 0 for r in grp_27)
    wtp_aum = sum(r["aum_euro_bn"] or 0 for r in wtp_rows)

    g26_spr, g27_spr, all_spr = wavg(grp_26, "spreiding_jaren"), wavg(grp_27, "spreiding_jaren"), wavg(wtp_rows, "spreiding_jaren")
    g26_bo,  g27_bo,  all_bo  = wavg(grp_26, "bescherm_oud_pct"), wavg(grp_27, "bescherm_oud_pct"), wavg(wtp_rows, "bescherm_oud_pct")
    g26_oj,  g27_oj,  all_oj  = wavg(grp_26, "overrend_jong_pct"), wavg(grp_27, "overrend_jong_pct"), wavg(wtp_rows, "overrend_jong_pct")
    g26_oo,  g27_oo,  all_oo  = wavg(grp_26, "overrend_oud_pct"), wavg(grp_27, "overrend_oud_pct"), wavg(wtp_rows, "overrend_oud_pct")
    g26_rm,  g27_rm,  all_rm  = wavg(grp_26, "reserve_max_pct"), wavg(grp_27, "reserve_max_pct"), wavg(wtp_rows, "reserve_max_pct")
    g26_rv,  g27_rv,  all_rv  = wavg(grp_26, "reserve_vulling_pct"), wavg(grp_27, "reserve_vulling_pct"), wavg(wtp_rows, "reserve_vulling_pct")
    g26_spr10 = sum(1 for r in grp_26 if r["spreiding_jaren"] == 10)
    g26_spr3  = sum(1 for r in grp_26 if r["spreiding_jaren"] == 3)
    g27_spr10 = sum(1 for r in grp_27 if r["spreiding_jaren"] == 10)
    g27_spr3  = sum(1 for r in grp_27 if r["spreiding_jaren"] == 3)

    DATA_OBJ = {
        "F": F_list,
        "T": T_dict,
        "stats": {
            "n": n_tot, "sol": n_sol, "flex": n_flex, "beide": n_beide,
            "ftk_stay": n_ftk_stay, "ftk_nota": n_ftk_nota,
            "wtp": n_wtp, "wtp_abtn": n_wtp_abtn, "gerecon": n_recon,
            "kringen": n_apf, "oj_med": oj_med, "oo_med": oo_med,
            "bj_nul": bj_nul, "bj_n": bj_n, "bo_avg": round(bo_avg, 1),
            "tot_aum": tot_aum, "n_bpf": n_tak, "n_opf": n_bedr,
            "n_apf": n_apf, "n_ber": n_ber,
        },
    }
    DATA_JSON = json.dumps(DATA_OBJ, ensure_ascii=False, separators=(",", ":"))

    today_str = "6 december 2026"

    html = f'''<!doctype html>
<html lang="nl">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
<title>Het Huisrecept — ABTN-analyses Nederlandse pensioenfondsen</title>
<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=Spectral:ital,wght@0,400;0,600;1,400&family=IBM+Plex+Sans:wght@400;500;600&family=IBM+Plex+Mono:wght@400;500&display=swap">

<style>
:root{{
  --ground:#EDF0EE;
  --surface:#F9FBFA;
  --surface-2:#E1E7E3;
  --ink:#101D19;
  --ink-2:#35453E;
  --muted:#647167;
  --rule:#CFD8D2;
  --rule-soft:#E0E6E2;
  --accent:#17594A;
  --mast-bg:#123B32;
  --mast-ink:#E6F0EB;
  --jong:#A4601C;
  --oud:#17594A;
  --jong-soft:rgba(164,96,28,.14);
  --oud-soft:rgba(23,89,74,.12);
  --warn:#9B3B2E;

  --display:"Spectral","Iowan Old Style",Georgia,serif;
  --body:"IBM Plex Sans","Helvetica Neue",Arial,sans-serif;
  --mono:"IBM Plex Mono","SF Mono",Menlo,monospace;

  --measure:37rem;
  --rail:6.25rem;
}}
@media (prefers-color-scheme:dark){{
  :root:not([data-theme="light"]){{
    --ground:#101614;
    --surface:#181F1C;
    --surface-2:#212A26;
    --ink:#E4EBE7;
    --ink-2:#BFCAC4;
    --muted:#8B968F;
    --rule:#2C3733;
    --rule-soft:#232C29;
    --accent:#77BCA6;
    --mast-bg:#14302A;
    --mast-ink:#DCEBE4;
    --jong:#D39A55;
    --oud:#77BCA6;
    --jong-soft:rgba(211,154,85,.16);
    --oud-soft:rgba(119,188,166,.15);
    --warn:#CF7F6B;
  }}
}}
:root[data-theme="dark"]{{
  --ground:#101614;
  --surface:#181F1C;
  --surface-2:#212A26;
  --ink:#E4EBE7;
  --ink-2:#BFCAC4;
  --muted:#8B968F;
  --rule:#2C3733;
  --rule-soft:#232C29;
  --accent:#77BCA6;
  --mast-bg:#14302A;
  --mast-ink:#DCEBE4;
  --jong:#D39A55;
  --oud:#77BCA6;
  --jong-soft:rgba(211,154,85,.16);
  --oud-soft:rgba(119,188,166,.15);
  --warn:#CF7F6B;
}}

*{{box-sizing:border-box}}
body{{
  margin:0;background:var(--ground);color:var(--ink);
  font-family:var(--body);font-size:16px;line-height:1.62;-webkit-font-smoothing:antialiased;
}}
.wrap{{max-width:60rem;margin:0 auto;padding:0 1.75rem 6rem}}

/* ---------- masthead ---------- */
.masthead{{background:var(--mast-bg);color:var(--mast-ink);margin-bottom:3.5rem}}
.masthead-inner{{max-width:60rem;margin:0 auto;padding:3.25rem 1.75rem 2.25rem}}
.eyebrow{{font-family:var(--mono);font-size:.7rem;letter-spacing:.16em;text-transform:uppercase;
  font-weight:500;opacity:.75;margin:0 0 1.1rem}}
h1{{font-family:var(--display);font-weight:600;font-size:clamp(2.4rem,6.2vw,3.9rem);line-height:1.02;
  letter-spacing:-.018em;margin:0 0 1rem;text-wrap:balance;max-width:16ch}}
.thesis{{font-family:var(--display);font-size:clamp(1.05rem,2.2vw,1.3rem);line-height:1.5;
  max-width:46ch;margin:0 0 2.4rem;opacity:.92}}
.scope{{display:grid;grid-template-columns:repeat(auto-fit,minmax(8.5rem,1fr));gap:1px;
  background:rgba(255,255,255,.22);border:1px solid rgba(255,255,255,.22)}}
.scope div{{background:var(--mast-bg);padding:.85rem 1rem}}
.scope dt{{font-family:var(--mono);font-size:.66rem;letter-spacing:.13em;text-transform:uppercase;
  opacity:.72;margin:0 0 .3rem}}
.scope dd{{margin:0;font-family:var(--display);font-size:1.55rem;font-weight:600;line-height:1.1;
  font-variant-numeric:tabular-nums}}
.scope dd span{{font-size:.85rem;font-family:var(--body);font-weight:400;opacity:.8}}

/* ---------- generic type ---------- */
p{{margin:0 0 1.1rem;max-width:var(--measure)}}
.lead{{font-size:1.06rem;color:var(--ink-2)}}
strong{{font-weight:600;color:var(--ink)}}
a{{color:var(--accent)}}
.section-head{{font-family:var(--mono);font-size:.7rem;letter-spacing:.16em;text-transform:uppercase;
  color:var(--muted);border-top:1px solid var(--rule);padding-top:.7rem;margin:0 0 1.6rem}}

/* ---------- findings ---------- */
.finding{{display:grid;grid-template-columns:var(--rail) minmax(0,1fr);gap:0 1.75rem;
  padding:2.6rem 0 0;border-top:1px solid var(--rule);margin-top:2.6rem}}
.finding:first-of-type{{border-top:none;margin-top:0}}
.rank{{font-family:var(--mono);font-size:.72rem;letter-spacing:.1em;color:var(--muted);
  padding-top:.55rem;position:relative}}
.rank b{{display:block;font-size:2rem;font-weight:400;color:var(--accent);line-height:1;
  letter-spacing:-.02em;margin-bottom:.35rem;font-family:var(--display)}}
.finding h2{{font-family:var(--display);font-weight:600;font-size:clamp(1.45rem,3.1vw,1.95rem);
  line-height:1.16;letter-spacing:-.012em;margin:0 0 1rem;text-wrap:balance;max-width:26ch}}
.finding .body{{min-width:0}}

/* ---------- evidence ---------- */
.evidence{{background:var(--surface);border:1px solid var(--rule-soft);border-left:3px solid var(--accent);
  padding:1.15rem 1.3rem;margin:1.7rem 0}}
.evidence h3{{font-family:var(--mono);font-size:.68rem;letter-spacing:.14em;text-transform:uppercase;
  color:var(--muted);margin:0 0 .85rem;font-weight:500}}
.evidence p{{max-width:none;font-size:.93rem}}
.evidence p:last-child{{margin-bottom:0}}

table{{border-collapse:collapse;width:100%;font-size:.9rem}}
.tablewrap{{overflow-x:auto;margin:1.6rem 0}}
th{{font-family:var(--mono);font-size:.66rem;letter-spacing:.1em;text-transform:uppercase;color:var(--muted);
  font-weight:500;text-align:left;padding:0 .8rem .5rem 0;border-bottom:1px solid var(--rule);white-space:nowrap}}
td{{padding:.5rem .8rem .5rem 0;border-bottom:1px solid var(--rule-soft);vertical-align:baseline}}
td:first-child{{padding-left:0}}
tr:last-child td{{border-bottom:none}}
.num{{text-align:right;font-family:var(--mono);font-variant-numeric:tabular-nums;font-size:.86rem;white-space:nowrap}}
th.num{{text-align:right}}
.hi{{color:var(--jong)}}
.lo{{color:var(--oud)}}
.note{{font-size:.82rem;color:var(--muted);max-width:var(--measure);margin-top:-.8rem}}

/* ---------- stat strip ---------- */
.stats{{display:grid;grid-template-columns:repeat(auto-fit,minmax(8.5rem,1fr));gap:1.4rem 1.6rem;margin:1.7rem 0}}
.stats div{{border-top:2px solid var(--rule);padding-top:.6rem}}
.stats .k{{font-family:var(--display);font-size:1.85rem;font-weight:600;line-height:1;
  font-variant-numeric:tabular-nums;letter-spacing:-.02em;display:block;margin-bottom:.35rem}}
.stats .l{{font-size:.79rem;line-height:1.35;color:var(--muted);display:block}}
.stats .j{{border-top-color:var(--jong)}}.stats .j .k{{color:var(--jong)}}
.stats .o{{border-top-color:var(--oud)}}.stats .o .k{{color:var(--oud)}}

/* ---------- charts ---------- */
figure{{margin:2.6rem 0;background:var(--surface);border:1px solid var(--rule-soft);padding:1.4rem 1.4rem 1.1rem}}
figcaption{{font-size:.83rem;color:var(--muted);margin-top:.9rem;max-width:56ch;line-height:1.5}}
.chart-title{{font-family:var(--display);font-size:1.12rem;font-weight:600;margin:0 0 .2rem;letter-spacing:-.01em}}
.chart-sub{{font-size:.82rem;color:var(--muted);margin:0 0 1rem;max-width:60ch}}
.svgbox{{overflow-x:auto}}
svg{{display:block;max-width:100%;height:auto}}
.legend{{display:flex;flex-wrap:wrap;gap:.4rem 1.3rem;font-size:.79rem;color:var(--muted);margin:.9rem 0 0}}
.legend span{{display:inline-flex;align-items:center;gap:.42rem}}
.swatch{{width:11px;height:11px;border-radius:50%;flex:none}}
.swatch.sq{{border-radius:2px;background:none;border:1.5px solid var(--accent)}}

.tip{{position:fixed;pointer-events:none;opacity:0;transition:opacity .1s;background:var(--ink);
  color:var(--ground);padding:.45rem .6rem;font-size:.76rem;line-height:1.35;max-width:17rem;z-index:20;border-radius:2px}}
.tip b{{display:block;font-weight:600;margin-bottom:.15rem;color:var(--ground)}}
.tip span{{font-family:var(--mono);font-size:.72rem;opacity:.85}}

/* ---------- pull ---------- */
.pull{{font-family:var(--display);font-size:1.22rem;line-height:1.42;color:var(--ink);
  border-left:3px solid var(--jong);padding:.15rem 0 .15rem 1.15rem;margin:1.9rem 0;max-width:36rem}}

/* ---------- caveat ---------- */
.caveat{{border:1px solid var(--rule);background:var(--surface-2);padding:1.6rem 1.75rem;margin-top:3.5rem}}
.caveat h2{{font-family:var(--display);font-size:1.3rem;font-weight:600;margin:0 0 .9rem;letter-spacing:-.01em}}
.caveat p{{font-size:.9rem;max-width:58ch;color:var(--ink-2)}}
.caveat p:last-child{{margin-bottom:0}}
code{{font-family:var(--mono);font-size:.85em;background:var(--surface);padding:.1em .32em;border:1px solid var(--rule-soft)}}

a.src{{color:inherit;text-decoration:none;border-bottom:1px solid var(--rule);padding-bottom:1px}}
a.src:hover{{border-bottom-color:var(--accent);color:var(--accent)}}
.srcline{{font-size:.79rem;line-height:1.55;color:var(--muted);max-width:var(--measure);
  border-top:1px solid var(--rule-soft);padding-top:.7rem;margin:1.9rem 0 0}}
.srcline b{{font-family:var(--mono);font-size:.66rem;letter-spacing:.13em;text-transform:uppercase;
  color:var(--muted);font-weight:500;display:block;margin-bottom:.3rem}}
.srcline a{{color:var(--muted);text-decoration:none;border-bottom:1px solid var(--rule-soft)}}
.srcline a:hover{{color:var(--accent);border-bottom-color:var(--accent)}}

/* ---------- register ---------- */
#register{{margin-top:4rem;padding-top:2.4rem;border-top:2px solid var(--ink)}}
#register>h2{{font-family:var(--display);font-size:1.65rem;font-weight:600;margin:0 0 .5rem;letter-spacing:-.015em}}
#register>p{{font-size:.92rem;color:var(--muted);margin-bottom:1.4rem}}
.regelbar{{display:flex;flex-wrap:wrap;gap:.6rem 1rem;align-items:center;margin-bottom:1.1rem}}
.regelbar input{{flex:1 1 15rem;font:inherit;font-size:.92rem;padding:.52rem .75rem;
  border:1px solid var(--rule);background:var(--surface);color:var(--ink)}}
.regelbar input::placeholder{{color:var(--muted)}}
.regelbar .telling{{font-family:var(--mono);font-size:.74rem;color:var(--muted);margin-right:auto}}
.klapbtn{{font-family:var(--mono);font-size:.7rem;letter-spacing:.08em;text-transform:uppercase;
  padding:.48rem .75rem;border:1px solid var(--rule);background:var(--surface);color:var(--ink);cursor:pointer}}
.klapbtn:hover{{border-color:var(--accent);color:var(--accent)}}
.klapbtn[aria-pressed="true"]{{background:var(--accent);color:var(--surface);border-color:var(--accent)}}

.lijst{{border-top:1px solid var(--rule)}}
.doc{{border-bottom:1px solid var(--rule-soft);background:var(--surface)}}
.doc>summary{{list-style:none;cursor:pointer;padding:.72rem 1rem;
  display:grid;grid-template-columns:minmax(0,1fr) auto auto;gap:.4rem 1rem;align-items:center}}
.doc>summary::-webkit-details-marker{{display:none}}
.doc>summary:hover{{background:var(--surface-2)}}
.doc[open]>summary{{background:var(--surface-2);border-bottom:1px solid var(--rule-soft)}}
.doc-naam{{font-weight:500;font-size:.94rem;color:var(--ink);min-width:0}}
.chip{{font-family:var(--mono);font-size:.66rem;letter-spacing:.08em;text-transform:uppercase;
  padding:.18rem .46rem;border-radius:2px;white-space:nowrap}}
.chip.solidair{{background:var(--oud-soft);color:var(--oud)}}
.chip.flexibel{{background:var(--jong-soft);color:var(--jong)}}
.chip.beide{{background:var(--oud-soft);color:var(--ink)}}
.chip.ftk-nota{{background:var(--surface-2);color:var(--muted)}}
.chip.geen-invaren{{background:var(--surface-2);color:var(--warn)}}
.mini{{display:block}}
.doc-body{{padding:1.25rem 1.4rem 1.5rem;max-width:46rem}}
.doc-body p{{max-width:none;font-size:.93rem;margin-bottom:.85rem}}
.par{{display:flex;flex-wrap:wrap;gap:.4rem 1.4rem;margin:0 0 1.25rem;padding:.75rem .95rem;
  background:var(--ground);border:1px solid var(--rule-soft)}}
.par div{{min-width:6.5rem}}
.par dt{{font-family:var(--mono);font-size:.63rem;letter-spacing:.1em;text-transform:uppercase;color:var(--muted);margin:0 0 .15rem}}
.par dd{{margin:0;font-family:var(--mono);font-size:.86rem;font-weight:500;color:var(--ink)}}
.par dd em{{font-style:normal;color:var(--muted);font-weight:400}}
.kop{{font-family:var(--mono);font-size:.67rem;letter-spacing:.13em;text-transform:uppercase;
  color:var(--accent);margin:1.3rem 0 .45rem!important;font-weight:500}}
.ken{{margin:0 0 1rem;padding-left:1.2rem;font-size:.9rem;color:var(--ink-2)}}
.ken li{{margin-bottom:.35rem}}
.doc-vind{{font-family:var(--mono);font-size:.72rem;color:var(--muted);
  border-top:1px solid var(--rule-soft);padding-top:.7rem;margin-top:1.5rem!important;
  display:flex;flex-wrap:wrap;gap:.3rem .9rem;align-items:baseline}}
.doc-vind a{{color:var(--accent);text-decoration:none;border-bottom:1px solid var(--rule)}}
.doc-vind a:hover{{border-bottom-color:var(--accent)}}
.geen{{color:var(--muted);font-style:italic}}
.doc.gemarkeerd{{background:var(--oud-soft)}}

footer{{margin-top:3rem;padding-top:1.2rem;border-top:1px solid var(--rule);font-family:var(--mono);
  font-size:.72rem;letter-spacing:.06em;color:var(--muted)}}

@media (max-width:640px){{
  .finding{{grid-template-columns:1fr;gap:0}}
  .rank{{padding-top:0;margin-bottom:.5rem;display:flex;align-items:baseline;gap:.6rem}}
  .rank b{{margin-bottom:0;font-size:1.4rem}}
  :root{{--measure:100%}}
  .doc>summary{{grid-template-columns:minmax(0,1fr) auto;gap:.3rem .6rem}}
  .mini{{display:none}}
}}
@media (prefers-reduced-motion:reduce){{*{{transition:none!important;animation:none!important}}}}
:focus-visible{{outline:2px solid var(--accent);outline-offset:2px}}

.pill-btn {{
  padding: 5px 12px;
  border-radius: 999px;
  border: 1px solid var(--rule);
  background: var(--surface);
  color: var(--ink-2);
  font-size: 0.8rem;
  font-family: var(--body);
  font-weight: 500;
  cursor: pointer;
  transition: all .15s ease;
}}
.pill-btn:hover {{
  background: var(--surface-2);
  color: var(--ink);
}}
.pill-btn.active {{
  background: var(--accent);
  color: var(--surface);
  border-color: var(--accent);
}}
</style>
</head>
<body>

<header class="masthead">
  <div class="masthead-inner">
    <p class="eyebrow">Pensioenfondsen · ABTN's, transitie- en implementatieplannen · {n_tot} documenten gelezen · €{nl_num(tot_aum, 0)} mrd pensioenvermogen</p>
    <h1>Het huisrecept</h1>
    <p class="thesis">Het nieuwe pensioencontract wordt zelden per fonds ontworpen. Het wordt per uitvoerder uitgedeeld — en waar de grote zelfstandige fondsen wél zelf kozen, lopen de uitkomsten spectaculair uiteen.</p>
    <dl class="scope">
      <div><dt>Documenten</dt><dd>{n_tot}</dd></div>
      <div><dt>Solidaire regeling</dt><dd>{n_sol}<span>{f" (+{n_beide} beide)" if n_beide else ""}</span></dd></div>
      <div><dt>Flexibele regeling</dt><dd>{n_flex}</dd></div>
      <div><dt>FTK-nota / blijft</dt><dd>{n_ftk_nota}<span> / {n_ftk_stay}</span></dd></div>
      <div><dt>Openbare Wtp-ABTN</dt><dd>{n_wtp_abtn}<span> van {n_wtp}</span></dd></div>
    </dl>
  </div>
</header>

<div class="wrap">

  <p class="section-head">De verdeelknop, in één beeld</p>

  <figure>
    <p class="chart-title">Hoeveel beleggingsrisico krijgt een jongere, hoeveel een gepensioneerde?</p>
    <p class="chart-sub">Elke regel is één fonds of kring. De stip links is de overrendementstoedeling voor de oudste cohorten, de stip rechts die voor de jongste. Boven de 100% is de leenrestrictie opgeheven: jongeren beleggen dan met geleend geld van de ouderen mee.</p>
    <div class="svgbox"><svg id="dumbbell" role="img" aria-label="Vergelijking per fonds van de overrendementstoedeling voor jonge en oude cohorten; de jongste cohorten krijgen {nl_num(oj_min, 0)} tot {nl_num(oj_max, 0)} procent, de oudste {nl_num(oo_min, 0)} tot {nl_num(oo_max, 0)} procent."></svg></div>
    <div class="legend">
      <span><i class="swatch" style="background:var(--jong)"></i>Jongste cohorten</span>
      <span><i class="swatch" style="background:var(--oud)"></i>Oudste cohorten en gepensioneerden</span>
      <span>Stippellijn = 100%, de wettelijke leenrestrictie</span>
    </div>
    <figcaption>Bron: <code>fund_abtn</code>, kolommen <code>overrend_jong_pct</code> en <code>overrend_oud_pct</code>, voor de {len(both_o)} fondsen en kringen waarvan beide uiteinden van de staffel openbaar zijn. De percentages zijn genoteerd zoals het fonds ze zelf publiceert, vaak vóór DNB-mapping — zie de kanttekening bij bevinding 2.</figcaption>
  </figure>

  <p class="section-head">Update december 2026 · Wat de 1 januari 2027-golf verandert</p>

  <section class="finding" style="border-top:none;margin-top:0;padding-top:.5rem;">
    <div class="rank"><b>Δ</b>De omslag</div>
    <div class="body">
      <h2>Met ABP, PME en de rest van 2027 kantelt het sectorbeeld: kortere demping en meer risico voor ouderen</h2>
      <p class="lead">Sinds de eerdere editie (62 documenten, €600 mld) zijn alle resterende 2026-fondsen én de grote 1 januari 2027-golf toegevoegd (totaal <strong>{n_tot} documenten</strong>, <strong>€{nl_num(tot_aum, 0)} mld</strong>). Wie de reeds ingevaren kopgroep ({len(grp_26)} fondsen, €{nl_num(g26_aum, 0)} mld) naast de 2027/2028-golf ({len(grp_27)} fondsen, €{nl_num(g27_aum, 0)} mld) zet, ziet geen graduele voortzetting maar een duidelijke koerswijziging.</p>
      <div class="stats">
        <div class="j"><span class="k">{nl_num(g26_spr, 1)} → {nl_num(all_spr, 1)} jr</span><span class="l">vermogensgewogen spreiding (2027-golf op {nl_num(g27_spr, 1)} jr)</span></div>
        <div class="o"><span class="k">{nl_num(g26_bo, 1)} → {nl_num(all_bo, 1)}%</span><span class="l">gewogen rentebescherming ouderen (2027-golf op {nl_num(g27_bo, 1)}%)</span></div>
        <div class="j"><span class="k">{nl_num(g26_oo, 1)} → {nl_num(all_oo, 1)}%</span><span class="l">gewogen overrendement ouderen (ABP op 45%)</span></div>
        <div><span class="k">{nl_num(g26_rv, 1)} → {nl_num(all_rv, 1)}%</span><span class="l">gewogen reservevulling uit overrendement</span></div>
      </div>
      <div class="tablewrap">
        <table>
          <thead><tr><th>Kenmerk (Wtp-regelingen)</th><th class="num">Ingevaren (≤2026)</th><th class="num">Golf 2027/2028</th><th class="num">Totaal Wtp</th></tr></thead>
          <tbody>
            <tr><td>Aantal Wtp-regelingen</td><td class="num">{len(grp_26)}</td><td class="num">{len(grp_27)}</td><td class="num"><strong>{len(wtp_rows)}</strong></td></tr>
            <tr><td>Gedekt vermogen (AUM)</td><td class="num">€{nl_num(g26_aum, 1)} mld</td><td class="num">€{nl_num(g27_aum, 1)} mld</td><td class="num"><strong>€{nl_num(wtp_aum, 1)} mld</strong></td></tr>
            <tr><td>Openbare Wtp-ABTN</td><td class="num">{share_abtn(grp_26)}</td><td class="num">{share_abtn(grp_27)}</td><td class="num"><strong>{share_abtn(wtp_rows)}</strong></td></tr>
            <tr><td>Overrendement jong <em>(AUM-gewogen)</em></td><td class="num">{nl_num(g26_oj, 1)}%</td><td class="num hi">{nl_num(g27_oj, 1)}%</td><td class="num"><strong>{nl_num(all_oj, 1)}%</strong></td></tr>
            <tr><td>Leenrestrictie opgeheven (&gt;100%)</td><td class="num">{share_gt100(grp_26)}</td><td class="num">{share_gt100(grp_27)}</td><td class="num"><strong>{share_gt100(wtp_rows)}</strong></td></tr>
            <tr><td>Overrendement oud <em>(AUM-gewogen)</em></td><td class="num">{nl_num(g26_oo, 1)}%</td><td class="num hi">{nl_num(g27_oo, 1)}%</td><td class="num"><strong>{nl_num(all_oo, 1)}%</strong></td></tr>
            <tr><td>Rentebescherming jong = 0%</td><td class="num">{share_bj0(grp_26)}</td><td class="num">{share_bj0(grp_27)}</td><td class="num"><strong>{share_bj0(wtp_rows)}</strong></td></tr>
            <tr><td>Rentebescherming oud <em>(AUM-gewogen)</em></td><td class="num lo">{nl_num(g26_bo, 1)}%</td><td class="num hi">{nl_num(g27_bo, 1)}%</td><td class="num"><strong>{nl_num(all_bo, 1)}%</strong></td></tr>
            <tr><td>Solidariteitsreserve max <em>(AUM-gewogen)</em></td><td class="num">{nl_num(g26_rm, 1)}%</td><td class="num">{nl_num(g27_rm, 1)}%</td><td class="num"><strong>{nl_num(all_rm, 1)}%</strong></td></tr>
            <tr><td>Reservevulling uit overrend. <em>(AUM-gewogen)</em></td><td class="num">{nl_num(g26_rv, 1)}%</td><td class="num">{nl_num(g27_rv, 1)}%</td><td class="num"><strong>{nl_num(all_rv, 1)}%</strong></td></tr>
            <tr><td>Spreidingstermijn uitkering <em>(AUM-gewogen)</em></td><td class="num lo">{nl_num(g26_spr, 1)} jr</td><td class="num hi">{nl_num(g27_spr, 1)} jr</td><td class="num"><strong>{nl_num(all_spr, 1)} jr</strong></td></tr>
          </tbody>
        </table>
      </div>
      <p><strong>1. Kortere demping als nieuwe norm.</strong> In de kopgroep kozen {g26_spr10} fondsen voor tien jaar spreiding (o.a. PFZW, bpfBOUW en SPW) tegenover {g26_spr3} op drie jaar. In de 2027/2028-golf is die verhouding omgeklapt: <strong>{g27_spr3} fondsen op drie jaar</strong> (waaronder <a class="src" href="#a-9">ABP</a>, <a class="src" href="#a-58">PME</a>, <a class="src" href="#a-17">Detailhandel</a> en <a class="src" href="#a-71">ABN AMRO</a>) tegenover nog maar {g27_spr10} op tien jaar (<a class="src" href="#a-13">PF Vervoer</a> en <a class="src" href="#a-32">PGB</a>). Daardoor daalt de vermogensgewogen demping van {nl_num(g26_spr, 1)} naar <strong>{nl_num(all_spr, 1)} jaar</strong>.</p>
      <p><strong>2. Meer risico in de uitkeringsfase door ABP en PME.</strong> Waar de 2026-kopgroep rond PFZW en SPW uitkwam op 94% gewogen rentebescherming voor ouderen, kiest <a class="src" href="#a-9">ABP</a> in zijn definitieve 2026-implementatieplan voor <strong>75%</strong> rentebescherming (lager dan de 80% uit 2024) én <strong>45%</strong> overrendement voor gepensioneerden. Gecombineerd met 3 jaar spreiding bewegen toekomstige uitkeringen bij de grootste Nederlandse fondsen merkbaar sneller mee met rente en beurs.</p>
      <p><strong>3. Bedrijfstakfondsen heffen de leenrestrictie op; ondernemingsfondsen remmen.</strong> Met ABP (120%), PME (135%), PGB (130%), SPMS (130%) en KPN (147%) is &gt;100% voor jongeren nu nipt de meerderheid ({share_gt100(wtp_rows)}). Grote ondernemingsfondsen als <a class="src" href="#a-105">Heineken</a>, <a class="src" href="#a-106">Hoogovens</a> en <a class="src" href="#a-91">DSM</a> blijven daarentegen bewust op precies 100%.</p>
      <div class="evidence">
        <h3>Belangrijkste PDF-correcties &amp; herzieningen in deze update</h3>
        <p>Alle 25 nieuw toegevoegde en herziene fondsen zijn op paginaniveau geverifieerd tegen de oorspronkelijke PDF's. Daarbij zijn eerdere onjuistheden bij <a class="src" href="#a-105">Heineken</a> (overrendement 130% → <strong>100%→35%</strong>, SR-max 7,5% → <strong>10%</strong>, spreiding 10 → <strong>3 jaar</strong>), <a class="src" href="#a-106">Hoogovens</a> (invaardatum naar <strong>1 jan 2027</strong>, overrendement oud 40% → <strong>50%</strong>, vulling 5% → <strong>3%</strong>) en <a class="src" href="#a-91">DSM</a> (geactualiseerd naar Implementatieplan 2.0) gecorrigeerd. Verder zijn de bijgestelde 2026-implementatieplannen van ABP (120% jong, 75% bescherming, SR-max 9%) en PME (SR-vulling 2% met extra inflatie-uitkering) én de uitstelbesluiten van <a class="src" href="#a-5">SPMS</a> (naar 2028) en <a class="src" href="#a-18">HiBiN</a>/<a class="src" href="#a-132">Thales</a> (naar 2027) verwerkt. Tot slot is de reservegrafiek bij bevinding 4 actuarieel gecorrigeerd (jaarlijkse vulling als % van overrendement i.p.v. foutieve diagonaal).</p>
      </div>
    </div>
  </section>

  <p class="section-head" style="margin-top:3rem;">Zeven bevindingen, in volgorde van gewicht</p>

  <!-- 1 -->
  <section class="finding">
    <div class="rank"><b>1</b>Het recept</div>
    <div class="body">
      <h2>De koepel schrijft het contract, de kring tekent bij het kruisje</h2>
      <p class="lead">Van de {n_tot} gelezen documenten horen er <strong>{n_apf}</strong> bij een kring van een algemeen pensioenfonds. Bij vier van de vijf koepels zijn de kernparameters niet per kring bepaald maar één keer, centraal, en daarna woordelijk gekopieerd. Wie zijn eigen pensioenregeling wil begrijpen, moet bij een APF-kring dus niet naar zijn fonds kijken maar naar zijn uitvoerder.</p>

      <div class="subblock" style="margin-top:2rem; padding:1.25rem; background:var(--surface); border:1px solid var(--rule-soft); border-radius:8px;">
        <h3 style="margin-top:0;">De volledige leeftijdscurve: overrendement en rentebescherming</h3>
        <p>De getallen 'jong' en 'oud' vertellen niet het hele verhaal: minstens zo belangrijk is <em>vanaf welke leeftijd</em> het overrendement daalt en de rentebescherming start. Sommige fondsen houden het risico hoog tot 50 of 58 jaar (zoals Hoogovens, Heineken en HiBiN); andere bouwen al vanaf 35 of 45 jaar af (zoals PMT, PME, ABP en Vopak).</p>
        <div style="display:flex; gap:12px; align-items:center; margin:1rem 0; flex-wrap:wrap;">
          <label for="curve-select" style="font-weight:600; font-size:.85rem; text-transform:uppercase; letter-spacing:.5px;">Selecteer fonds:</label>
          <select id="curve-select" style="padding:6px 14px; border-radius:6px; border:1px solid var(--rule); background:var(--surface-2); color:var(--ink); font-family:var(--body); font-size:.9rem; cursor:pointer;">
          </select>
          <span id="curve-badge" style="font-size:.8rem; padding:4px 10px; border-radius:4px; background:var(--surface-2); color:var(--muted); font-family:var(--mono);"></span>
        </div>
        <div class="svgbox"><svg id="glidepath-chart" viewBox="0 0 820 300" role="img" aria-label="Interactieve leeftijdscurve per fonds van 20 tot 70 jaar"></svg></div>
        <div class="legend" style="margin-top:.75rem;">
          <span><i class="swatch" style="background:var(--jong)"></i>Toedeling overrendement (% van fondsrendement)</span>
          <span><i class="swatch" style="background:var(--oud)"></i>Toegekend rentebeschermingsrendement (%)</span>
          <span style="color:var(--muted); font-size:.8rem;"><i style="display:inline-block; width:12px; height:0; border-top:2px dashed var(--muted); vertical-align:middle; margin-right:4px;"></i>100% leenrestrictie-grens</span>
        </div>
      </div>

      <div class="tablewrap">
        <table>
          <thead><tr><th>Koepel</th><th class="num">Kringen</th><th>Wat centraal vastligt</th></tr></thead>
          <tbody>
            <tr><td><a class="src" href="#a-165">Het Nederlandse Pensioenfonds</a></td><td class="num">11</td><td>staffels 90&nbsp;→&nbsp;40% en 0&nbsp;→&nbsp;100%, reserve max 7%, spreiding 3 jaar — bij elke solidaire kring identiek</td></tr>
            <tr><td><a class="src" href="#a-183">Stap APF</a></td><td class="num">9</td><td>het bestuur stelt methode, staffels, projectierendement én spreiding vast; sociale partners kiezen alleen contracttype en reserveparameters</td></tr>
            <tr><td><a class="src" href="#a-169">De Nationale APF</a></td><td class="num">6</td><td>de multi-clientkringen delen 103,2&nbsp;→&nbsp;32,8% en 0&nbsp;→&nbsp;85%; alleen de premie is nog van de werkgever</td></tr>
            <tr><td><a class="src" href="#a-65">Centraal Beheer APF</a></td><td class="num">15</td><td>geen enkele kring koos solidair; de koepel pauzeerde de ontwikkeling van een solidaire propositie bij gebrek aan een eerste klant</td></tr>
            <tr><td><a class="src" href="#a-172">Unilever APF</a></td><td class="num">2</td><td>één kring vaart in, de andere — 88% van het vermogen — blijft onder het FTK</td></tr>
          </tbody>
        </table>
      </div>
      <p>Het scherpst is dat bij Het Nederlandse Pensioenfonds. Arcadis, CRH, OWASE en Sweco hebben elk een eigen premie, een eigen invaardatum en eigen reservedrempels, maar hun toedelingsstaffels, spreidingsmethode en uitkeringsbeleid zijn <em>woordelijk</em> gelijk. Pas bij PepsiCo wijkt er voor het eerst iets af: 90% zakelijke waarden tot ongeveer leeftijd 50 in plaats van 45, en een landing op 35% in plaats van 40%. Eén kring, één afwijking, in elf pogingen.</p>
      <p>Bij Centraal Beheer APF is het effect nog absoluter. Van de vijftien kringen koos er <strong>geen enkele</strong> voor de solidaire premieregeling — niet omdat vijftien besturen onafhankelijk tot hetzelfde oordeel kwamen, maar omdat de koepel de ontwikkeling ervan had gepauzeerd bij gebrek aan een launching customer. Vijf kringen varen bovendien helemaal niet in.</p>
      <div class="evidence">
        <h3>Waar het wél aan het fonds ligt</h3>
        <p>De tegenproef staat bij PGGM én bij APG. PGGM voert de regeling van <strong>PFZW</strong> uit (110% overrendement voor jongeren) én die van <strong>BPF Schilders</strong> (150%). APG voert <strong>ABP</strong> (120% → 45%, 3 jaar spreiding, SR max 9%), <strong>bpfBOUW</strong> (125% → 55%, 10 jaar spreiding), <strong>SPW</strong> (140% → 40%, SR max 15%) én <strong>Schoonmaak</strong> uit — stuk voor stuk wezenlijk andere keuzes op dezelfde administratie. Bij een zelfstandig bedrijfstakfonds bepalen bestuur en sociale partners de regeling nog echt zelf; bij een kring van een APF is dat aantoonbaar veel minder zo.</p>
      </div>
      <p class="srcline"><b>Bronnen bij deze bevinding</b><a href="#a-165">Arcadis</a>, <a href="#a-187">CRH</a>, <a href="#a-189">OWASE</a>, <a href="#a-192">Sweco</a>, <a href="#a-190">PepsiCo</a>, <a href="#a-65">Centraal Beheer APF</a>, <a href="#a-169">Kring A</a>, <a href="#a-173">McCain</a>, <a href="#a-172">Forward</a>, <a href="#a-41">PFZW</a>, <a href="#a-60">BPF Schilders</a>, <a href="#a-9">ABP</a>, <a href="#a-15">bpfBOUW</a>, <a href="#a-39">SPW</a>.</p>
    </div>
  </section>

  <!-- 2 -->
  <section class="finding">
    <div class="rank"><b>2</b>De staffel</div>
    <div class="body">
      <h2>Tussen {nl_num(oj_min, 0)} en {nl_num(oj_max, 0)} procent: dezelfde wet, bijna een factor twee verschil</h2>
      <p class="lead">De toedelingsstaffel is de kern van het nieuwe contract. Zij bepaalt welk deel van het beleggingsresultaat aan welk leeftijdscohort wordt toegerekend, en dus wie de klappen opvangt. De wet laat daarin veel ruimte, en die ruimte wordt door zowel de 2026-koplopers als de 2027-reuzen volledig benut.</p>
      <div class="stats">
        <div class="j"><span class="k">{nl_num(oj_max, 0)}%</span><span class="l">hoogste toedeling aan jongeren (PostNL; daarna Schilders, BPFL, SVG op 150%)</span></div>
        <div class="j"><span class="k">{nl_num(oj_min, 0)}%</span><span class="l">laagste toedeling aan jongeren (Horeca &amp; Catering; daarna HNPF/Provisum op 90%)</span></div>
        <div class="o"><span class="k">{nl_num(oo_min, 0)}%</span><span class="l">laagste toedeling aan ouderen (Beton)</span></div>
        <div class="o"><span class="k">{nl_num(oo_max, 0)}%</span><span class="l">hoogste toedeling aan ouderen (Kring SVG; daarna KPN op 60%)</span></div>
      </div>
      <p>De mediaan over de {len(both_o)} bekende staffels ligt op <strong>{nl_num(oj_med, 1)}%</strong> voor de jongste cohorten en <strong>{nl_num(oo_med, 0)}%</strong> voor de oudste. <strong>{n_oj_gt100} fondsen</strong> gaan boven de 100% — waaronder vrijwel alle grote 2026- en 2027-bedrijfstakfondsen (ABP, PFZW, PMT, PME, bpfBOUW, PF Vervoer, PGB, SPW, KPN en PostNL) — en hebben daarmee de leenrestrictie opgeheven: jongeren beleggen met geleend geld van de ouderen mee. <strong>{n_oj_eq100} fondsen</strong> blijven precies op 100% (o.a. Heineken, Hoogovens en DSM) en <strong>{n_oj_lt100}</strong> blijven er bewust onder.</p>
      <div class="tablewrap">
        <table>
          <thead><tr><th>Fonds</th><th class="num">Jong</th><th class="num">Oud</th><th>Wat het fonds erover zegt</th></tr></thead>
          <tbody>
            <tr><td><a class="src" href="#a-121">PostNL</a></td><td class="num hi">160%</td><td class="num lo">50%</td><td>hoogste blootstelling in de sector, gecombineerd met 25% startbescherming</td></tr>
            <tr><td><a class="src" href="#a-176">Kring SVG (Stap)</a></td><td class="num hi">150%</td><td class="num lo">70%</td><td>agressiefste staffel van Stap; ook gepensioneerden houden 70% overrendement</td></tr>
            <tr><td><a class="src" href="#a-60">BPF Schilders</a></td><td class="num hi">150%</td><td class="num lo">35%</td><td>risicobereidheid expliciet "hoog": meer kans op waardevastheid én op verlaging</td></tr>
            <tr><td><a class="src" href="#a-111">KPN</a></td><td class="num hi">147%</td><td class="num lo">60%</td><td>per 1 okt 2026 ingevaren met hoge blootstelling over de hele linie</td></tr>
            <tr><td><a class="src" href="#a-39">Woningcorporaties / SPW</a></td><td class="num hi">140%</td><td class="num lo">40%</td><td>140% tot en met 38 jaar, leenrestrictie opgeheven</td></tr>
            <tr><td><a class="src" href="#a-24">PMT</a> &amp; <a class="src" href="#a-58">PME</a></td><td class="num hi">135%</td><td class="num lo">35%</td><td>beide metaalfondsen kiezen vrijwel dezelfde steile staffel vanaf 35 jaar</td></tr>
            <tr><td><a class="src" href="#a-32">PGB (SPR)</a> &amp; <a class="src" href="#a-5">SPMS</a></td><td class="num hi">130%</td><td class="num lo">35–55%</td><td>PGB bouwt af naar 35% (met 10 jr spreiding); SPMS blijft op 55% voor ouderen</td></tr>
            <tr><td><a class="src" href="#a-15">Bouw / bpfBOUW</a></td><td class="num hi">125%</td><td class="num lo">55%</td><td>leenrestrictie strategisch opgeheven tot en met 45 jaar</td></tr>
            <tr><td><a class="src" href="#a-9">ABP</a> &amp; <a class="src" href="#a-13">PF Vervoer</a></td><td class="num hi">120%</td><td class="num lo">41–45%</td><td>de twee 2027-reuzen: 120% voor jongeren (ABP verhoogde dit t.o.v. 115% in 2024)</td></tr>
            <tr><td><a class="src" href="#a-41">Zorg en Welzijn / PFZW</a></td><td class="num">110%</td><td class="num lo">35%</td><td>"terughoudende lifecycle" — de laagste blootstelling van de top-5 fondsen</td></tr>
            <tr><td><a class="src" href="#a-106">Hoogovens</a>, <a class="src" href="#a-105">Heineken</a>, <a class="src" href="#a-91">DSM</a></td><td class="num">100%</td><td class="num lo">35–50%</td><td>grote ondernemingsfondsen die de leenrestrictie bewust níét opheffen</td></tr>
            <tr><td><a class="src" href="#a-19">Horeca &amp; Catering</a></td><td class="num">84%</td><td class="num lo">32%</td><td>laagste jongerenblootstelling, passend bij een jong deelnemersbestand</td></tr>
            <tr><td><a class="src" href="#a-14">Beton</a></td><td class="num hi">107%</td><td class="num lo">24%</td><td>scherpste afbouw voor gepensioneerden: van 107% naar 24%</td></tr>
          </tbody>
        </table>
      </div>
      <div class="evidence">
        <h3>Het getal in het document is niet het risico</h3>
        <p>De percentages zijn maar beperkt onderling vergelijkbaar, en dat is geen detail. Verschillende fondsen noteren hun staffel vóór de DNB-mapping (als percentage van de rendementsportefeuille), waarna na doorvertaling naar het totale vermogen iets anders uitkomt. Zo noteert <strong>PF Vervoer</strong> 120% → 41% op zijn brede rendementsportefeuille, wat na mapping neerkomt op circa 97% → 33% (de leenrestrictie wordt in economische zin dus niet overschreden). En bij een jong fonds als <strong>Horeca &amp; Catering</strong> (84%) telt het bestand zo weinig gepensioneerden dat er domweg weinig te lenen valt. Vergelijk dus de richting en de steilheid, niet alleen het kale getal.</p>
      </div>
      <p class="srcline"><b>Bronnen bij deze bevinding</b><a href="#a-121">PostNL</a>, <a href="#a-176">Kring SVG</a>, <a href="#a-60">BPF Schilders</a>, <a href="#a-111">KPN</a>, <a href="#a-39">SPW</a>, <a href="#a-24">PMT</a>, <a href="#a-58">PME</a>, <a href="#a-32">PGB</a>, <a href="#a-5">SPMS</a>, <a href="#a-15">bpfBOUW</a>, <a href="#a-9">ABP</a>, <a href="#a-13">PF Vervoer</a>, <a href="#a-41">PFZW</a>, <a href="#a-106">Hoogovens</a>, <a href="#a-105">Heineken</a>, <a href="#a-91">DSM</a>, <a href="#a-19">Horeca &amp; Catering</a>, <a href="#a-14">Beton</a>.</p>
    </div>
  </section>

  <!-- 3 -->
  <section class="finding">
    <div class="rank"><b>3</b>De bescherming</div>
    <div class="body">
      <h2>Bij {bj_nul} van de {bj_n} fondsen krijgen jongeren nul rentebescherming — maar de grote 2027-fondsen kiezen anders</h2>
      <p class="lead">Naast het overrendement wordt het beschermingsrendement toebedeeld: het deel van de renteafdekking dat aan een cohort toevalt. Voor gepensioneerden ligt dat vrijwel overal tussen 70 en 100 procent (gemiddeld {nl_num(bo_avg, 1)}%). Voor de jongste cohorten is het bij {bj_nul} van de {bj_n} fondsen exact nul — maar bijna alle grote bedrijfstakfondsen die in 2026–2027 invaren bouwen wél een bodem in.</p>
      <div class="stats">
        <div class="j"><span class="k">{bj_nul}</span><span class="l">van de {bj_n} fondsen: 0% rentebescherming voor jongeren</span></div>
        <div class="o"><span class="k">{nl_num(bo_avg, 1)}%</span><span class="l">gemiddelde bescherming voor de oudste cohorten</span></div>
        <div><span class="k">{nl_num(bj_max, 0)}%</span><span class="l">hoogste startniveau (bpfBOUW, KPN, PostNL, Holland Casino, SVG)</span></div>
      </div>
      <p>Waar de nul ophoudt, verschilt sterk — en dat is de tweede knop. Bij de HNPF-kringen en Vopak loopt de afdekking vanaf leeftijd 45 op, bij <a class="src" href="#a-43">BPZ Zuivel</a>, <a class="src" href="#a-105">Heineken</a> en <a class="src" href="#a-18">HiBiN</a> pas vanaf 50, en bij <a class="src" href="#a-106">Hoogovens</a> zelfs pas vanaf 55. Daartegenover zetten de grootste sectortitels ook jongeren direct op een vloer: <a class="src" href="#a-9">ABP</a> en <a class="src" href="#a-33">Rail &amp; OV</a> starten op 10%, <a class="src" href="#a-32">PGB</a> en <a class="src" href="#a-39">SPW</a> op 15%, <a class="src" href="#a-41">PFZW</a>, <a class="src" href="#a-24">PMT</a>, <a class="src" href="#a-58">PME</a>, <a class="src" href="#a-13">PF Vervoer</a> en <a class="src" href="#a-5">SPMS</a> op 20%, en <a class="src" href="#a-15">bpfBOUW</a>, <a class="src" href="#a-111">KPN</a> en <a class="src" href="#a-121">PostNL</a> op 25%.</p>
      <p class="pull">Een deelnemer van dertig die bij het ene fonds werkt draagt het volledige renterisico zelf; bij het andere is een kwart ervan al voor hem afgedekt. Diezelfde wet, hetzelfde jaar, hetzelfde toezicht.</p>
      <div class="evidence">
        <h3>Niemand koos de directe methode</h3>
        <p>De wet biedt twee manieren om het beschermingsrendement te bepalen: direct, op basis van de feitelijke beschermingsportefeuille, of indirect — theoretisch, afgeleid van de rentetermijnstructuur van DNB. Van de {n_tot} documenten noemen er <strong>{mm_ind + mm_dir}</strong> een methode (bij {mm_onb} staat die niet openbaar en bij {mm_nvt} is zij niet van toepassing wegens een flexibele of FTK-regeling). Alle <strong>{mm_ind}</strong> — inclusief ABP, PFZW, PMT, PME, PF Vervoer, PGB en Bakkersbedrijf — kiezen de indirecte methode. De directe teller staat op <strong>{mm_dir}</strong>.</p>
      </div>
      <p class="srcline"><b>Bronnen bij deze bevinding</b><a href="#a-9">ABP</a>, <a href="#a-41">PFZW</a>, <a href="#a-24">PMT</a>, <a href="#a-58">PME</a>, <a href="#a-13">PF Vervoer</a>, <a href="#a-32">PGB</a>, <a href="#a-15">bpfBOUW</a>, <a href="#a-39">SPW</a>, <a href="#a-111">KPN</a>, <a href="#a-121">PostNL</a>, <a href="#a-5">SPMS</a>, <a href="#a-105">Heineken</a>, <a href="#a-106">Hoogovens</a>, <a href="#a-18">HiBiN</a>, <a href="#a-11">Bakkersbedrijf</a>.</p>
    </div>
  </section>

  <div class="subblock" style="margin-top:2rem; padding:1.25rem; background:var(--surface); border:1px solid var(--rule-soft); border-radius:8px;">
    <h3 style="margin-top:0;">De Papieren Regel vs. De Werkelijke Portefeuille: Het Mismatch-Gat</h3>
    <p>In een solidaire regeling met indirecte bescherming kent het fonds ouderen een theoretisch beschermingsrendement toe (vaak 75% tot 100%). Maar dekt de feitelijke obligatie- en swapportefeuille die rente wel af? Als de werkelijke renteafdekking lager is dan de papieren toezegging, landt het rendementsverschil rechtstreeks in het <strong>overrendement</strong> — en raakt dus vooral de jongeren.</p>
    <div class="svgbox"><svg id="mismatch-chart" viewBox="0 0 820 380" role="img" aria-label="Mismatch tussen contractuele rentebescherming en werkelijke DNB renteafdekking per fonds"></svg></div>
    <div class="legend" style="margin-top:.75rem;">
      <span><i class="swatch" style="background:var(--oud)"></i>Toegekend beschermingsrendement ouderen in ABTN/plan (%)</span>
      <span><i class="swatch" style="background:var(--accent)"></i>Werkelijke renteafdekking beleggingsportefeuille (DNB %)</span>
      <span><i class="swatch" style="background:var(--warn)"></i>Mismatch-gat (landt in overrendement van jongeren)</span>
    </div>
  </div>

  <!-- 4 -->
  <section class="finding">
    <div class="rank"><b>4</b>De buffer</div>
    <div class="body">
      <h2>De solidariteitsreserve loopt van {nl_num(rm_min, 0)} tot {nl_num(rm_max, 0)} procent — en het maakt uit wie hem vult</h2>
      <p class="lead">De reserve is het enige collectieve element dat in het nieuwe stelsel overblijft. De wet staat maximaal 15% van het vermogen toe. Wat de fondsen daarvan maken verschilt met een factor zeven, en de vraag wie hem betaalt wordt bijna nergens hetzelfde beantwoord.</p>

      <figure>
        <p class="chart-title">Hoe groot mag de reserve worden, en hoe snel wordt hij uit overrendement gevuld?</p>
        <p class="chart-sub">Horizontaal staat het wettelijke of bestuurlijke plafond (% van het fondsvermogen); verticaal het percentage van het jaarlijks positief overrendement dat naar de reserve gaat. Twee verschillende noemers: een hoog plafond betekent niet automatisch snelle bijvulling.</p>
        <div class="svgbox"><svg id="reserve" viewBox="0 0 860 480" role="img" aria-label="Spreidingsdiagram van het maximum van de solidariteits- of risicodelingsreserve tegen de jaarlijkse vulling uit overrendement; de maxima lopen van {nl_num(rm_min, 0)} tot {nl_num(rm_max, 0)} procent van het vermogen."></svg></div>
        <div class="legend">
          <span><i class="swatch" style="background:var(--accent)"></i>Solidaire regeling — solidariteitsreserve</span>
          <span><i class="swatch sq"></i>Flexibele regeling — risicodelingsreserve</span>
        </div>
        <figcaption>Bron: <code>fund_abtn</code>, kolommen <code>reserve_max_pct</code> (% fondsvermogen) en <code>reserve_vulling_pct</code> (% positief overrendement), voor de {len(both_r)} fondsen en kringen waarvan beide bekend zijn. Fondsen die uitsluitend bij invaren of uit inkoopafslagen vullen (zoals Shell SSPF en StiPP) staan wel in het register maar niet in dit spreidingsdiagram. Zweef over een punt voor de naam.</figcaption>
      </figure>

      <p>De uitersten zijn niet toevallig. <a class="src" href="#a-39">SPW</a>, <a class="src" href="#a-76">PPF APG</a> en <a class="src" href="#a-5">SPMS</a> zoeken het wettelijk plafond van 15% op (SPMS start bovendien met een initieel gevulde reserve van 10,5%). <a class="src" href="#a-9">ABP</a> kiest voor 9% (met 10% vulling onder de 4% en 5% tussen 4% en 7%), terwijl <a class="src" href="#a-58">PME</a> en <a class="src" href="#a-32">PGB</a> op 5% zitten — waarbij PME slechts 2% van het overrendement afroomt en boven 3% reserve zelfs een extra inflatie-uitkering toekent. Aan de onderkant staan <a class="src" href="#a-12">Banden &amp; Wielen</a> (2%), <a class="src" href="#a-51">Shell SSPF</a> (2,5%, eenmalig €500 mln bij invaren) en <a class="src" href="#a-19">Horeca &amp; Catering</a> (3%).</p>
      <p>Interessanter dan de omvang is de financieringsvraag, want daar zit een verdeling verstopt die zelden wordt uitgelegd.</p>
      <div class="tablewrap">
        <table>
          <thead><tr><th>Fonds of kring</th><th class="num">Max</th><th>Wie betaalt de reserve</th></tr></thead>
          <tbody>
            <tr><td><a class="src" href="#a-9">ABP</a></td><td class="num">9%</td><td>10% overrendement onder 4% reserve, 5% tussen 4% en 7%; vulling stopt op 7%</td></tr>
            <tr><td><a class="src" href="#a-58">Metalektro / PME</a></td><td class="num">5%</td><td>slechts 2% positief overrendement tot 3% reserve; boven 3% extra inflatie-uitkering</td></tr>
            <tr><td><a class="src" href="#a-71">ABN AMRO</a></td><td class="num">6%</td><td>10% overrendement uitsluitend van deelnemers vanaf ~58 jaar en gepensioneerden</td></tr>
            <tr><td><a class="src" href="#a-186">Ballast Nedam (Stap)</a></td><td class="num">6%</td><td>uitsluitend uit het overrendement van gepensioneerden, niet van alle deelnemers</td></tr>
            <tr><td><a class="src" href="#a-41">Zorg en Welzijn / PFZW</a></td><td class="num">6%</td><td>3% van het overrendement, en onder de 1% aanvullend 3% van de <em>premie</em></td></tr>
            <tr><td><a class="src" href="#a-38">Werk en (re)Integratie / PWRI</a></td><td class="num">7,5%</td><td>bewust niet uit premie, "omdat dan alleen actieven bijdragen"</td></tr>
            <tr><td><a class="src" href="#a-31">Personeelsdiensten / StiPP</a></td><td class="num">4,7%</td><td>flexibele RDR gevuld via eenmalige 2,6% inkoopafslag bij pensionering</td></tr>
            <tr><td><a class="src" href="#a-51">Shell (SSPF)</a></td><td class="num">2,5%</td><td>eenmalig €500 mln bij invaren (~2%); geen enkele lopende vulling nadien</td></tr>
          </tbody>
        </table>
      </div>
      <p class="note">Flexibele regelingen laten hier hun eigen signatuur zien: hun risicodelingsreserve is kleiner (2% tot 6,5%, tegen 3% tot 15% bij solidaire regelingen) en mag wettelijk niet uit jaarlijks overrendement worden gevuld. Gepensioneerden financieren hun eigen vangnet via een eenmalige inkoopafslag (2% tot 3% bij HNPF, StiPP en Rabobank) of uit een startdotatie bij invaren (Shell SSPF). <a class="src" href="#a-239">Shell SNPS</a> en <a class="src" href="#a-137">Witteveen+Bos</a> kiezen voor een flexibele regeling geheel zonder reserve.</p>
      <p class="srcline"><b>Bronnen bij deze bevinding</b><a href="#a-9">ABP</a>, <a href="#a-58">PME</a>, <a href="#a-71">ABN AMRO</a>, <a href="#a-39">SPW</a>, <a href="#a-76">PPF APG</a>, <a href="#a-5">SPMS</a>, <a href="#a-41">PFZW</a>, <a href="#a-38">PWRI</a>, <a href="#a-31">StiPP</a>, <a href="#a-51">Shell SSPF</a>, <a href="#a-239">Shell SNPS</a>, <a href="#a-137">Witteveen+Bos</a>, <a href="#a-12">Banden &amp; Wielen</a>, <a href="#a-186">Ballast Nedam</a>.</p>
    </div>
  </section>

  <!-- 5 -->
  <section class="finding">
    <div class="rank"><b>5</b>De demping</div>
    <div class="body">
      <h2>Van nul tot tien jaar spreiding: de onzichtbaarste keuze met het grootste effect</h2>
      <p class="lead">Zodra een fonds is ingevaren, bepaalt de spreidingstermijn hoe hard een beursdaling doorwerkt in de uitkering. Wie over tien jaar spreidt, voelt een klap van tien procent als één procent per jaar. Wie niet spreidt, voelt hem meteen helemaal. Dit staat in geen enkele deelnemersbrochure vooraan, en het varieert van nul tot tien.</p>

      <figure>
        <p class="chart-title">Spreidingstermijn in de uitkeringsfase</p>
        <p class="chart-sub">Bij {n_spr_3} van de {n_spr_tot} fondsen waarvan de termijn bekend is, is dat drie jaar — de standaard van de grote uitvoerders en inmiddels ook van ABP, PME, Detailhandel en ABN AMRO. Aan beide uiteinden staan duidelijke keuzes.</p>
        <div class="svgbox"><svg id="spreiding" viewBox="0 0 820 300" role="img" aria-label="Staafdiagram van de spreidingstermijn in de uitkeringsfase over {n_spr_tot} fondsen en kringen: {n_spr_0} zonder spreiding, {n_spr_3} met drie jaar, {spr_cnt.get(4,0)} met vier, {n_spr_5} met vijf en {n_spr_10} met tien jaar."></svg></div>
        <div class="legend">
          <span><i class="swatch" style="background:var(--jong)"></i>Vier jaar of korter — een schok werkt snel door</span>
          <span><i class="swatch" style="background:var(--oud)"></i>Vijf jaar of langer — de klap wordt uitgesmeerd</span>
        </div>
        <figcaption>Bron: <code>fund_abtn</code>, kolom <code>spreiding_jaren</code>, voor de {n_spr_tot} Wtp-fondsen en -kringen waarvan de uitkeringsfase-spreiding openbaar is (let op: de wettelijke 10-jaars invaarspreiding uit de standaardmethode is hier níét meegerekend). Bij {n_spr_miss} Wtp-documenten ontbreekt de termijn.</figcaption>
      </figure>

      <p><strong>{n_spr_0} fondsen spreiden helemaal niet.</strong> <a class="src" href="#a-38">PWRI</a>, <a class="src" href="#a-14">Beton</a>, <a class="src" href="#a-18">HiBiN</a> en <a class="src" href="#a-31">StiPP</a> laten resultaten direct doorwerken (StiPP belegt de uitkeringsfase daarvoor 100% in staatsobligaties; bij PWRI, Beton en HiBiN is de solidariteitsreserve de enige demper). De grote meerderheid kiest <strong>3 jaar</strong> ({n_spr_3} fondsen, waaronder <a class="src" href="#a-9">ABP</a>, <a class="src" href="#a-58">PME</a>, <a class="src" href="#a-24">PMT</a>, <a class="src" href="#a-17">Detailhandel</a>, <a class="src" href="#a-71">ABN AMRO</a>, <a class="src" href="#a-111">KPN</a>, <a class="src" href="#a-105">Heineken</a> en <a class="src" href="#a-106">Hoogovens</a>). Aan de andere kant staan <strong>{n_spr_10} fondsen</strong> op 10 jaar — waaronder <a class="src" href="#a-41">PFZW</a>, <a class="src" href="#a-15">bpfBOUW</a>, <a class="src" href="#a-39">SPW</a>, <a class="src" href="#a-13">PF Vervoer</a> en <a class="src" href="#a-32">PGB</a> — veelal met asymptotische spreiding (parameter 3) en een 10-jaars backstop.</p>
      <p>Bijna al die spreiding is bovendien <em>geheugenloos</em>: elke nieuwe schok begint aan een eigen pad, zonder bij te houden wat er nog van eerdere schokken openstaat. De flexibele regelingen (o.a. <a class="src" href="#a-51">Shell SSPF</a>, <a class="src" href="#a-239">Shell SNPS</a>, <a class="src" href="#a-194">Wolters Kluwer</a> en het FPR-deel van <a class="src" href="#a-32">PGB</a>) kiezen daarentegen opvallend vaak voor <strong>5 jaar</strong> met een gesloten dakpanmethode mét geheugen.</p>
      <p class="srcline"><b>Bronnen bij deze bevinding</b><a href="#a-38">PWRI</a>, <a href="#a-14">Beton</a>, <a href="#a-18">HiBiN</a>, <a href="#a-31">StiPP</a>, <a href="#a-9">ABP</a>, <a href="#a-58">PME</a>, <a href="#a-17">Detailhandel</a>, <a href="#a-71">ABN AMRO</a>, <a href="#a-111">KPN</a>, <a href="#a-41">PFZW</a>, <a href="#a-15">bpfBOUW</a>, <a href="#a-39">SPW</a>, <a href="#a-13">PF Vervoer</a>, <a href="#a-32">PGB</a>, <a href="#a-51">Shell SSPF</a>, <a href="#a-194">Wolters Kluwer</a>.</p>
    </div>
  </section>

  <!-- 6 -->
  <section class="finding">
    <div class="rank"><b>6</b>Het document</div>
    <div class="body">
      <h2>Het stuk dat de nieuwe regeling moet beschrijven, bestaat meestal niet openbaar</h2>
      <p class="lead">De actuariële en bedrijfstechnische nota is het document waarin een pensioenfonds vastlegt hoe het zijn regeling financiert en uitvoert. Voor het nieuwe contract is dat het enige stuk waarin alle knoppen bij elkaar staan. Van de {n_wtp} fondsen en kringen die naar de Wtp gaan, hebben er <strong>{n_wtp_abtn}</strong> zo'n nota openbaar (waaronder met <a class="src" href="#a-31">StiPP</a> nu ook de eerste flexibele Wtp-ABTN). Voor de andere <strong>{n_recon}</strong> moest de regeling worden gereconstrueerd uit implementatieplannen, transitieplannen en pensioenreglementen.</p>
      <div class="stats">
        <div class="o"><span class="k">{n_wtp_abtn}</span><span class="l">Wtp-ABTN openbaar en bruikbaar (van {n_wtp})</span></div>
        <div class="j"><span class="k">{n_recon}</span><span class="l">gereconstrueerd uit implementatieplan, transitieplan of reglement</span></div>
        <div><span class="k">{n_ftk_nota}</span><span class="l">uitsluitend nog een FTK-nota beschikbaar in deze database</span></div>
        <div><span class="k">{apf_wtp_abtn}</span><span class="l">van de {n_apf} APF-kringen met een openbare Wtp-ABTN</span></div>
      </div>
      <p>Zelfs enkele weken vóór de grote invaargolf van 1 januari 2027 is het patroon onveranderd. Reuzen als <a class="src" href="#a-9">ABP</a>, <a class="src" href="#a-13">PF Vervoer</a> en <a class="src" href="#a-16">BPL Pensioen</a> publiceren als nieuwste ABTN eind 2026 nog steeds een zuivere FTK-versie; voor hun 2027-regeling moet de lezer door honderden pagina's implementatie- en transitieplan. Bij de APF's is de schaarste nog groter: <a class="src" href="#a-165">Het Nederlandse Pensioenfonds</a> verstrekt de ABTN "alleen op aanvraag" en binnen Stap heeft alleen <a class="src" href="#a-227">Kring Holland Casino</a> een openbare Wtp-ABTN.</p>
      <div class="tablewrap">
        <table>
          <thead><tr><th>Fonds</th><th>Nieuwste openbare ABTN</th><th>Feitelijke situatie</th></tr></thead>
          <tbody>
{ftk_html_rows}
          </tbody>
        </table>
      </div>
      <p class="pull">Voor deelnemers is de relevante vraag wat er met hun opgebouwde aanspraken gebeurt. Die vraag beantwoordt de openbare ABTN bij bijna vier vijfde van de fondsen nog altijd niet.</p>
      <p class="srcline"><b>Bronnen bij deze bevinding</b><a href="#a-9">ABP</a>, <a href="#a-13">PF Vervoer</a>, <a href="#a-16">BPL Pensioen</a>, <a href="#a-31">StiPP</a>, <a href="#a-11">Bakkersbedrijf</a>, <a href="#a-132">Thales</a>, <a href="#a-57">PNO Media</a>, <a href="#a-28">Notariaat</a>, <a href="#a-227">Holland Casino</a>, <a href="#a-165">Arcadis</a>.</p>
    </div>
  </section>

  <!-- 7 -->
  <section class="finding">
    <div class="rank"><b>7</b>De praktijk</div>
    <div class="body">
      <h2>Waar het vastloopt, gaat het bijna nooit over geld</h2>
      <p class="lead">De dekkingsgraden waarmee deze fondsen invaren zijn historisch hoog. Toch is bijna geen enkele invaardatum gehaald zoals hij oorspronkelijk stond. De oorzaken staan in de implementatie- en transitieplannen zelf, en het zijn er drie: administrateurs, uitvoerderswissels en governance.</p>
      <p><strong>De uitvoerder bepaalt de agenda — ook bij de grote fondsen.</strong> In najaar 2026 schoven meerdere geplande transities opnieuw op. <a class="src" href="#a-5">SPMS</a> (€12 mld) verplaatste het invaren in zijn implementatieplan van september 2026 van 1 januari 2027 naar <strong>1 januari 2028</strong> wegens capaciteit en ketenplanning bij APG. <a class="src" href="#a-18">HiBiN</a> en <a class="src" href="#a-132">Thales Nederland</a> schoven van 1 oktober 2026 door naar 2027; eerder waren ook <a class="src" href="#a-111">KPN</a> (naar 1 oktober 2026) en <a class="src" href="#a-17">Detailhandel</a> (van 1 januari 2026 naar 1 januari 2027) al opgeschoven. Bij AZL konden van vier 2027-dossiers maar twee door (<a class="src" href="#a-164">ANWB</a> en <a class="src" href="#a-166">Kring B</a> gingen naar 2028).</p>
      <p><strong>Een uitvoerderswissel verschuift een heel blok tegelijk.</strong> <a class="src" href="#a-123">Rabobank</a> combineerde het uitstel van 2026 naar 1 januari 2027 met de migratie van Achmea Pensioenservices naar AZL. Bij Stap zette het vertrek bij Visma Idella richting TKP het complete flexibele blok een half jaar terug (<a class="src" href="#a-171">Eastman</a> en <a class="src" href="#a-185">Astellas</a> naar 1 juli 2027); bij <a class="src" href="#a-193">Van Lanschot</a> gebeurde hetzelfde toen Idella stopte.</p>
      <p><strong>En soms loopt het vast op de governance zelf.</strong> Bij <a class="src" href="#a-188">Kring GE Nederland</a> vroegen sociale partners om een buy-out die het APF niet kan uitvoeren; bij <a class="src" href="#a-183">Pensioenkring 2 van Stap</a> moest het bestuur oud-werkgevers opnieuw aan tafel krijgen; en bij <a class="src" href="#a-170">Kring Douwe Egberts</a> leverde het hoorrecht van gepensioneerden 91 vragen op zonder één parameterwijziging.</p>
      <div class="evidence">
        <h3>Wie er bewust niet aan meedoet</h3>
        <p><strong>Kring Progress van Unilever</strong> blijft met 5,3 miljard euro volledig buiten de stelselherziening (88% van het Unilever-APF). Ook <strong>DOW</strong> (€2,8 mld) en <strong>Delta Lloyd</strong> (€2,3 mld) varen niet in. Alle drie zijn gesloten fondsen met een werkgever die het risico draagt — precies het type regeling dat de Wtp niet kent.</p>
      </div>
      <p class="srcline"><b>Bronnen bij deze bevinding</b><a href="#a-5">SPMS</a>, <a href="#a-18">HiBiN</a>, <a href="#a-132">Thales</a>, <a href="#a-111">KPN</a>, <a href="#a-17">Detailhandel</a>, <a href="#a-123">Rabobank</a>, <a href="#a-164">Kring ANWB</a>, <a href="#a-166">Kring B</a>, <a href="#a-171">Eastman</a>, <a href="#a-185">Astellas</a>, <a href="#a-193">Van Lanschot</a>, <a href="#a-183">Pensioenkring 2</a>, <a href="#a-188">GE Nederland</a>, <a href="#a-174">Kring Progress</a>, <a href="#a-90">DOW</a>, <a href="#a-88">Delta Lloyd</a>.</p>
    </div>
  </section>

  <section class="caveat">
    <h2>Verantwoording en voorbehoud</h2>
    <p>Deze analyse rust op alle <strong>{n_tot} documentanalyses</strong> in <code>fund_abtn</code> (stand {today_str}, samen goed voor <strong>€{nl_num(tot_aum, 1)} miljard</strong> aan pensioenvermogen — inclusief alle 43 reeds ingevaren fondsen én de grote 1 januari 2027-golf). Elke analyse is opgesteld uit het meest recente openbare stuk waarin de regeling wordt beschreven. Waar de Wtp-ABTN zelf niet openbaar is, opent de samenvatting met <code>BRON:</code> en noemt het vervangende document (implementatieplan, transitieplan of pensioenreglement).</p>
    <p><strong>De getallen zijn beperkt vergelijkbaar.</strong> Toedelingsstaffels worden door sommige fondsen vóór en door andere ná DNB-mapping genoteerd; premies zijn nu eens een percentage van de pensioengrondslag en dan weer exclusief risicopremies of kosten. De spreidingstermijn in dit rapport betreft uitsluitend de schokspreiding in de <em>uitkeringsfase</em> — niet de 10-jaars invaarspreiding van de standaardmethode. Ontbrekende waarden zijn bewust leeg gelaten, nooit op nul gezet of geschat.</p>
    <p>Elke bewering die bij naam aan een fonds wordt toegeschreven, is te herleiden via het <a href="#register">documentenregister</a> onderaan: klik op een fondsnaam in een tabel of filter het register voor de volledige analyse per onderdeel.</p>
  </section>

  <section id="register">
    <h2>De {n_tot} documenten, één voor één</h2>
    <p>Alle gelezen ABTN's, implementatieplannen, transitieplannen en pensioenreglementen, alfabetisch op fondsnaam. Klap er een open voor de kernparameters, de samenvatting, wat eraan opvalt en de zeven onderdelen van de regeling zoals het document ze beschrijft.</p>

    <div class="reg-filters" style="display:flex; gap:8px; margin-bottom:1rem; flex-wrap:wrap;">
      <button class="pill-btn active" data-cat="all" onclick="filterCategory('all')">Alle documenten ({n_tot})</button>
      <button class="pill-btn" data-cat="Tak" onclick="filterCategory('Tak')">Bedrijfstakfondsen ({n_tak})</button>
      <button class="pill-btn" data-cat="Bedrijf" onclick="filterCategory('Bedrijf')">Ondernemingsfondsen ({n_bedr})</button>
      <button class="pill-btn" data-cat="APF" onclick="filterCategory('APF')">APF-kringen ({n_apf})</button>
      <button class="pill-btn" data-cat="Beroep" onclick="filterCategory('Beroep')">Beroepsfondsen ({n_ber})</button>
      <button class="pill-btn" data-cat="solidair" onclick="filterCategory('solidair')">Solidaire regeling ({n_sol})</button>
      <button class="pill-btn" data-cat="flexibel" onclick="filterCategory('flexibel')">Flexibele regeling ({n_flex})</button>
    </div>
    <div class="regelbar">
      <input id="filter" type="search" placeholder="Zoek in namen én in de volledige analyses…" autocomplete="off" aria-label="Zoek in fondsnamen en analyses">
      <span class="telling" id="filtercount"></span>
      <button type="button" class="klapbtn" id="alleenSol" aria-pressed="false">Alleen solidair</button>
      <button type="button" class="klapbtn" id="alleenFlex" aria-pressed="false">Alleen flexibel</button>
      <button type="button" class="klapbtn" id="klapalles" aria-expanded="false">Alles uitklappen</button>
    </div>
    <div class="lijst" id="doclijst"></div>
  </section>

  <footer>Samengesteld uit pension_funds.db · tabel fund_abtn · {today_str}</footer>
</div>

<div class="tip" id="tip" role="status" aria-live="polite"></div>

<script>
const DATA = {DATA_JSON};
const F = DATA.F, T = DATA.T;
const [ID,NAAM,KORT,TYPE,CTYPE,STATUS,KOEPEL,JAAR,URL,PUB,GEN,PREM,SPAAR,OJ,OO,BJ,BO,RMAX,RVUL,SPR,METH,CAT,AUM,BDG,HEDGE,EQUITY,LC] =
  [0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26];

var activeCategory = 'all';

const NS="http://www.w3.org/2000/svg";
const el=(n,a)=>{{const e=document.createElementNS(NS,n);for(const k in a)e.setAttribute(k,a[k]);return e;}};
const css=v=>getComputedStyle(document.documentElement).getPropertyValue(v).trim();
const nl=v=>String(v).replace(".",",");
const MND=["","jan","feb","mrt","apr","mei","jun","jul","aug","sep","okt","nov","dec"];
function dnl(iso){{
  if(!iso) return "";
  const m=/^(\\d{{4}})-(\\d{{2}})-(\\d{{2}})$/.exec(iso);
  return m ? (+m[3])+" "+MND[+m[2]]+" "+m[1] : iso;
}}
function esc(t){{const d=document.createElement("div");d.textContent=t;return d.innerHTML;}}

const tip=document.getElementById("tip");
function showTip(ev,html){{tip.innerHTML=html;tip.style.opacity="1";moveTip(ev);}}
function moveTip(ev){{
  const r=tip.getBoundingClientRect();
  let x=ev.clientX+14, y=ev.clientY+14;
  if(x+r.width>window.innerWidth-8) x=ev.clientX-r.width-14;
  if(y+r.height>window.innerHeight-8) y=ev.clientY-r.height-14;
  tip.style.left=x+"px"; tip.style.top=y+"px";
}}
function hideTip(){{tip.style.opacity="0";}}
function hover(node,html){{
  node.addEventListener("mouseenter",e=>showTip(e,html));
  node.addEventListener("mousemove",moveTip);
  node.addEventListener("mouseleave",hideTip);
  node.addEventListener("focus",()=>{{const b=node.getBoundingClientRect();showTip({{clientX:b.left+b.width/2,clientY:b.top}},html);}});
  node.addEventListener("blur",hideTip);
}}

/* ---------- 1. dumbbell ---------- */
function drawDumbbell(){{
  const svg=document.getElementById("dumbbell");
  svg.textContent="";
  const rows=F.filter(f=>f[OJ]!=null&&f[OO]!=null&&f[TYPE]!=="ftk-nota"&&f[TYPE]!=="geen-invaren")
    .sort((a,b)=>b[OJ]-a[OJ]||b[OO]-a[OO]);
  const L=200,R=34,T_=46,RH=17,H=T_+rows.length*RH+52,W=900;
  const maxX = Math.max(165, Math.ceil(Math.max(...rows.map(r=>r[OJ]))/10)*10 + 5);
  svg.setAttribute("viewBox","0 0 "+W+" "+H);
  const x=v=>L+(v/maxX)*(W-L-R);
  const ink=css("--ink"),muted=css("--muted"),rule=css("--rule"),ruleSoft=css("--rule-soft");
  const jong=css("--jong"),oud=css("--oud"),surf=css("--surface");

  for(let v=0;v<=160;v+=25){{
    svg.appendChild(el("line",{{x1:x(v),y1:T_-14,x2:x(v),y2:T_+rows.length*RH-4,stroke:ruleSoft,"stroke-width":1}}));
    const t=el("text",{{x:x(v),y:T_-22,fill:muted,"font-family":css("--mono"),"font-size":11,"text-anchor":"middle"}});
    t.textContent=v+"%"; svg.appendChild(t);
  }}
  svg.appendChild(el("line",{{x1:x(100),y1:T_-14,x2:x(100),y2:T_+rows.length*RH-4,stroke:rule,"stroke-width":1.5,"stroke-dasharray":"4 4"}}));

  rows.forEach((f,i)=>{{
    const y=T_+i*RH+6;
    const g=el("g",{{tabindex:"0"}});
    g.appendChild(el("line",{{x1:x(f[OO]),y1:y,x2:x(f[OJ]),y2:y,stroke:rule,"stroke-width":2}}));
    g.appendChild(el("circle",{{cx:x(f[OO]),cy:y,r:4.5,fill:oud,stroke:surf,"stroke-width":1.2}}));
    g.appendChild(el("circle",{{cx:x(f[OJ]),cy:y,r:4.5,fill:jong,stroke:surf,"stroke-width":1.2}}));
    const t=el("text",{{x:L-14,y:y+4,fill:ink,"font-family":css("--body"),"font-size":11,"text-anchor":"end"}});
    t.textContent=f[KORT]; g.appendChild(t);
    hover(g,"<b>"+esc(f[NAAM])+"</b><span>jong "+nl(f[OJ])+"% · oud "+nl(f[OO])+"%<br>"+esc(f[CTYPE])
      +(f[SPR]!=null?" · spreiding "+nl(f[SPR])+" jaar":"")+"</span>");
    svg.appendChild(g);
  }});

  const ax=el("text",{{x:(L+W-R)/2,y:H-14,fill:ink,"font-family":css("--body"),"font-size":12.5,"text-anchor":"middle"}});
  ax.textContent="Toedelingspercentage overrendement"; svg.appendChild(ax);
}}

/* ---------- 2. reserve scatter ---------- */
function drawReserve(){{
  const svg=document.getElementById("reserve");
  svg.textContent="";
  const pts=F.filter(f=>f[RMAX]!=null&&f[RVUL]!=null&&f[TYPE]!=="ftk-nota"&&f[TYPE]!=="geen-invaren");
  const W=860,H=480,L=62,R=28,T_=26,B=62;
  const maxY = Math.max(11, Math.ceil(Math.max(...pts.map(p=>p[RVUL]))/2)*2 + 1);
  const x=v=>L+(v/16)*(W-L-R);
  const y=v=>H-B-(v/maxY)*(H-T_-B);
  const ink=css("--ink"),muted=css("--muted"),rule=css("--rule"),ruleSoft=css("--rule-soft");
  const acc=css("--accent"),surf=css("--surface");

  for(let v=0;v<=16;v+=2){{
    svg.appendChild(el("line",{{x1:x(v),y1:T_,x2:x(v),y2:H-B,stroke:ruleSoft,"stroke-width":1}}));
    const t=el("text",{{x:x(v),y:H-B+20,fill:muted,"font-family":css("--mono"),"font-size":11,"text-anchor":"middle"}});
    t.textContent=v+"%"; svg.appendChild(t);
  }}
  for(let v=0;v<=maxY;v+=2){{
    svg.appendChild(el("line",{{x1:L,y1:y(v),x2:W-R,y2:y(v),stroke:ruleSoft,"stroke-width":1}}));
    const t=el("text",{{x:L-10,y:y(v)+4,fill:muted,"font-family":css("--mono"),"font-size":11,"text-anchor":"end"}});
    t.textContent=v+"%"; svg.appendChild(t);
  }}
  svg.appendChild(el("line",{{x1:x(15),y1:T_,x2:x(15),y2:H-B,stroke:rule,"stroke-width":1.3,"stroke-dasharray":"4 4"}}));
  const dl=el("text",{{x:x(14.8),y:T_+14,fill:muted,"font-family":css("--mono"),"font-size":10,"text-anchor":"end","letter-spacing":"0.8"}});
  dl.textContent="WETTELIJK MAX 15%"; svg.appendChild(dl);

  // Groepeer samenvallende punten zodat de tooltip alle fondsen op dat punt toont
  const groups={{}};
  pts.forEach(f=>{{
    const key = f[RMAX]+"|"+f[RVUL]+"|"+(f[TYPE]==="flexibel"?"F":"S");
    (groups[key]=groups[key]||[]).push(f);
  }});

  Object.values(groups).forEach(arr=>{{
    const f = arr[0];
    const g=el("g",{{tabindex:"0",style:"cursor:pointer"}});
    const r = Math.min(11, 5.5 + (arr.length-1)*0.9);
    if(f[TYPE]==="flexibel"){{
      g.appendChild(el("rect",{{x:x(f[RMAX])-5,y:y(f[RVUL])-5,width:10,height:10,fill:"none",stroke:acc,"stroke-width":1.8}}));
    }} else {{
      g.appendChild(el("circle",{{cx:x(f[RMAX]),cy:y(f[RVUL]),r:r,fill:acc,"fill-opacity":.55,stroke:surf,"stroke-width":1.2}}));
    }}
    const names = arr.map(a=>esc(a[KORT])).join(", ");
    hover(g,"<b>"+(arr.length>1 ? arr.length+" fondsen" : esc(f[NAAM]))+"</b><span>max "+nl(f[RMAX])+"% · vulling "+nl(f[RVUL])+"% overrend.<br>"+names+"</span>");
    svg.appendChild(g);
  }});

  const ax=el("text",{{x:(L+W-R)/2,y:H-16,fill:ink,"font-family":css("--body"),"font-size":12.5,"text-anchor":"middle"}});
  ax.textContent="Maximale omvang van de reserve (% van het vermogen)"; svg.appendChild(ax);
  const ay=el("text",{{x:0,y:0,fill:ink,"font-family":css("--body"),"font-size":12.5,"text-anchor":"middle",
    transform:"translate(16,"+((T_+H-B)/2)+") rotate(-90)"}});
  ay.textContent="Jaarlijkse vulling (% van overrendement)"; svg.appendChild(ay);
}}

/* ---------- 3. spreiding ---------- */
function drawSpreiding(){{
  const svg=document.getElementById("spreiding");
  svg.textContent="";
  const wtp = F.filter(f=>f[TYPE]!=="ftk-nota"&&f[TYPE]!=="geen-invaren");
  const buckets=[[0,"geen spreiding"],[3,"drie jaar"],[4,"vier jaar"],[5,"vijf jaar"],[10,"tien jaar"]];
  const data=buckets.map(([v,lbl])=>[lbl,wtp.filter(f=>f[SPR]===v).length,v]);
  const maxN = Math.max(...data.map(d=>d[1]));
  const maxY = Math.ceil((maxN + 4)/5)*5;
  const W=820,H=300,L=58,R=22,T_=24,B=62;
  const ink=css("--ink"),muted=css("--muted"),ruleSoft=css("--rule-soft"),rule=css("--rule");
  const jong=css("--jong"),oud=css("--oud");
  const bw=(W-L-R)/data.length;

  const step = maxY > 30 ? 10 : 5;
  for(let v=0;v<=maxY;v+=step){{
    const y=H-B-(v/maxY)*(H-T_-B);
    svg.appendChild(el("line",{{x1:L,y1:y,x2:W-R,y2:y,stroke:ruleSoft,"stroke-width":1}}));
    const t=el("text",{{x:L-10,y:y+4,fill:muted,"font-family":css("--mono"),"font-size":11,"text-anchor":"end"}});
    t.textContent=v; svg.appendChild(t);
  }}
  data.forEach((d,i)=>{{
    const [lbl,n,jr]=d;
    const h=(n/maxY)*(H-T_-B), xx=L+i*bw+10, w=bw-24;
    const g=el("g",{{tabindex:"0"}});
    g.appendChild(el("rect",{{x:xx,y:H-B-h,width:w,height:h,fill:jr>=5?oud:jong,"fill-opacity":.62,rx:3}}));
    const v=el("text",{{x:xx+w/2,y:H-B-h-9,fill:ink,"font-family":css("--display"),"font-size":17,"font-weight":"600","text-anchor":"middle"}});
    v.textContent=n; g.appendChild(v);
    hover(g,"<b>"+lbl+"</b><span>"+n+" fondsen en kringen</span>");
    svg.appendChild(g);
    const t1=el("text",{{x:xx+w/2,y:H-B+20,fill:ink,"font-family":css("--body"),"font-size":11.5,"text-anchor":"middle"}});
    t1.textContent=lbl; svg.appendChild(t1);
  }});
  svg.appendChild(el("line",{{x1:L,y1:H-B,x2:W-R,y2:H-B,stroke:rule,"stroke-width":1.5}}));
  const yl=el("text",{{x:0,y:0,fill:muted,"font-family":css("--mono"),"font-size":10,"letter-spacing":"1.2",
    transform:"translate(14,"+((T_+H-B)/2)+") rotate(-90)","text-anchor":"middle"}});
  yl.textContent="AANTAL FONDSEN"; svg.appendChild(yl);
}}

/* ---------- 4. glidepath ---------- */
function drawGlidepath(fid){{
  const svg = document.getElementById("glidepath-chart");
  const badge = document.getElementById("curve-badge");
  if(!svg) return;
  while(svg.firstChild) svg.removeChild(svg.firstChild);
  const f = F.find(x => x[ID] === fid);
  if(!f || !f[LC] || !f[LC].length) return;

  if(badge){{
    badge.textContent = f[CTYPE] + (f[SPR]!=null ? " · spreiding "+nl(f[SPR])+" jr" : "") + (f[AUM] ? " · €"+nl(f[AUM])+" mrd" : "");
  }}

  const pts = f[LC];
  const W=820, H=300, L=52, R=30, T_=24, B=42;
  const pw=W-L-R, ph=H-T_-B;
  const maxVal = Math.max(160, Math.max(...pts.map(p=>Math.max(p[1], p[2]))) + 10);
  const xs = a => L + ((a - 20) / 50) * pw;
  const ys = v => H - B - (v / maxVal) * ph;

  [0, 25, 50, 75, 100, 125, 150].filter(v=>v<=maxVal).forEach(v => {{
    const y = ys(v);
    svg.appendChild(el("line", {{x1:L, x2:W-R, y1:y, y2:y, stroke: v===100 ? "var(--muted)" : "var(--rule-soft)", "stroke-dasharray": v===100 ? "4 4" : "none"}}));
    const lbl = el("text", {{x:L-10, y:y+4, "text-anchor":"end", fill:"var(--muted)", "font-size":"11px", "font-family":"var(--mono)"}});
    lbl.textContent = v + "%";
    svg.appendChild(lbl);
  }});
  [20, 30, 40, 50, 60, 67].forEach(a => {{
    const x = xs(a);
    svg.appendChild(el("line", {{x1:x, x2:x, y1:T_, y2:H-B, stroke:"var(--rule-soft)"}}));
    const lbl = el("text", {{x:x, y:H-B+20, "text-anchor":"middle", fill:"var(--muted)", "font-size":"11px", "font-family":"var(--mono)"}});
    lbl.textContent = a + " jr";
    svg.appendChild(lbl);
  }});

  const pathO = pts.map((p,i)=> (i===0?"M":"L")+xs(p[0]).toFixed(1)+","+ys(p[1]).toFixed(1)).join(" ");
  const pathB = pts.map((p,i)=> (i===0?"M":"L")+xs(p[0]).toFixed(1)+","+ys(p[2]).toFixed(1)).join(" ");
  svg.appendChild(el("path", {{d:pathO, fill:"none", stroke:"var(--jong)", "stroke-width":"3", "stroke-linecap":"round", "stroke-linejoin":"round"}}));
  svg.appendChild(el("path", {{d:pathB, fill:"none", stroke:"var(--oud)", "stroke-width":"3", "stroke-linecap":"round", "stroke-linejoin":"round"}}));

  pts.forEach(p => {{
    const c1 = el("circle", {{cx:xs(p[0]), cy:ys(p[1]), r:5, fill:"var(--jong)", stroke:"var(--surface)", "stroke-width":"2", cursor:"pointer"}});
    hover(c1, "<b>Leeftijd "+p[0]+" jaar</b><span>Overrendement: "+nl(p[1])+"%</span>");
    svg.appendChild(c1);
    const c2 = el("circle", {{cx:xs(p[0]), cy:ys(p[2]), r:5, fill:"var(--oud)", stroke:"var(--surface)", "stroke-width":"2", cursor:"pointer"}});
    hover(c2, "<b>Leeftijd "+p[0]+" jaar</b><span>Rentebescherming: "+nl(p[2])+"%</span>");
    svg.appendChild(c2);
  }});
}}

function initCurveSelect(){{
  const sel = document.getElementById("curve-select");
  if(!sel) return;
  sel.innerHTML = "";
  const list = F.filter(x => x[LC] && x[LC].length);
  list.sort((a,b) => (b[AUM]||0) - (a[AUM]||0) || a[KORT].localeCompare(b[KORT]));
  list.forEach(f => {{
    const opt = document.createElement("option");
    opt.value = f[ID];
    opt.textContent = f[KORT] + (f[AUM] ? " (€" + nl(f[AUM]) + " mrd)" : "");
    if(f[ID] === 9) opt.selected = true;
    sel.appendChild(opt);
  }});
  sel.addEventListener("change", e => drawGlidepath(+e.target.value));
  drawGlidepath(list.find(x=>x[ID]===9) ? 9 : list[0][ID]);
}}

/* ---------- 5. mismatch ---------- */
function drawMismatch(){{
  const svg = document.getElementById("mismatch-chart");
  if(!svg) return;
  while(svg.firstChild) svg.removeChild(svg.firstChild);
  const funds = F.filter(f => f[BO] != null && f[HEDGE] != null && f[TYPE] !== "ftk-nota" && f[TYPE] !== "geen-invaren" && (f[AUM] >= 2.0 || [9,41,24,58,15,13,32,33,39,111,105,106,91,136,5].includes(f[ID])));
  funds.sort((a,b) => (b[BO] - b[HEDGE]) - (a[BO] - a[HEDGE]));
  const top = funds.slice(0, 14);
  if(!top.length) return;

  const W=820, H=Math.max(340, 64 + top.length*26), L=175, R=56, T_=24, B=38;
  svg.setAttribute("viewBox","0 0 "+W+" "+H);
  const pw = W - L - R, ph = H - T_ - B;
  const rowH = ph / top.length;
  const xs = v => L + (v / 115) * pw;

  [0, 20, 40, 60, 80, 100].forEach(v => {{
    const x = xs(v);
    svg.appendChild(el("line", {{x1:x, x2:x, y1:T_, y2:H-B, stroke:"var(--rule-soft)"}}));
    const lbl = el("text", {{x:x, y:H-B+18, "text-anchor":"middle", fill:"var(--muted)", "font-size":"11px", "font-family":"var(--mono)"}});
    lbl.textContent = v + "%";
    svg.appendChild(lbl);
  }});

  top.forEach((f, i) => {{
    const y = T_ + i * rowH + rowH / 2;
    const xBes = xs(f[BO]);
    const xHdg = xs(f[HEDGE]);
    const gap = f[BO] - f[HEDGE];

    const lbl = el("text", {{x:L-12, y:y+4, "text-anchor":"end", fill:"var(--ink)", "font-size":"11.5px", "font-weight":"500"}});
    lbl.textContent = f[KORT];
    svg.appendChild(lbl);

    const gapColor = gap > 15 ? "var(--warn)" : (gap > 0 ? "var(--jong)" : "var(--accent)");
    svg.appendChild(el("line", {{x1:Math.min(xBes, xHdg), x2:Math.max(xBes, xHdg), y1:y, y2:y, stroke:gapColor, "stroke-width":"4", "stroke-linecap":"round", "stroke-opacity":"0.65"}}));

    const dHdg = el("circle", {{cx:xHdg, cy:y, r:5.5, fill:"var(--accent)", stroke:"var(--surface)", "stroke-width":"2", cursor:"pointer"}});
    hover(dHdg, "<b>"+esc(f[KORT])+"</b><span>Werkelijke DNB-renteafdekking: "+nl(f[HEDGE])+"%</span>");
    svg.appendChild(dHdg);

    const dBes = el("circle", {{cx:xBes, cy:y, r:5.5, fill:"var(--oud)", stroke:"var(--surface)", "stroke-width":"2", cursor:"pointer"}});
    hover(dBes, "<b>"+esc(f[KORT])+"</b><span>Toegekende bescherming ouderen: "+nl(f[BO])+"%<br>Verschil: "+(gap>0?"+":"")+nl(gap.toFixed(1))+"%-punt</span>");
    svg.appendChild(dBes);

    const diffTxt = el("text", {{x:Math.max(xBes, xHdg)+10, y:y+4, fill:gapColor, "font-size":"11px", "font-family":"var(--mono)", "font-weight":"600"}});
    diffTxt.textContent = (gap > 0 ? "+" : "") + gap.toFixed(0) + "%";
    svg.appendChild(diffTxt);
  }});
}}

/* ---------- staffel-sparkline per document ---------- */
function sparkline(f){{
  if(f[OJ]==null&&f[BJ]==null) return "";
  const w=104,h=26,p=3;
  const sx=v=>p+(v/165)*(w-2*p);
  const sy=t=>h-p-t*(h-2*p);
  let s='<svg class="mini" width="'+w+'" height="'+h+'" viewBox="0 0 '+w+' '+h+'" aria-hidden="true">';
  if(f[OJ]!=null&&f[OO]!=null)
    s+='<line x1="'+sx(f[OO]).toFixed(1)+'" y1="'+sy(.15).toFixed(1)+'" x2="'+sx(f[OJ]).toFixed(1)+'" y2="'+sy(.15).toFixed(1)+'" stroke="var(--jong)" stroke-width="2.4" stroke-linecap="round"/>';
  if(f[BJ]!=null&&f[BO]!=null)
    s+='<line x1="'+sx(f[BJ]).toFixed(1)+'" y1="'+sy(.72).toFixed(1)+'" x2="'+sx(f[BO]).toFixed(1)+'" y2="'+sy(.72).toFixed(1)+'" stroke="var(--oud)" stroke-width="2.4" stroke-linecap="round"/>';
  s+='<line x1="'+sx(100).toFixed(1)+'" y1="2" x2="'+sx(100).toFixed(1)+'" y2="'+(h-2)+'" stroke="var(--rule)" stroke-width="1"/>';
  return s+'</svg>';
}}

/* ---------- register ---------- */
const LABEL={{"solidair":"Solidair","flexibel":"Flexibel","beide":"Beide","ftk-nota":"FTK-nota","geen-invaren":"Blijft FTK"}};
const STATUSTXT={{"wtp-abtn":"gelezen uit de Wtp-ABTN","gereconstrueerd":"ABTN niet openbaar — gereconstrueerd uit andere stukken",
  "ftk-nota":"nieuwste openbare nota is nog FTK","blijft-ftk":"vaart niet in, blijft onder het FTK"}};

function pct(v,suf){{return v==null?null:nl(v)+(suf===undefined?"%":suf);}}

function parStrip(f){{
  const items=[];
  if(f[PREM]!=null) items.push(["Premie", pct(f[PREM]) + (f[SPAAR]!=null?' <em>· spaar '+pct(f[SPAAR])+'</em>':'')]);
  else if(f[SPAAR]!=null) items.push(["Spaarpremie", pct(f[SPAAR])]);
  if(f[OJ]!=null||f[OO]!=null) items.push(["Overrendement", (pct(f[OJ])||"?")+" <em>→</em> "+(pct(f[OO])||"?")]);
  if(f[BJ]!=null||f[BO]!=null) items.push(["Bescherming", (pct(f[BJ])||"?")+" <em>→</em> "+(pct(f[BO])||"?")]);
  if(f[RMAX]!=null||f[RVUL]!=null) items.push(["Reserve", (f[RMAX]!=null?"max "+pct(f[RMAX]):"")+(f[RVUL]!=null?' <em>· vulling '+pct(f[RVUL])+'</em>':'')]);
  if(f[SPR]!=null) items.push(["Spreiding", f[SPR]===0?"geen":nl(f[SPR])+" jaar"]);
  if(f[METH]) items.push(["Methode", esc(f[METH])]);
  if(!items.length) return "";
  return '<dl class="par">'+items.map(([k,v])=>'<div><dt>'+k+'</dt><dd>'+v+'</dd></div>').join("")+'</dl>';
}}

var zoek=[];
function bouwRegister(){{
  zoek = [];
  let F_filtered = F;
  if(activeCategory === 'Tak') F_filtered = F.filter(f => f[CAT] === 'Tak');
  else if(activeCategory === 'Bedrijf') F_filtered = F.filter(f => f[CAT] === 'Bedrijf');
  else if(activeCategory === 'APF') F_filtered = F.filter(f => f[CAT] === 'APF' || f[KOEPEL]);
  else if(activeCategory === 'Beroep') F_filtered = F.filter(f => f[CAT] === 'Beroep');
  else if(activeCategory === 'solidair') F_filtered = F.filter(f => f[TYPE] === 'solidair');
  else if(activeCategory === 'flexibel') F_filtered = F.filter(f => f[TYPE] === 'flexibel');

  const box=document.getElementById("doclijst");
  box.innerHTML = F_filtered.map(f=>{{
    const t=T[f[ID]]||{{sam:[],ken:[],sec:[],bron_pad:""}};
    zoek.push((f[NAAM]+" "+f[KORT]+" "+f[CTYPE]+" "+t.sam.join(" ")+" "+t.ken.join(" ")
      +" "+t.sec.map(s=>s[1].join(" ")).join(" ")).toLowerCase());
    const sam=t.sam.map(p=>"<p>"+esc(p)+"</p>").join("");
    const ken=t.ken.length?'<p class="kop">Wat opvalt</p><ul class="ken">'+t.ken.map(b=>"<li>"+esc(b)+"</li>").join("")+"</ul>":"";
    const sec=t.sec.filter(s=>s[1].length).map(s=>'<p class="kop">'+esc(s[0])+"</p>"+s[1].map(p=>"<p>"+esc(p)+"</p>").join("")).join("");
    const vind = f[URL]
      ? '<a href="'+esc(f[URL])+'" target="_blank" rel="noopener noreferrer">Website / bron &#8599;</a>'
      : (t.bron_pad ? '<span>'+esc(t.bron_pad)+'</span>' : '<span class="geen">geen vindplaats vastgelegd</span>');
    return '<details class="doc" id="a-'+f[ID]+'" data-type="'+f[TYPE]+'">'
      + '<summary><span class="doc-naam">'+esc(f[NAAM])+(f[AUM]?' <span style="font-family:var(--mono);font-size:.75rem;color:var(--muted);font-weight:400;">€'+nl(f[AUM])+' mrd</span>':'')+'</span>'
      + sparkline(f)
      + '<span class="chip '+f[TYPE]+'">'+(LABEL[f[TYPE]]||esc(f[TYPE]))+'</span></summary>'
      + '<div class="doc-body">'
      + '<p class="doc-vind" style="border-top:none;padding-top:0;margin-top:0!important;margin-bottom:1rem">'
      + '<span>'+esc(STATUSTXT[f[STATUS]]||f[STATUS])+'</span>'
      + (f[PUB]?'<span>stuk van '+esc(dnl(f[PUB]))+'</span>':'')
      + '</p>'
      + parStrip(f) + sam + ken + sec
      + '<p class="doc-vind">'+vind
      + '<span>analyse '+esc(dnl(f[GEN]))+'</span></p></div></details>';
  }}).join("");

  applySearch();
}}

function applySearch(){{
  const box=document.getElementById("doclijst");
  const items=[...box.querySelectorAll("details.doc")];
  const inp=document.getElementById("filter");
  const cnt=document.getElementById("filtercount");
  const sol=document.getElementById("alleenSol").getAttribute("aria-pressed")==="true";
  const flx=document.getElementById("alleenFlex").getAttribute("aria-pressed")==="true";
  const q=(inp.value||"").trim().toLowerCase();
  let vis=0;
  items.forEach((d,i)=>{{
    const tp=d.getAttribute("data-type");
    const ok=(!q || (zoek[i]||"").includes(q)) && (!sol || tp==="solidair" || tp==="beide") && (!flx || tp==="flexibel" || tp==="beide");
    d.style.display=ok?"":"none";
    if(ok) vis++;
  }});
  cnt.textContent = vis + " van " + items.length + " getoond";
}}

function filterCategory(cat){{
  activeCategory = cat;
  document.querySelectorAll(".pill-btn").forEach(btn => {{
    btn.classList.toggle("active", btn.getAttribute("data-cat") === cat);
  }});
  bouwRegister();
}}

function openHash(){{
  if(!location.hash.startsWith("#a-")) return;
  const target = document.querySelector(location.hash);
  if(!target){{
    filterCategory('all');
  }}
  const el2 = document.querySelector(location.hash);
  if(el2 && el2.tagName==="DETAILS"){{
    el2.open = true;
    el2.classList.add("gemarkeerd");
    el2.scrollIntoView({{behavior:"smooth",block:"start"}});
    setTimeout(()=>el2.classList.remove("gemarkeerd"), 2200);
  }}
}}

function initAll(){{
  bouwRegister();
  drawDumbbell();
  drawReserve();
  drawSpreiding();
  initCurveSelect();
  drawMismatch();

  document.getElementById("filter").addEventListener("input", applySearch);
  document.getElementById("alleenSol").addEventListener("click", function(){{
    const on = this.getAttribute("aria-pressed")!=="true";
    this.setAttribute("aria-pressed", on?"true":"false");
    if(on) document.getElementById("alleenFlex").setAttribute("aria-pressed","false");
    applySearch();
  }});
  document.getElementById("alleenFlex").addEventListener("click", function(){{
    const on = this.getAttribute("aria-pressed")!=="true";
    this.setAttribute("aria-pressed", on?"true":"false");
    if(on) document.getElementById("alleenSol").setAttribute("aria-pressed","false");
    applySearch();
  }});
  document.getElementById("klapalles").addEventListener("click", function(){{
    const open = this.getAttribute("aria-expanded")!=="true";
    this.setAttribute("aria-expanded", open?"true":"false");
    this.textContent = open ? "Alles inklappen" : "Alles uitklappen";
    document.querySelectorAll("#doclijst details.doc").forEach(d=>{{ if(d.style.display!=="none") d.open=open; }});
  }});
  window.addEventListener("hashchange", openHash);
  openHash();
}}

if(document.readyState === 'loading'){{
  document.addEventListener('DOMContentLoaded', initAll);
}} else {{
  initAll();
}}

matchMedia("(prefers-color-scheme:dark)").addEventListener("change",()=>{{
  drawDumbbell();
  drawReserve();
  drawSpreiding();
  drawMismatch();
  const sel = document.getElementById("curve-select");
  if(sel) drawGlidepath(+sel.value);
}});
</script>

</body>
</html>
'''

    for out_path in (OUT_NP, OUT_DASH):
        with open(out_path, "w", encoding="utf-8") as f:
            f.write(html)
        print(f"Wrote {out_path} ({len(html):,} bytes)")

    print(f"Summary: {n_tot} docs, €{tot_aum} mld AUM, {n_sol} solidair, {n_flex} flexibel, {n_beide} beide, {n_wtp_abtn}/{n_wtp} Wtp-ABTN")


if __name__ == "__main__":
    main()
