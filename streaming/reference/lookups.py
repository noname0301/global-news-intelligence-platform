"""Build the reference (lookup) tables from data/lookups/*.txt. Pure Python, no Spark.

The source files are never edited. Every fix is applied here, so it is visible, reviewed and
reproducible. Each builder returns a list of dicts (one per row); `ref_seed.py` writes them to
Iceberg as lakehouse.ref.<table>.

Findings that drive the fixes (checked against the files and the sample events):
- Files are tab-separated with CRLF line endings. CAMEO files have a header row; FIPS.country.txt
  does not; GEONAMES.countryInfo.txt has '#' comment lines and a '#ISO…' header.
- Duplicate codes: some identical (UIS, srr), some typo variants (wel, WTO), some genuinely
  ambiguous (CEM, bod, moh, mon). Ambiguous codes get a merged label "A / B" and is_ambiguous.
- Event code 044 has corrupted text ("Meet at a Ã’hirdÃ“location").
- CAMEO "country" codes include regions, territories and a city, and some old codes (ROM, TMP).
- FIPS 10-4 codes need GeoNames to map to ISO; a few FIPS-only territories are mapped explicitly.
"""
from __future__ import annotations

import re
from collections import OrderedDict
from pathlib import Path

# ---------------------------------------------------------------------------
# Explicit decisions (reviewed; change here, never in the source files)
# ---------------------------------------------------------------------------

LABEL_OVERRIDES: dict[tuple[str, str], str] = {
    ("CAMEO.eventcodes.txt", "044"): "Meet at a 'third' location",   # corrupted text in source
    # Line 156 of the source fused two entries ("...engagement106:[-5.0] Demand withdrawal"): the
    # 1056 label is cut back here, and 106 is restored by EVENT_CODE_SUPPLEMENT below.
    ("CAMEO.eventcodes.txt", "1056"): "Demand de-escalation of military engagement",
    ("CAMEO.ethnic.txt", "wel"): "Welsh",                          # "Welsch" typo duplicate
    ("CAMEO.knowngroup.txt", "WTO"): "World Trade Organization",    # name-variant duplicate
}

# QuadClass by CAMEO root code. Verified against the data: every event's QuadClass matches.
ROOT_QUADCLASS: dict[str, int] = {
    **{f"{r:02d}": 1 for r in range(1, 6)},     # 01-05 Verbal Cooperation
    **{f"{r:02d}": 2 for r in range(6, 10)},    # 06-09 Material Cooperation
    **{f"{r:02d}": 3 for r in range(10, 15)},   # 10-14 Verbal Conflict
    **{f"{r:02d}": 4 for r in range(15, 21)},   # 15-20 Material Conflict
}

# CAMEO actor "country" codes that are not countries.
CAMEO_REGIONS = {
    "AFR", "ASA", "BLK", "CRB", "CAU", "CFR", "CAS", "CEU", "EIN", "EAF", "EEU", "EUR", "LAM",
    "MEA", "MDT", "NAF", "NMR", "PGS", "SCN", "SAM", "SAS", "SEA", "SAF", "WAF", "WST",
}
CAMEO_TERRITORIES = {"WSB": "PSE", "GZS": "PSE"}          # West Bank, Gaza Strip
CAMEO_CITIES = {"BAG": "IRQ"}                              # Baghdad
CAMEO_LEGACY_ISO3 = {"ROM": "ROU", "TMP": "TLS", "IMY": "IMN", "MTN": "MNE"}

# Codes that GDELT emits but the CAMEO lookup files lack: added as extra rows.
# SSD: South Sudan (independent 2011; CAMEO.country.txt predates it). 78 events on 2026-01-01.
CAMEO_COUNTRY_SUPPLEMENT = {"SSD": "South Sudan"}
# 106: "Demand withdrawal", Goldstein -5.0. Not a separate line in CAMEO.eventcodes.txt or
# CAMEO.goldsteinscale.txt: the source fused it into the 1056 line ("...engagement106:[-5.0]
# Demand withdrawal"), which gives both the label and the score. GDELT's events carry the same
# score. 124 events in 2026-01-01..10 (both feeds).
EVENT_CODE_SUPPLEMENT = {"106": ("Demand withdrawal", -5.0)}

# FIPS codes that GDELT emits but FIPS.country.txt lacks: added as extra rows (name, ISO2).
# RB: alternate FIPS 10-4 code for Serbia (the file and GeoNames use RI). Seen in batch
# 20260101004500, in an event whose other locations are coded RI = Serbia.
# OC: oceans (the file uses OS); GDELT uses it for "Indian Ocean", "Atlantic Ocean" (2026-01-02,
# 6 events). Not a country, so no ISO code, like OS.
# YI: legacy FIPS code of Yugoslavia / Serbia and Montenegro (dissolved 2006), still emitted by GDELT
# (2026-01-03..10, 10 events, e.g. alongside Zemun, Serbia). Mapped as GeoNames maps it: CS / SCG.
FIPS_SUPPLEMENT = {"RB": ("Serbia", "RS"), "OC": ("Oceans", None), "YI": ("Serbia and Montenegro", "CS")}

# FIPS codes that GeoNames does not map, with a clear ISO equivalent.
FIPS_ISO2_OVERRIDES = {
    "GZ": "PS",                                             # Gaza Strip -> Palestine
    "JN": "SJ",                                             # Jan Mayen -> Svalbard and Jan Mayen
    **{c: "UM" for c in ("FQ", "HQ", "DQ", "JQ", "KQ", "MQ", "BQ", "LQ", "WQ")},  # US minor islands
    **{c: "TF" for c in ("BS", "EU", "GO", "JU", "TE")},   # French scattered islands
}

CONTINENTS = {"AF": "Africa", "AN": "Antarctica", "AS": "Asia", "EU": "Europe",
              "NA": "North America", "OC": "Oceania", "SA": "South America"}

_EVENT_CODE_RE = re.compile(r"^\d{2,4}$")
_ISO3_RE = re.compile(r"^[A-Z]{3}$")


# ---------------------------------------------------------------------------
# Reading and generic cleaning
# ---------------------------------------------------------------------------

def read_rows(path: Path, header: bool) -> list[list[str]]:
    """Tab-separated rows with every cell trimmed; blank lines and '#' comments removed."""
    rows = []
    for line in path.read_text(encoding="utf-8").splitlines():  # handles CRLF
        if not line.strip() or line.startswith("#"):
            continue
        rows.append([cell.strip() for cell in line.split("\t")])
    return rows[1:] if header else rows


def code_labels(path: Path, header: bool = True) -> list[dict]:
    """(code, label) file -> unique codes. Overrides first, then exact duplicates collapse,
    then genuinely different labels for one code merge into "A / B" with is_ambiguous."""
    merged: "OrderedDict[str, list[str]]" = OrderedDict()
    for row in read_rows(path, header):
        code, label = row[0], row[1]
        label = LABEL_OVERRIDES.get((path.name, code), label)
        labels = merged.setdefault(code, [])
        if label not in labels:
            labels.append(label)
    return [{"code": c, "label": " / ".join(ls), "is_ambiguous": len(ls) > 1} for c, ls in merged.items()]


def assert_unique(rows: list[dict], key: str, table: str) -> None:
    seen, dups = set(), set()
    for r in rows:
        (dups if r[key] in seen else seen).add(r[key])
    if dups:
        raise ValueError(f"{table}: duplicate {key}: {sorted(dups)}")


# ---------------------------------------------------------------------------
# Table builders
# ---------------------------------------------------------------------------

def geonames(lookup_dir: Path) -> list[dict]:
    out = []
    for r in read_rows(lookup_dir / "GEONAMES.countryInfo.txt", header=False):
        r += [""] * (19 - len(r))
        out.append({"iso2": r[0], "iso3": r[1], "fips": r[3], "name": r[4], "continent": r[8],
                    "equivalent_fips": r[18]})
    return out


def cameo_event_codes(lookup_dir: Path) -> list[dict]:
    goldstein = {r[0]: float(r[1]) for r in read_rows(lookup_dir / "CAMEO.goldsteinscale.txt", True)}
    source = code_labels(lookup_dir / "CAMEO.eventcodes.txt")
    have = {r["code"] for r in source}
    for code, (label, g) in EVENT_CODE_SUPPLEMENT.items():
        if code not in have:
            source.append({"code": code, "label": label, "is_ambiguous": False})
        goldstein.setdefault(code, g)
    rows = []
    for r in sorted(source, key=lambda r: r["code"]):
        code = r["code"]
        if not _EVENT_CODE_RE.match(code):
            raise ValueError(f"cameo_event_codes: bad code {code!r}")
        rows.append({
            "code": code,
            "level": {2: "root", 3: "base", 4: "full"}[len(code)],
            "label": r["label"],
            "is_ambiguous": r["is_ambiguous"],
            "goldstein_scale": goldstein.get(code),
            "root_code": code[:2],
            "base_code": code[:3] if len(code) >= 3 else None,
            "quad_class": ROOT_QUADCLASS.get(code[:2]),
        })
    assert_unique(rows, "code", "cameo_event_codes")
    missing_g = [r["code"] for r in rows if r["goldstein_scale"] is None]
    if missing_g:
        raise ValueError(f"cameo_event_codes: no Goldstein value for {missing_g}")
    out_of_range = [r["code"] for r in rows if not -10 <= r["goldstein_scale"] <= 10]
    if out_of_range:
        raise ValueError(f"cameo_event_codes: Goldstein outside [-10, 10] for {out_of_range}")
    unmapped = sorted({r["root_code"] for r in rows} - set(ROOT_QUADCLASS))
    if unmapped:
        raise ValueError(f"cameo_event_codes: root codes without QuadClass: {unmapped}")
    return rows


def quad_classes(lookup_dir: Path) -> list[dict]:
    rows = [{"quad_class": int(r[0]), "label": r[1], "is_conflict": int(r[0]) in (3, 4),
             "is_material": int(r[0]) in (2, 4)}
            for r in read_rows(lookup_dir / "CAMEO.quadclass.txt", header=True)]
    assert_unique(rows, "quad_class", "quad_classes")
    if sorted(r["quad_class"] for r in rows) != [1, 2, 3, 4]:
        raise ValueError("quad_classes: expected exactly 1, 2, 3, 4")
    return rows


def eventroot_quadclass() -> list[dict]:
    return [{"root_code": k, "quad_class": v} for k, v in sorted(ROOT_QUADCLASS.items())]


def cameo_countries(lookup_dir: Path) -> list[dict]:
    iso3_known = {g["iso3"] for g in geonames(lookup_dir)}
    source = code_labels(lookup_dir / "CAMEO.country.txt")
    have = {r["code"] for r in source}
    source += [{"code": c, "label": label, "is_ambiguous": False}
               for c, label in CAMEO_COUNTRY_SUPPLEMENT.items() if c not in have]
    rows = []
    for r in source:
        code = r["code"]
        if code in CAMEO_REGIONS:
            kind, iso3 = "region", None
        elif code in CAMEO_TERRITORIES:
            kind, iso3 = "territory", CAMEO_TERRITORIES[code]
        elif code in CAMEO_CITIES:
            kind, iso3 = "city", CAMEO_CITIES[code]
        elif code in CAMEO_LEGACY_ISO3:
            kind, iso3 = "country", CAMEO_LEGACY_ISO3[code]
        elif code in iso3_known:
            kind, iso3 = "country", code
        else:
            # Force an explicit decision if the lookup file gains an unknown code.
            raise ValueError(f"cameo_countries: unclassified code {code!r} ({r['label']})")
        rows.append({"code": code, "label": r["label"], "is_ambiguous": r["is_ambiguous"],
                     "kind": kind, "iso3": iso3})
    assert_unique(rows, "code", "cameo_countries")
    bad = [r["code"] for r in rows if not _ISO3_RE.match(r["code"])]
    if bad:
        raise ValueError(f"cameo_countries: bad codes {bad}")
    return rows


def simple_codes(lookup_dir: Path, file_name: str, table: str) -> list[dict]:
    rows = code_labels(lookup_dir / file_name)
    assert_unique(rows, "code", table)
    return rows


def fips_countries(lookup_dir: Path) -> list[dict]:
    geo = geonames(lookup_dir)
    by_fips = {g["fips"]: g for g in geo if g["fips"]}
    by_fips.update({g["equivalent_fips"]: g for g in geo if g["equivalent_fips"] and g["equivalent_fips"] not in by_fips})
    by_iso2 = {g["iso2"]: g for g in geo}
    rows = []
    entries = [tuple(r[:2]) for r in read_rows(lookup_dir / "FIPS.country.txt", header=False)]
    in_file = {code for code, _ in entries}
    supplement = [(code, name) for code, (name, _) in FIPS_SUPPLEMENT.items() if code not in in_file]
    for code, name in entries + supplement:
        if code in FIPS_SUPPLEMENT:
            g = by_iso2.get(FIPS_SUPPLEMENT[code][1])
        elif code in FIPS_ISO2_OVERRIDES:
            g = by_iso2.get(FIPS_ISO2_OVERRIDES[code])
        else:
            g = by_fips.get(code)
        rows.append({"fips": code, "name": name,
                     "iso2": g["iso2"] if g else None, "iso3": g["iso3"] if g else None,
                     "continent": g["continent"] if g else None})
    assert_unique(rows, "fips", "fips_countries")
    return rows


def iso_countries(lookup_dir: Path) -> list[dict]:
    """One row per ISO 3166 country (GeoNames): the country dimension for dashboards and maps.
    Silver's *_country_iso3 columns join to it."""
    rows = [{"iso3": g["iso3"], "iso2": g["iso2"], "name": g["name"], "continent": g["continent"],
             "continent_name": CONTINENTS[g["continent"]]} for g in geonames(lookup_dir)]
    assert_unique(rows, "iso3", "iso_countries")
    bad = [r["iso3"] for r in rows if not _ISO3_RE.match(r["iso3"])]
    if bad:
        raise ValueError(f"iso_countries: bad ISO3 codes {bad}")
    return rows


def build_all(lookup_dir: Path) -> dict[str, list[dict]]:
    """Every reference table, keyed by its Iceberg table name (lakehouse.ref.<name>)."""
    return {
        "cameo_event_codes": cameo_event_codes(lookup_dir),
        "quad_classes": quad_classes(lookup_dir),
        "eventroot_quadclass": eventroot_quadclass(),
        "cameo_countries": cameo_countries(lookup_dir),
        "cameo_actor_types": simple_codes(lookup_dir, "CAMEO.type.txt", "cameo_actor_types"),
        "cameo_known_groups": simple_codes(lookup_dir, "CAMEO.knowngroup.txt", "cameo_known_groups"),
        "cameo_ethnic": simple_codes(lookup_dir, "CAMEO.ethnic.txt", "cameo_ethnic"),
        "cameo_religions": simple_codes(lookup_dir, "CAMEO.religion.txt", "cameo_religions"),
        "fips_countries": fips_countries(lookup_dir),
        "iso_countries": iso_countries(lookup_dir),
    }
