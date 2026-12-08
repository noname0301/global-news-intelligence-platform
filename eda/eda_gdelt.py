"""Exploratory data analysis of GDELT 2.0 Events: every export file in data/raw (Events only).

Usage (from the project root; needs pandas + pyarrow, e.g. inside the Spark image):
    python eda/eda_gdelt.py [--raw data/raw] [--lookups data/lookups] > eda/eda_output.txt

    docker run --rm -v "$PWD:/w:ro" -w /w gnip/spark:3.5.9-iceberg1.10.1 python3 eda/eda_gdelt.py

Reads the raw files read-only and prints a text report. Column order follows the GDELT 2.0 Event
codebook (data/schema/events_data_dictionary.md). Sections:
  1 inventory and format   2 keys and duplicates   3 volume   4 time fields and lateness
  5 actors   6 event classification   7 numeric measures   8 geography   9 sources
  10 lookup coverage (codes GDELT uses that the lookup files lack)   11 what Silver's rules would flag
  12 English vs translated feed (when both are present)
Earlier versions analysed a single batch, including the Mentions file; Mentions are out of scope.
"""
from __future__ import annotations

import argparse
import io
import re
import zipfile
from collections import Counter
from pathlib import Path
from urllib.parse import urlparse

import numpy as np
import pandas as pd

GEO_SUFFIXES = ["Type", "Fullname", "CountryCode", "ADM1Code", "ADM2Code", "Lat", "Long", "FeatureID"]
ACTOR_SUFFIXES = ["Code", "Name", "CountryCode", "KnownGroupCode", "EthnicCode",
                  "Religion1Code", "Religion2Code", "Type1Code", "Type2Code", "Type3Code"]
EVENT_COLS = (
    ["GlobalEventID", "Day", "MonthYear", "Year", "FractionDate"]
    + [f"Actor1{s}" for s in ACTOR_SUFFIXES]
    + [f"Actor2{s}" for s in ACTOR_SUFFIXES]
    + ["IsRootEvent", "EventCode", "EventBaseCode", "EventRootCode", "QuadClass",
       "GoldsteinScale", "NumMentions", "NumSources", "NumArticles", "AvgTone"]
    + [f"Actor1Geo_{s}" for s in GEO_SUFFIXES]
    + [f"Actor2Geo_{s}" for s in GEO_SUFFIXES]
    + [f"ActionGeo_{s}" for s in GEO_SUFFIXES]
    + ["DATEADDED", "SOURCEURL"]
)
assert len(EVENT_COLS) == 61
GEOS = ("Actor1Geo", "Actor2Geo", "ActionGeo")

QUAD = {1: "Verbal Cooperation", 2: "Material Cooperation", 3: "Verbal Conflict", 4: "Material Conflict"}
CAMEO_ROOT = {
    "01": "Make public statement", "02": "Appeal", "03": "Express intent to cooperate", "04": "Consult",
    "05": "Engage in diplomatic cooperation", "06": "Engage in material cooperation", "07": "Provide aid",
    "08": "Yield", "09": "Investigate", "10": "Demand", "11": "Disapprove", "12": "Reject",
    "13": "Threaten", "14": "Protest", "15": "Exhibit force posture", "16": "Reduce relations",
    "17": "Coerce", "18": "Assault", "19": "Fight", "20": "Use unconventional mass violence",
}
FILE_RE = re.compile(r"^(\d{14})\.(translation\.)?export\.csv(\.zip)?$", re.IGNORECASE)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def h(title: str) -> None:
    print(f"\n{'=' * 78}\n{title}\n{'=' * 78}")


def pct(n, d) -> str:
    return f"{n:,} ({100 * n / d:.2f}%)" if d else f"{n}"


def file_text(path: Path) -> str:
    if path.suffix.lower() == ".zip":
        with zipfile.ZipFile(path) as zf:
            return zf.read(zf.infolist()[0]).decode("utf-8")
    return path.read_text(encoding="utf-8")


def read_all(raw: Path) -> tuple[pd.DataFrame, pd.DataFrame]:
    """All export files -> (events, per-file inventory). Strings stay strings (CAMEO leading zeros);
    blanks become NA; pyarrow-backed strings keep ~1M rows x 61 columns in memory."""
    frames, inv = [], []
    for p in sorted(raw.iterdir()):
        m = FILE_RE.match(p.name)
        if not m:
            continue
        text = file_text(p)
        lines = [ln for ln in text.split("\n") if ln.strip("\r")]
        bad_fields = sum(1 for ln in lines if ln.rstrip("\r").count("\t") != 60)
        df = pd.read_csv(io.StringIO(text), sep="\t", header=None, names=EVENT_COLS, dtype=str,
                         keep_default_na=False, quoting=3).replace({"": None})
        df = df.astype("string[pyarrow]")
        df["_file_stamp"] = m[1]
        df["_source_set"] = "translingual" if m[2] else "english"
        frames.append(df)
        inv.append({"stamp": m[1], "source_set": df["_source_set"].iat[0] if len(df) else "?",
                    "rows": len(df), "bad_field_count": bad_fields, "bytes": p.stat().st_size,
                    "bytes_unzipped": len(text.encode("utf-8"))})
    return pd.concat(frames, ignore_index=True), pd.DataFrame(inv)


def num(s: pd.Series) -> pd.Series:
    return pd.to_numeric(s, errors="coerce")


def lookup_codes(path: Path, header: bool) -> set[str]:
    rows = [ln.split("\t")[0].strip() for ln in path.read_text(encoding="utf-8").splitlines()
            if ln.strip() and not ln.startswith("#")]
    return set(rows[1:] if header else rows)


# ---------------------------------------------------------------------------
# Sections
# ---------------------------------------------------------------------------

def inventory(ev: pd.DataFrame, inv: pd.DataFrame) -> None:
    h(f"1. INVENTORY AND FORMAT: {len(inv)} files, {len(ev):,} events x 61 columns")
    print("Files by source set:", inv.source_set.value_counts().to_dict())
    stamps = pd.to_datetime(inv.stamp, format="%Y%m%d%H%M%S", utc=True)
    expected = pd.date_range(stamps.min(), stamps.max(), freq="15min")
    missing = expected.difference(stamps)
    print(f"Batch range: {stamps.min():%Y-%m-%d %H:%M} .. {stamps.max():%Y-%m-%d %H:%M} UTC | expected "
          f"{len(expected)} batches, present {stamps.nunique()}, missing {len(missing)}"
          + (f": {[f'{m:%Y-%m-%d %H:%M}' for m in missing[:10]]}" if len(missing) else ""))
    print("Lines with a field count other than 61:", int(inv.bad_field_count.sum()))
    print("Rows per batch:", inv.rows.describe().round(0).to_dict())
    print(f"Size: {inv.bytes.sum() / 1e6:.1f} MB zipped, {inv.bytes_unzipped.sum() / 1e6:.1f} MB unzipped "
          f"(ratio {inv.bytes_unzipped.sum() / inv.bytes.sum():.1f}x); "
          f"{inv.bytes_unzipped.sum() / len(ev):.0f} bytes per event as tab-separated text")
    with pd.option_context("display.max_rows", 100, "display.width", 200):
        prof = pd.DataFrame({"null_pct": (ev[EVENT_COLS].isna().mean() * 100).round(1),
                             "distinct": ev[EVENT_COLS].nunique()})
        print("\nNull % and distinct values per column:\n", prof.to_string())


def keys(ev: pd.DataFrame) -> None:
    h("2. KEYS AND DUPLICATES")
    gid = num(ev.GlobalEventID)
    n = len(ev)
    print("GlobalEventID numeric:", pct(int(gid.notna().sum()), n), "| unique across all files:",
          gid.is_unique, f"| range {int(gid.min()):,}..{int(gid.max()):,}")
    added = num(ev.DATEADDED)
    mono = ev.assign(g=gid, a=added).groupby("_file_stamp").agg(g_min=("g", "min"), g_max=("g", "max"))
    overlap = int((mono.g_min.iloc[1:].values <= mono.g_max.iloc[:-1].values).sum())
    print("ID ranges of consecutive batches overlapping (IDs not strictly increasing by batch):", overlap)
    content = [c for c in EVENT_COLS if c not in ("GlobalEventID", "DATEADDED")]
    print("Same content under different IDs (excl. ID and DATEADDED):", pct(int(ev.duplicated(subset=content).sum()), n))
    print("DATEADDED == file stamp:", pct(int((ev.DATEADDED == ev._file_stamp).sum()), n))
    per_url = ev.groupby("SOURCEURL").size()
    print("Distinct SOURCEURL:", f"{len(per_url):,}", "| events per URL:", per_url.describe().round(2).to_dict())


def volume(ev: pd.DataFrame, inv: pd.DataFrame) -> None:
    h("3. VOLUME (by DATEADDED, UTC)")
    t = pd.to_datetime(ev._file_stamp, format="%Y%m%d%H%M%S", utc=True)
    per_day = t.dt.date.value_counts().sort_index()
    print("Events per day:\n", per_day.to_string())
    print("Per day: mean", f"{per_day.mean():,.0f}", "| min", f"{per_day.min():,}", "| max", f"{per_day.max():,}")
    by_hour = t.dt.hour.value_counts().sort_index() / t.dt.date.nunique()
    print("Mean events per hour of day (UTC):", by_hour.round(0).astype(int).to_dict())
    print(f"Busiest / quietest hour ratio: {by_hour.max() / by_hour.min():.2f}")
    days = pd.Series(per_day.index, index=per_day.index)
    wd = per_day.groupby(pd.to_datetime(days).dt.day_name()).mean().round(0).astype(int)
    print("Mean events per day by weekday (few days per weekday; indicative only):", wd.sort_values().to_dict())
    n_days = t.dt.date.nunique()
    for label, part in [*inv.groupby("source_set"), ("all feeds", inv)]:
        zipped, raw_b = part.bytes.sum() / n_days, part.bytes_unzipped.sum() / n_days
        print(f"Projection ({label}): ~{part.rows.sum() / n_days * 365 / 1e6:.0f}M events/year; "
              f"~{zipped * 365 / 1e9:.1f} GB/year zipped, ~{raw_b * 365 / 1e9:.1f} GB/year unzipped; "
              f"30 GB of unzipped text ~ {30e9 / raw_b:.0f} days")


def time_fields(ev: pd.DataFrame) -> None:
    h("4. TIME FIELDS (Day = event date, DATEADDED = GDELT publication, UTC)")
    n = len(ev)
    day = pd.to_datetime(ev.Day, format="%Y%m%d", errors="coerce", utc=True)
    added = pd.to_datetime(ev.DATEADDED, format="%Y%m%d%H%M%S", errors="coerce", utc=True)
    print("Day unparseable:", int(day.isna().sum()), "| DATEADDED unparseable:", int(added.isna().sum()))
    lag = (added.dt.normalize() - day).dt.days
    bins = [-10**6, -1, 0, 1, 2, 7, 31, 366, 10**6]
    labels = ["future (<0)", "same day", "1 day", "2 days", "3-7 days", "8-31 days", "32-366 days", "> 1 year"]
    dist = pd.cut(lag, bins=bins, labels=labels).value_counts(sort=False)
    print("Report lag (date(DATEADDED) - Day):\n",
          (dist.astype(str) + "  (" + (100 * dist / n).round(2).astype(str) + "%)").to_string())
    print("Distinct Day values:", ev.Day.nunique(), "| min", ev.Day.min(), "| max", ev.Day.max())
    old = ev[lag > 1]
    print("Most common Day values among reports > 1 day late:\n", old.Day.value_counts().head(12).to_string())
    old_day, old_added = day[lag > 31], added[lag > 31]
    same_dom = (old_day.dt.day == old_added.dt.day).mean() if len(old_day) else float("nan")
    print(f"Reports > 31 days late whose Day has the same day-of-month as DATEADDED: {100 * same_dom:.1f}% "
          "(GDELT rounds vague past dates to 'one month / one year earlier')")
    print("MonthYear == Day[:6]:", pct(int((ev.MonthYear == ev.Day.str[:6]).sum()), n),
          "| Year == Day[:4]:", pct(int((ev.Year == ev.Day.str[:4]).sum()), n))
    fd = num(ev.FractionDate) - (num(ev.Year) + day.dt.day_of_year / 365)
    print("FractionDate vs Year + day_of_year/365, max abs diff:", round(float(fd.abs().max()), 4))


def actors(ev: pd.DataFrame) -> None:
    h("5. ACTORS (Actor*CountryCode = CAMEO alpha-3)")
    n = len(ev)
    a1, a2 = ev.Actor1Code.notna(), ev.Actor2Code.notna()
    print("Actor1 present:", pct(int(a1.sum()), n), "| Actor2:", pct(int(a2.sum()), n),
          "| both (dyadic):", pct(int((a1 & a2).sum()), n), "| neither:", pct(int((~a1 & ~a2).sum()), n))
    for c in ["CountryCode", "Type1Code", "KnownGroupCode", "EthnicCode", "Religion1Code", "Type2Code", "Type3Code"]:
        print(f"Actor1{c:15s} present {pct(int(ev['Actor1' + c].notna().sum()), n):>22s} | "
              f"Actor2{c} present {pct(int(ev['Actor2' + c].notna().sum()), n)}")
    print("Top Actor1CountryCode:", ev.Actor1CountryCode.value_counts().head(12).to_dict())
    print("Top Actor1Type1Code:", ev.Actor1Type1Code.value_counts().head(10).to_dict())
    dy = ev.dropna(subset=["Actor1CountryCode", "Actor2CountryCode"])
    cross = dy[dy.Actor1CountryCode != dy.Actor2CountryCode]
    print(f"Country dyads: {pct(len(dy), n)}; cross-border: {pct(len(cross), len(dy))}; "
          f"distinct directed pairs: {cross.groupby(['Actor1CountryCode', 'Actor2CountryCode']).ngroups:,}")
    print("Top cross-border dyads:\n", cross.groupby(["Actor1CountryCode", "Actor2CountryCode"]).size()
          .sort_values(ascending=False).head(12).to_string())


def classification(ev: pd.DataFrame) -> None:
    h("6. EVENT CLASSIFICATION (CAMEO)")
    n = len(ev)
    code, base, root = ev.EventCode.astype(str), ev.EventBaseCode.astype(str), ev.EventRootCode.astype(str)
    print("EventCode with leading zero:", pct(int(code.str.startswith("0").sum()), n),
          "| lengths:", code.str.len().value_counts().sort_index().to_dict())
    bad = sum(1 for c, b, r in zip(code, base, root) if not (c.startswith(b) and b.startswith(r)))
    print("Hierarchy violations (Code !startswith Base !startswith Root):", bad)
    print("Distinct EventCode / Base / Root:", code.nunique(), base.nunique(), root.nunique())
    rc = root.value_counts()
    print("EventRootCode:\n", rc.rename(index=lambda k: f"{k} {CAMEO_ROOT.get(k, '?')}").to_string())
    q = num(ev.QuadClass).map(QUAD).value_counts()
    print("QuadClass:\n", (q.astype(str) + "  (" + (100 * q / n).round(1).astype(str) + "%)").to_string())
    print("IsRootEvent = 1:", pct(int((ev.IsRootEvent == "1").sum()), n))
    g = ev.assign(gs=num(ev.GoldsteinScale)).groupby("EventCode").gs.nunique()
    print("EventCodes with > 1 distinct Goldstein value:", int((g > 1).sum()), "of", len(g))
    print("Root code -> QuadClass mapping consistent:", bool((ev.groupby("EventRootCode").QuadClass.nunique() == 1).all()))


def numeric(ev: pd.DataFrame) -> pd.DataFrame:
    h("7. NUMERIC MEASURES")
    cols = ["GoldsteinScale", "NumMentions", "NumSources", "NumArticles", "AvgTone"]
    m = pd.DataFrame({c: num(ev[c]) for c in cols})
    print(m.describe(percentiles=[.25, .5, .75, .9, .99]).round(2).to_string())
    print("\nSpearman correlations:\n", m.corr(method="spearman").round(2).to_string())
    n = len(m)
    print("\nNumSources <= NumArticles <= NumMentions:",
          pct(int(((m.NumSources <= m.NumArticles) & (m.NumArticles <= m.NumMentions)).sum()), n))
    print("NumMentions == NumArticles:", pct(int((m.NumMentions == m.NumArticles).sum()), n))
    print("Goldstein outside [-10, 10]:", int((m.GoldsteinScale.abs() > 10).sum()),
          "| AvgTone outside [-100, 100]:", int((m.AvgTone.abs() > 100).sum()))
    tone = m.AvgTone
    print(f"AvgTone < -1.5 (negative): {100 * (tone < -1.5).mean():.1f}% | > +1.5 (positive): "
          f"{100 * (tone > 1.5).mean():.1f}% | in between: {100 * tone.between(-1.5, 1.5).mean():.1f}%")
    by_q = m.assign(q=num(ev.QuadClass).map(QUAD)).groupby("q").agg(
        events=("AvgTone", "size"), avg_tone=("AvgTone", "mean"), avg_goldstein=("GoldsteinScale", "mean"),
        avg_articles=("NumArticles", "mean"))
    print("By QuadClass:\n", by_q.round(2).to_string())
    w = m.NumArticles
    print(f"Article-weighted tone: {(m.AvgTone * w).sum() / w.sum():.2f} (unweighted {tone.mean():.2f})")
    return m


def geography(ev: pd.DataFrame) -> None:
    h("8. GEOGRAPHY (*Geo_CountryCode = FIPS 10-4, not ISO)")
    n = len(ev)
    for g in GEOS:
        types = ev[f"{g}_Type"].value_counts().sort_index().to_dict()
        print(f"{g}_Type: {types} | CountryCode present: {pct(int(ev[f'{g}_CountryCode'].notna().sum()), n)}")
    at = num(ev.ActionGeo_Type)
    print("ActionGeo resolution: country", pct(int((at == 1).sum()), n), "| state", pct(int(at.isin([2, 5]).sum()), n),
          "| city", pct(int(at.isin([3, 4]).sum()), n), "| none (0 / blank)", pct(int(((at == 0) | at.isna()).sum()), n))
    lat, lon = num(ev.ActionGeo_Lat), num(ev.ActionGeo_Long)
    print("ActionGeo Lat/Long out of range:", int(((lat.abs() > 90) | (lon.abs() > 180)).sum()))
    print("Top ActionGeo_CountryCode:", ev.ActionGeo_CountryCode.value_counts().head(15).to_dict())
    print("Distinct ActionGeo_CountryCode:", ev.ActionGeo_CountryCode.nunique(),
          "| distinct FeatureID:", f"{ev.ActionGeo_FeatureID.nunique():,}")
    fid = ev.dropna(subset=["ActionGeo_FeatureID"]).groupby("ActionGeo_FeatureID").ActionGeo_Fullname.nunique()
    print("FeatureIDs with > 1 Fullname spelling:", int((fid > 1).sum()))
    nonnum = ev.ActionGeo_FeatureID.dropna()
    nonnum = nonnum[~nonnum.str.fullmatch(r"-?\d+")]
    print("Non-numeric FeatureID:", pct(len(nonnum), n), "e.g.", nonnum.unique()[:8].tolist())


def sources(ev: pd.DataFrame) -> None:
    h("9. SOURCES")
    dom = ev.SOURCEURL.map(lambda u: urlparse(u).netloc.removeprefix("www.") if isinstance(u, str) else None)
    print("Non-http SOURCEURL:", int((~ev.SOURCEURL.fillna("").str.startswith("http")).sum()),
          "| distinct domains:", f"{dom.nunique():,}")
    vc = dom.value_counts()
    print("Top domains:", vc.head(12).to_dict())
    top = vc.cumsum() / vc.sum()
    print("Domains covering 50% / 80% of events:", int((top < .5).sum()) + 1, "/", int((top < .8).sum()) + 1)


def lookup_coverage(ev: pd.DataFrame, lookups: Path) -> None:
    h("10. LOOKUP COVERAGE (codes in the data that the lookup files lack)")
    if not lookups.exists():
        print("data/lookups not found: skipped")
        return
    checks = {
        "EventCode": (lookup_codes(lookups / "CAMEO.eventcodes.txt", True), ["EventCode", "EventBaseCode", "EventRootCode"]),
        "Actor country (CAMEO)": (lookup_codes(lookups / "CAMEO.country.txt", True), ["Actor1CountryCode", "Actor2CountryCode"]),
        "Actor type (CAMEO)": (lookup_codes(lookups / "CAMEO.type.txt", True), ["Actor1Type1Code", "Actor2Type1Code"]),
        "Geo country (FIPS)": (lookup_codes(lookups / "FIPS.country.txt", False), [f"{g}_CountryCode" for g in GEOS]),
    }
    for name, (known, cols) in checks.items():
        for source_set, part in ev.groupby("_source_set"):
            counts: Counter = Counter()
            for c in cols:
                v = part[c].dropna()
                counts.update(v[~v.isin(known)].astype(str).tolist())
            print(f"{name} [{source_set}]: {len(known)} codes in lookup; unknown in data: "
                  + (", ".join(f"{k} ({v})" for k, v in counts.most_common(10)) or "none"))


def silver_flags(ev: pd.DataFrame, m: pd.DataFrame) -> None:
    h("11. WHAT SILVER'S RULES WOULD FLAG (share of events)")
    n = len(ev)
    day = pd.to_datetime(ev.Day, format="%Y%m%d", errors="coerce", utc=True)
    added = pd.to_datetime(ev.DATEADDED, format="%Y%m%d%H%M%S", errors="coerce", utc=True)
    lag = (added.dt.normalize() - day).dt.days
    rules = {
        "is_late (report lag > 1 day)": lag > 1,
        "event_date_far_past (lag > 365 days)": lag > 365,
        "event_date_future": lag < 0,
        "no action location (ActionGeo_Type 0/blank)": (num(ev.ActionGeo_Type) == 0) | ev.ActionGeo_Type.isna(),
        "not dyadic (Actor1 or Actor2 missing)": ev.Actor1Code.isna() | ev.Actor2Code.isna(),
        "tone_category negative (< -1.5)": m.AvgTone < -1.5,
        "conflict (QuadClass 3-4)": num(ev.QuadClass).isin([3, 4]),
    }
    for k, v in rules.items():
        print(f"{k:45s} {pct(int(v.sum()), n)}")


def feeds(ev: pd.DataFrame, m: pd.DataFrame) -> None:
    h("12. ENGLISH vs TRANSLATED FEED")
    sets = ev["_source_set"]
    if sets.nunique() < 2:
        print("Only one feed present:", sets.unique().tolist())
        return
    eng, tra = ev[sets == "english"], ev[sets == "translingual"]
    ids_e, ids_t = set(num(eng.GlobalEventID)), set(num(tra.GlobalEventID))
    print(f"Events: english {len(eng):,} | translingual {len(tra):,} ({100 * len(tra) / len(ev):.1f}% of all)")
    print("GlobalEventID shared between the feeds:", len(ids_e & ids_t),
          "(must be 0: Silver deduplicates on GlobalEventID)")
    print(f"ID ranges: english {min(ids_e):,.0f}..{max(ids_e):,.0f} | translingual {min(ids_t):,.0f}..{max(ids_t):,.0f}")
    urls = set(eng.SOURCEURL.dropna()) & set(tra.SOURCEURL.dropna())
    print("SOURCEURLs appearing in both feeds:", len(urls))
    day = pd.to_datetime(ev.Day, format="%Y%m%d", errors="coerce", utc=True)
    added = pd.to_datetime(ev.DATEADDED, format="%Y%m%d%H%M%S", errors="coerce", utc=True)
    lag = (added.dt.normalize() - day).dt.days
    rows = []
    for label, mask in (("english", sets == "english"), ("translingual", sets == "translingual")):
        q = num(ev.QuadClass[mask])
        at = num(ev.ActionGeo_Type[mask])
        rows.append({"feed": label, "events": int(mask.sum()),
                     "same_day_pct": round(100 * (lag[mask] == 0).mean(), 2),
                     "late_gt_1d_pct": round(100 * (lag[mask] > 1).mean(), 2),
                     "conflict_pct": round(100 * q.isin([3, 4]).mean(), 1),
                     "avg_tone": round(float(m.AvgTone[mask].mean()), 2),
                     "avg_goldstein": round(float(m.GoldsteinScale[mask].mean()), 2),
                     "avg_articles": round(float(m.NumArticles[mask].mean()), 2),
                     "no_location_pct": round(100 * ((at == 0) | at.isna()).mean(), 2),
                     "dyadic_pct": round(100 * (ev.Actor1Code[mask].notna() & ev.Actor2Code[mask].notna()).mean(), 1)})
    print(pd.DataFrame(rows).set_index("feed").to_string())
    for label, part in (("english", eng), ("translingual", tra)):
        top = part.ActionGeo_CountryCode.value_counts(normalize=True).head(10).mul(100).round(1)
        print(f"Top ActionGeo countries ({label}, %):", top.to_dict())
    share = (ev.assign(t=sets == "translingual").dropna(subset=["ActionGeo_CountryCode"])
             .groupby("ActionGeo_CountryCode").agg(events=("t", "size"), translated=("t", "mean")))
    big = share[share.events >= 2000].sort_values("translated", ascending=False)
    print("Share of events from the translated feed, countries with >= 2,000 events (highest first):" + chr(10),
          big.head(12).assign(translated=lambda d: (100 * d.translated).round(1)).to_string())
    dom = tra.SOURCEURL.map(lambda u: urlparse(u).netloc.removeprefix("www.") if isinstance(u, str) else None)
    print("Translated feed: distinct domains", f"{dom.nunique():,}", "| top:", dom.value_counts().head(8).to_dict())


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--raw", type=Path, default=Path("data/raw"))
    ap.add_argument("--lookups", type=Path, default=Path("data/lookups"))
    a = ap.parse_args()
    ev, inv = read_all(a.raw)
    inventory(ev, inv)
    keys(ev)
    volume(ev, inv)
    time_fields(ev)
    actors(ev)
    classification(ev)
    m = numeric(ev)
    geography(ev)
    sources(ev)
    lookup_coverage(ev, a.lookups)
    silver_flags(ev, m)
    feeds(ev, m)


if __name__ == "__main__":
    main()
