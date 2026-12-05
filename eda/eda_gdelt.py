"""Exploratory data analysis of one GDELT 2.0 15-minute batch (Events).

Usage (from project root):
    python eda/eda_gdelt.py [--raw data/raw] [--stamp 20260101000000]

Reads raw files read-only; prints a text report to stdout.
Column order follows the GDELT 2.0 Event codebook (data/schema).

The original run also analysed the Mentions file of the same batch; Mentions were later dropped from
the project scope and that code removed. Its results remain in eda/eda_output.txt and EDA_SUMMARY.md.
"""
from __future__ import annotations

import argparse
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

QUAD = {1: "Verbal Cooperation", 2: "Material Cooperation", 3: "Verbal Conflict", 4: "Material Conflict"}
CAMEO_ROOT = {
    "01": "Make public statement", "02": "Appeal", "03": "Express intent to cooperate", "04": "Consult",
    "05": "Engage in diplomatic cooperation", "06": "Engage in material cooperation", "07": "Provide aid",
    "08": "Yield", "09": "Investigate", "10": "Demand", "11": "Disapprove", "12": "Reject",
    "13": "Threaten", "14": "Protest", "15": "Exhibit force posture", "16": "Reduce relations",
    "17": "Coerce", "18": "Assault", "19": "Fight", "20": "Use unconventional mass violence",
}


def h(title: str) -> None:
    print(f"\n{'=' * 78}\n{title}\n{'=' * 78}")


def pct(n, d) -> str:
    return f"{n:,} ({100 * n / d:.1f}%)" if d else f"{n}"


def read_tsv(path: Path, cols: list[str]) -> pd.DataFrame:
    # Read every column as string first so CAMEO codes keep leading zeros and blanks stay distinguishable.
    df = pd.read_csv(path, sep="\t", header=None, names=cols, dtype=str, keep_default_na=False,
                     quoting=3, encoding="utf-8")
    return df.replace({"": np.nan})


def to_num(df: pd.DataFrame, cols: list[str]) -> None:
    for c in cols:
        df[c] = pd.to_numeric(df[c], errors="coerce")


def ts(s: pd.Series) -> pd.Series:
    return pd.to_datetime(s, format="%Y%m%d%H%M%S", utc=True, errors="coerce")


def null_profile(df: pd.DataFrame) -> pd.DataFrame:
    return pd.DataFrame({
        "null_pct": (df.isna().mean() * 100).round(1),
        "distinct": df.nunique(),
        "example": df.apply(lambda c: c.dropna().iloc[0] if c.notna().any() else ""),
    })


def eda_events(ev: pd.DataFrame) -> None:
    n = len(ev)
    h(f"EVENTS: {n:,} rows x {ev.shape[1]} cols")
    with pd.option_context("display.max_rows", 100, "display.width", 200, "display.max_colwidth", 45):
        print(null_profile(ev).to_string())

    num_cols = ["GlobalEventID", "Day", "MonthYear", "Year", "FractionDate", "IsRootEvent", "QuadClass",
                "GoldsteinScale", "NumMentions", "NumSources", "NumArticles", "AvgTone"] + \
               [f"{g}_{s}" for g in ("Actor1Geo", "Actor2Geo", "ActionGeo") for s in ("Type", "Lat", "Long")]
    to_num(ev, num_cols)

    h("Keys / duplicates")
    print("GlobalEventID unique:", ev.GlobalEventID.is_unique,
          f"range {ev.GlobalEventID.min():,}..{ev.GlobalEventID.max():,}")
    content = [c for c in EVENT_COLS if c != "GlobalEventID"]
    print("Exact duplicate rows (excl. ID):", pct(ev.duplicated(subset=content).sum(), n))
    print("Rows sharing SOURCEURL with another row:", pct(ev.SOURCEURL.duplicated(keep=False).sum(), n),
          "| distinct URLs:", ev.SOURCEURL.nunique())
    print("Events per URL:", ev.groupby("SOURCEURL").size().describe().round(2).to_dict())

    h("Time fields (Day = event date, DATEADDED = GDELT ingest, UTC)")
    print("DATEADDED distinct:", ev.DATEADDED.value_counts().to_dict())
    day = pd.to_datetime(ev.Day.astype("Int64").astype(str), format="%Y%m%d", errors="coerce", utc=True)
    added = ts(ev.DATEADDED)
    lag_days = (added.dt.normalize() - day).dt.days
    print("Day distinct values:", ev.Day.nunique(), "| min", ev.Day.min(), "max", ev.Day.max())
    print("Top Day values:\n", ev.Day.value_counts().head(8).to_string())
    bins = [-1, 0, 1, 2, 7, 31, 366, 10**6]
    labels = ["same day", "1d", "2d", "3-7d", "8-31d", "32-366d", ">1y"]
    print("Lag DATEADDED - Day:\n", pd.cut(lag_days, bins=bins, labels=labels).value_counts(sort=False).to_string())
    fd_err = (ev.FractionDate - (ev.Year + (day.dt.day_of_year / 365))).abs()
    print("FractionDate vs Year+doy/365 max abs diff:", round(fd_err.max(), 4))

    h("Actors")
    a1, a2 = ev.Actor1Code.notna(), ev.Actor2Code.notna()
    print("Actor1Code present:", pct(a1.sum(), n), "| Actor2Code present:", pct(a2.sum(), n),
          "| both (dyadic):", pct((a1 & a2).sum(), n), "| neither:", pct((~a1 & ~a2).sum(), n))
    print("Actor1CountryCode present:", pct(ev.Actor1CountryCode.notna().sum(), n),
          "| Actor2CountryCode present:", pct(ev.Actor2CountryCode.notna().sum(), n))
    print("Top Actor1CountryCode:", ev.Actor1CountryCode.value_counts().head(10).to_dict())
    print("Top Actor1Type1Code:", ev.Actor1Type1Code.value_counts().head(10).to_dict())
    print("Top Actor1Name:", ev.Actor1Name.value_counts().head(10).to_dict())
    for c in ["KnownGroupCode", "EthnicCode", "Religion1Code", "Type2Code", "Type3Code"]:
        print(f"Actor1{c} present: {pct(ev['Actor1' + c].notna().sum(), n)}")
    dy = ev.dropna(subset=["Actor1CountryCode", "Actor2CountryCode"])
    print(f"Country dyads (both country codes present): {pct(len(dy), n)}; "
          f"same-country: {pct((dy.Actor1CountryCode == dy.Actor2CountryCode).sum(), len(dy))}")
    print("Top cross-country dyads:\n",
          dy[dy.Actor1CountryCode != dy.Actor2CountryCode]
          .groupby(["Actor1CountryCode", "Actor2CountryCode"]).size().sort_values(ascending=False).head(10).to_string())

    h("Event classification")
    print("EventCode leading-zero values:", pct(ev.EventCode.str.startswith("0").sum(), n),
          "| lengths:", ev.EventCode.str.len().value_counts().to_dict())
    bad_h = (~ev.apply(lambda r: str(r.EventCode).startswith(str(r.EventBaseCode))
                       and str(r.EventBaseCode).startswith(str(r.EventRootCode)), axis=1)).sum()
    print("Hierarchy violations (Code !startswith Base !startswith Root):", bad_h)
    print("Distinct EventCode/Base/Root:", ev.EventCode.nunique(), ev.EventBaseCode.nunique(), ev.EventRootCode.nunique())
    root = ev.EventRootCode.value_counts()
    print("EventRootCode:\n", root.rename(index=lambda k: f"{k} {CAMEO_ROOT.get(k, '?')}").to_string())
    q = ev.QuadClass.map(QUAD).value_counts()
    print("QuadClass:\n", (q.astype(str) + "  (" + (100 * q / n).round(1).astype(str) + "%)").to_string())
    print("IsRootEvent=1:", pct((ev.IsRootEvent == 1).sum(), n))
    # Is Goldstein a deterministic function of EventCode (as codebook implies)?
    gs_per_code = ev.groupby("EventCode").GoldsteinScale.nunique()
    print("EventCodes with >1 distinct Goldstein value:", (gs_per_code > 1).sum(), "of", len(gs_per_code))
    print("Root code -> QuadClass mapping consistent:",
          (ev.groupby("EventRootCode").QuadClass.nunique() == 1).all())

    h("Numeric measures")
    m = ["GoldsteinScale", "NumMentions", "NumSources", "NumArticles", "AvgTone"]
    print(ev[m].describe(percentiles=[.25, .5, .75, .9, .99]).round(2).to_string())
    print("\nSpearman correlations:\n", ev[m].corr(method="spearman").round(2).to_string())
    print("\nNumSources <= NumArticles <= NumMentions holds:",
          pct(((ev.NumSources <= ev.NumArticles) & (ev.NumArticles <= ev.NumMentions)).sum(), n))
    print("AvgTone by QuadClass:\n", ev.groupby(ev.QuadClass.map(QUAD)).agg(
        n=("AvgTone", "size"), avg_tone=("AvgTone", "mean"), avg_goldstein=("GoldsteinScale", "mean"),
        avg_mentions=("NumMentions", "mean")).round(2).to_string())

    h("Geography (FIPS 10-4 for *Geo_CountryCode, CAMEO 3-letter for Actor*CountryCode)")
    for g in ("Actor1Geo", "Actor2Geo", "ActionGeo"):
        print(f"{g}_Type:", ev[f"{g}_Type"].value_counts().sort_index().to_dict(),
              "| CountryCode present:", pct(ev[f"{g}_CountryCode"].notna().sum(), n))
    print("ActionGeo_Type=0 / missing:", pct(((ev.ActionGeo_Type == 0) | ev.ActionGeo_Type.isna()).sum(), n))
    print("Lat/Long out of range:", int(((ev.ActionGeo_Lat.abs() > 90) | (ev.ActionGeo_Long.abs() > 180)).sum()))
    print("Top ActionGeo_CountryCode:", ev.ActionGeo_CountryCode.value_counts().head(15).to_dict())
    print("Distinct ActionGeo_FeatureID:", ev.ActionGeo_FeatureID.nunique(),
          "| distinct ActionGeo_Fullname:", ev.ActionGeo_Fullname.nunique())
    fid_names = ev.dropna(subset=["ActionGeo_FeatureID"]).groupby("ActionGeo_FeatureID").ActionGeo_Fullname.nunique()
    print("FeatureIDs with >1 Fullname spelling:", (fid_names > 1).sum())
    print("FeatureID non-numeric values:", ev.ActionGeo_FeatureID.dropna().loc[
        ~ev.ActionGeo_FeatureID.dropna().str.fullmatch(r"-?\d+")].unique()[:10].tolist())
    print("Example A1 CAMEO country vs ActionGeo FIPS:",
          ev.dropna(subset=["Actor1CountryCode", "ActionGeo_CountryCode"])
          .groupby(["Actor1CountryCode", "ActionGeo_CountryCode"]).size().sort_values(ascending=False).head(8).to_dict())

    h("Source URLs")
    dom = ev.SOURCEURL.map(lambda u: urlparse(u).netloc.removeprefix("www.") if isinstance(u, str) else None)
    print("Distinct domains:", dom.nunique(), "| non-http SOURCEURL:",
          int((~ev.SOURCEURL.fillna("").str.startswith("http")).sum()))
    print("Top domains:", dom.value_counts().head(10).to_dict())


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw", default="data/raw")
    ap.add_argument("--stamp", default="20260101000000")
    a = ap.parse_args()
    raw = Path(a.raw)
    ev = read_tsv(raw / f"{a.stamp}.export.CSV", EVENT_COLS)
    eda_events(ev)


if __name__ == "__main__":
    main()
