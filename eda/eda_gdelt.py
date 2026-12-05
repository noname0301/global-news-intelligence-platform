"""Exploratory data analysis of one GDELT 2.0 15-minute batch (Events + Mentions).

Usage (from project root):
    python eda/eda_gdelt.py [--raw data/raw] [--stamp 20260101000000]

Reads raw files read-only; prints a text report to stdout.
Column order follows the GDELT 2.0 Event / Mentions codebooks (data/schema).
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

MENTION_COLS = [
    "GlobalEventID", "EventTimeDate", "MentionTimeDate", "MentionType", "MentionSourceName",
    "MentionIdentifier", "SentenceID", "Actor1CharOffset", "Actor2CharOffset", "ActionCharOffset",
    "InRawText", "Confidence", "MentionDocLen", "MentionDocTone", "MentionDocTranslationInfo", "Extras",
]

QUAD = {1: "Verbal Cooperation", 2: "Material Cooperation", 3: "Verbal Conflict", 4: "Material Conflict"}
MENTION_TYPE = {1: "WEB", 2: "CITATIONONLY", 3: "CORE", 4: "DTIC", 5: "JSTOR", 6: "NONTEXTUALSOURCE"}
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


def eda_mentions(me: pd.DataFrame) -> None:
    n = len(me)
    h(f"MENTIONS: {n:,} rows x {me.shape[1]} cols")
    with pd.option_context("display.width", 200, "display.max_colwidth", 45):
        print(null_profile(me).to_string())
    to_num(me, ["GlobalEventID", "MentionType", "SentenceID", "Actor1CharOffset", "Actor2CharOffset",
                "ActionCharOffset", "InRawText", "Confidence", "MentionDocLen", "MentionDocTone"])

    h("Timing")
    print("MentionTimeDate distinct:", me.MentionTimeDate.value_counts().to_dict())
    lag_h = (ts(me.MentionTimeDate) - ts(me.EventTimeDate)).dt.total_seconds() / 3600
    print("Mentions of events first recorded in this same batch (lag 0):", pct((lag_h == 0).sum(), n))
    bins = [-1, 0, 1, 24, 24 * 7, 24 * 30, 24 * 366, 1e9]
    labels = ["0 (new)", "<=1h", "1-24h", "1-7d", "7-30d", "30d-1y", ">1y"]
    print("Lag MentionTimeDate - EventTimeDate:\n",
          pd.cut(lag_h, bins=bins, labels=labels).value_counts(sort=False).to_string())
    print("Oldest EventTimeDate:", me.EventTimeDate.min())

    h("Sources")
    print("MentionType:", me.MentionType.map(MENTION_TYPE).value_counts().to_dict())
    print("Distinct MentionSourceName:", me.MentionSourceName.nunique(),
          "| numeric-looking source names:", int(me.MentionSourceName.fillna("").str.fullmatch(r"\d+").sum()))
    print("Top sources:", me.MentionSourceName.value_counts().head(15).to_dict())
    print("Distinct MentionIdentifier (documents):", me.MentionIdentifier.nunique())
    print("Mentions per document:", me.groupby("MentionIdentifier").size().describe().round(2).to_dict())
    print("Duplicate (GlobalEventID, MentionIdentifier):",
          pct(me.duplicated(["GlobalEventID", "MentionIdentifier"]).sum(), n),
          "| duplicate (ID, doc, SentenceID, offsets):",
          pct(me.duplicated(["GlobalEventID", "MentionIdentifier", "SentenceID", "ActionCharOffset"]).sum(), n))

    h("Position / quality / tone")
    print(me[["SentenceID", "Actor1CharOffset", "Actor2CharOffset", "ActionCharOffset", "Confidence",
              "MentionDocLen", "MentionDocTone"]].describe(percentiles=[.25, .5, .75, .9]).round(2).to_string())
    for c in ["Actor1CharOffset", "Actor2CharOffset", "ActionCharOffset"]:
        print(f"{c} == -1 (actor/action absent):", pct((me[c] == -1).sum(), n))
    print("InRawText:", me.InRawText.value_counts().to_dict())
    print("Confidence values:", me.Confidence.value_counts().sort_index().to_dict())
    print("Confidence by InRawText:", me.groupby("InRawText").Confidence.mean().round(1).to_dict())
    print("Offset beyond MentionDocLen:", int((me.ActionCharOffset > me.MentionDocLen).sum()))

    h("Translation provenance")
    tr = me.MentionDocTranslationInfo.notna()
    print("Translated mentions:", pct(tr.sum(), n))
    langs = me.MentionDocTranslationInfo.dropna().str.extract(r"srclc:(\w+)")[0]
    print("Source languages:", langs.value_counts().head(15).to_dict())
    print("Extras non-null:", int(me.Extras.notna().sum()))


def eda_join(ev: pd.DataFrame, me: pd.DataFrame) -> None:
    h("EVENTS <-> MENTIONS relationship")
    ev_ids, me_ids = set(ev.GlobalEventID), set(me.GlobalEventID)
    print("Distinct events in mentions:", len(me_ids))
    print("Mention event IDs found in this events batch:", pct(len(me_ids & ev_ids), len(me_ids)))
    print("Mentions rows whose event is in this batch:", pct(me.GlobalEventID.isin(ev_ids).sum(), len(me)))
    print("Events in this batch with >=1 mention row:", pct(len(ev_ids & me_ids), len(ev_ids)))
    new = me[me.EventTimeDate == me.MentionTimeDate]
    print("New-event mentions whose ID is NOT in events batch (orphans):", int((~new.GlobalEventID.isin(ev_ids)).sum()))
    old = me[me.EventTimeDate != me.MentionTimeDate]
    print("Re-mentions of older events found in this events batch:", int(old.GlobalEventID.isin(ev_ids).sum()))

    agg = me.groupby("GlobalEventID").agg(
        mention_rows=("MentionIdentifier", "size"), docs=("MentionIdentifier", "nunique"),
        sources=("MentionSourceName", "nunique"), mean_doc_tone=("MentionDocTone", "mean"),
        mean_conf=("Confidence", "mean")).reset_index()
    j = ev.merge(agg, on="GlobalEventID", how="inner")
    print(f"Joined events: {len(j):,}")
    print("NumArticles == distinct docs in mentions:", pct((j.NumArticles == j.docs).sum(), len(j)))
    print("NumSources == distinct sources in mentions:", pct((j.NumSources == j.sources).sum(), len(j)))
    print("NumMentions == mention rows:", pct((j.NumMentions == j.mention_rows).sum(), len(j)))
    print("|AvgTone - mean(MentionDocTone)| < 0.01:", pct(((j.AvgTone - j.mean_doc_tone).abs() < 0.01).sum(), len(j)))
    print("SOURCEURL appears among event's MentionIdentifiers:",
          pct(ev.merge(me[["GlobalEventID", "MentionIdentifier"]], left_on=["GlobalEventID", "SOURCEURL"],
                       right_on=["GlobalEventID", "MentionIdentifier"]).GlobalEventID.nunique(), len(j)))
    print("Mention rows per event:", agg.mention_rows.describe().round(2).to_dict())

    # Source co-coverage network (sources linked by covering the same event) -> GraphFrames candidate
    pairs = me[["GlobalEventID", "MentionSourceName"]].drop_duplicates()
    e = pairs.merge(pairs, on="GlobalEventID")
    e = e[e.MentionSourceName_x < e.MentionSourceName_y]
    print("Source co-coverage edges (distinct source pairs):", e[["MentionSourceName_x", "MentionSourceName_y"]]
          .drop_duplicates().shape[0])
    print("Top co-covering source pairs:\n", e.groupby(["MentionSourceName_x", "MentionSourceName_y"]).size()
          .sort_values(ascending=False).head(8).to_string())

    # Media attention by quad class using mentions (cross-table metric)
    jm = me.merge(ev[["GlobalEventID", "QuadClass", "EventRootCode", "ActionGeo_CountryCode"]], on="GlobalEventID")
    print("\nMentions joined to event attributes:", len(jm))
    print("Mention-level doc tone by QuadClass:", jm.groupby(jm.QuadClass.map(QUAD)).MentionDocTone.mean().round(2).to_dict())


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw", default="data/raw")
    ap.add_argument("--stamp", default="20260101000000")
    a = ap.parse_args()
    raw = Path(a.raw)
    ev = read_tsv(raw / f"{a.stamp}.export.CSV", EVENT_COLS)
    eda_events(ev)
    # Mentions were dropped from the project scope and their raw files deleted. The Mentions
    # sections below still run if a mentions file is present (historical analysis).
    mentions_path = raw / f"{a.stamp}.mentions.CSV"
    if mentions_path.exists():
        me = read_tsv(mentions_path, MENTION_COLS)
        eda_mentions(me)
        eda_join(ev, me)
    else:
        h("MENTIONS: skipped (out of scope; no mentions file)")


if __name__ == "__main__":
    main()
