"""Reference-table builder tests (pure Python; run on the host)."""
from pathlib import Path

import pytest

from streaming.reference import lookups

LOOKUPS = Path(__file__).resolve().parents[1] / "data" / "lookups"
pytestmark = pytest.mark.skipif(not LOOKUPS.exists(), reason="data/lookups not present")


@pytest.fixture(scope="module")
def tables():
    return lookups.build_all(LOOKUPS)


def by(rows, key):
    return {r[key]: r for r in rows}


def test_every_table_has_unique_keys(tables):
    keys = {"quad_classes": "quad_class", "eventroot_quadclass": "root_code", "fips_countries": "fips",
            "iso_countries": "iso3"}
    for name, rows in tables.items():
        key = keys.get(name, "code")
        assert len(rows) == len({r[key] for r in rows}), name
        assert rows, name


def test_event_codes(tables):
    ec = by(tables["cameo_event_codes"], "code")
    assert len(ec) == 311                                                  # 310 from the file + 106
    assert (ec["106"]["label"], ec["106"]["goldstein_scale"], ec["106"]["quad_class"]) == ("Demand withdrawal", -5.0, 3)
    assert ec["044"]["label"] == "Meet at a 'third' location"             # corrupted text fixed
    assert ec["1056"]["label"] == "Demand de-escalation of military engagement"   # fused line split
    assert all("[" not in r["label"] and not any(ch.isdigit() for ch in r["label"]) for r in ec.values())
    assert ec["0841"]["level"] == "full" and ec["0841"]["root_code"] == "08" and ec["0841"]["base_code"] == "084"
    assert ec["19"]["level"] == "root" and ec["19"]["base_code"] is None
    assert ec["0841"]["quad_class"] == 2 and ec["14"]["quad_class"] == 3 and ec["09"]["quad_class"] == 2
    assert ec["190"]["goldstein_scale"] == -10.0
    assert all(r["label"] == r["label"].strip() for r in ec.values())       # trailing spaces trimmed


def test_quad_classes_and_root_mapping(tables):
    qc = by(tables["quad_classes"], "quad_class")
    assert qc[1]["label"] == "Verbal Cooperation" and qc[4]["is_conflict"] and qc[2]["is_material"]
    assert not qc[1]["is_conflict"] and not qc[3]["is_material"]
    root = by(tables["eventroot_quadclass"], "root_code")
    assert len(root) == 20 and root["05"]["quad_class"] == 1 and root["15"]["quad_class"] == 4


def test_duplicates_resolved(tables):
    types = by(tables["cameo_actor_types"], "code")
    assert types["UIS"]["label"] == "Unidentified State Actor" and not types["UIS"]["is_ambiguous"]
    groups = by(tables["cameo_known_groups"], "code")
    assert groups["WTO"]["label"] == "World Trade Organization" and not groups["WTO"]["is_ambiguous"]
    assert groups["CEM"]["is_ambiguous"] and " / " in groups["CEM"]["label"]
    ethnic = by(tables["cameo_ethnic"], "code")
    assert ethnic["bod"]["label"] == "Bodo / Tibetan" and ethnic["bod"]["is_ambiguous"]
    assert ethnic["wel"]["label"] == "Welsh" and not ethnic["wel"]["is_ambiguous"]
    assert ethnic["srr"]["label"] == "Serer" and not ethnic["srr"]["is_ambiguous"]
    assert ethnic["por"]["label"] == "Portuguese"                          # trailing space trimmed


def test_cameo_countries_classified(tables):
    c = by(tables["cameo_countries"], "code")
    assert (c["USA"]["kind"], c["USA"]["iso3"]) == ("country", "USA")
    assert (c["EUR"]["kind"], c["EUR"]["iso3"]) == ("region", None)
    assert (c["ROM"]["kind"], c["ROM"]["iso3"]) == ("country", "ROU")
    assert (c["GZS"]["kind"], c["GZS"]["iso3"]) == ("territory", "PSE")
    assert (c["BAG"]["kind"], c["BAG"]["iso3"]) == ("city", "IRQ")
    assert (c["SSD"]["label"], c["SSD"]["kind"], c["SSD"]["iso3"]) == ("South Sudan", "country", "SSD")   # supplement
    assert all(r["iso3"] for r in c.values() if r["kind"] != "region")


def test_fips_to_iso(tables):
    f = by(tables["fips_countries"], "fips")
    assert len(f) == 277                                                   # 274 from the file + RB, OC, YI
    assert (f["YI"]["name"], f["YI"]["iso3"]) == ("Serbia and Montenegro", "SCG")
    assert (f["OC"]["name"], f["OC"]["iso3"]) == ("Oceans", None)
    assert (f["RB"]["name"], f["RB"]["iso3"]) == ("Serbia", "SRB")       # supplement, same as RI
    assert f["RI"]["iso3"] == "SRB"
    assert (f["US"]["iso3"], f["UK"]["iso3"], f["CH"]["iso3"], f["UP"]["iso3"]) == ("USA", "GBR", "CHN", "UKR")
    assert (f["AS"]["iso3"], f["IS"]["iso3"], f["NI"]["iso3"], f["RS"]["iso3"]) == ("AUS", "ISR", "NGA", "RUS")
    assert f["GZ"]["iso3"] == "PSE" and f["JN"]["iso3"] == "SJM" and f["WQ"]["iso3"] == "UMI"
    assert f["OS"]["iso3"] is None                                         # Oceans: no country
    assert f["US"]["continent"] == "NA" and f["UP"]["name"] == "Ukraine"


def test_unclassified_country_code_fails(tmp_path):
    for p in LOOKUPS.iterdir():
        (tmp_path / p.name).write_bytes(p.read_bytes())
    with (tmp_path / "CAMEO.country.txt").open("ab") as fh:
        fh.write(b"\r\nXYZ\tNowhere\r\n")   # source file has no trailing newline
    with pytest.raises(ValueError, match="unclassified code 'XYZ'"):
        lookups.cameo_countries(tmp_path)


def test_iso_countries(tables):
    c = by(tables["iso_countries"], "iso3")
    assert len(c) == 252
    assert (c["USA"]["name"], c["USA"]["iso2"], c["USA"]["continent_name"]) == ("United States", "US", "North America")
    assert c["SRB"]["name"] == "Serbia" and c["PSE"]["continent_name"] == "Asia"
    # every ISO3 that Silver can produce from FIPS or CAMEO codes has a dimension row
    produced = {r["iso3"] for r in tables["fips_countries"] if r["iso3"]}
    produced |= {r["iso3"] for r in tables["cameo_countries"] if r["iso3"]}
    assert produced <= set(c)
