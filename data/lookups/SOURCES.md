# Lookup files: sources and handling

These files are kept **exactly as obtained**. All corrections are applied in code
([streaming/reference/lookups.py](../../streaming/reference/lookups.py)) and written to
`lakehouse.ref.*` by the seed job (`docker compose run --rm spark-ref-seed`).

| File | Source | Format |
|---|---|---|
| `CAMEO.eventcodes.txt`, `CAMEO.goldsteinscale.txt`, `CAMEO.country.txt`, `CAMEO.type.txt`, `CAMEO.knowngroup.txt`, `CAMEO.ethnic.txt`, `CAMEO.religion.txt` | GDELT's published CAMEO lookup files (gdeltproject.org), added by the project owner on 2026-12-05 | tab-separated, header row |
| `FIPS.country.txt` | GDELT FIPS 10-4 country list, added by the project owner on 2026-12-05 | tab-separated, **no header** |
| `CAMEO.quadclass.txt` | **Project-made** from the codebook's QuadClass definition (`data/schema/event_table.md`). Not published by GDELT. | tab-separated, header row |
| `GEONAMES.countryInfo.txt` | GeoNames, https://download.geonames.org/export/dump/countryInfo.txt, downloaded 2026-12-05. Licence: CC BY 4.0 (attribution: GeoNames, geonames.org). Used for FIPS → ISO2/ISO3/continent. | tab-separated, `#` comment lines, header `#ISO…` |

Line endings are CRLF, with some LF lines; the loader handles both.

## Corrections applied in code (not in these files)

| Issue | Handling |
|---|---|
| Trailing spaces (25 event descriptions, 1 ethnic label) | All cells trimmed |
| `044` corrupted text (`Meet at a Ã’hirdÃ“location`) | Corrected to `Meet at a 'third' location` |
| Exact duplicate codes (`UIS`, `srr`) | Collapsed |
| Typo or name-variant duplicates (`wel`, `WTO`) | Explicit label override |
| Codes with two different meanings (`CEM`, `bod`, `moh`, `mon`) | Merged label `"A / B"`, `is_ambiguous = true` |
| CAMEO "country" codes that are regions (25), territories (`WSB`, `GZS`), a city (`BAG`), or old codes (`ROM`, `TMP`, `IMY`, `MTN`) | `kind` column; `iso3` null for regions; explicit ISO3 for the others |
| CAMEO country `SSD` (South Sudan) used by GDELT but missing from `CAMEO.country.txt` (the file predates 2011; 78 events on 2026-01-01) | Extra row `SSD` → South Sudan, kind `country` |
| CAMEO event code `106` used by GDELT but missing from `CAMEO.eventcodes.txt` and `CAMEO.goldsteinscale.txt` (1 event on 2026-01-01) | Extra row `106` → "Demand withdrawal" (CAMEO codebook), Goldstein −5.0 (the value GDELT records for it, same as 105 and 107) |
| FIPS code `RB` used by GDELT but missing from `FIPS.country.txt` (found in batch `20260101004500`; the same event's other locations use `RI` = Serbia) | Extra row `RB` → Serbia / SRB |
| FIPS code `OC` used by GDELT for oceans ("Indian Ocean", "Atlantic Ocean"; 6 events on 2026-01-02) but missing from `FIPS.country.txt`, which uses `OS` for oceans | Extra row `OC` → Oceans, no ISO code (same as `OS`) |
| FIPS code `YI` (Yugoslavia / Serbia and Montenegro, dissolved 2006) used by GDELT but missing from `FIPS.country.txt` (10 events, 2026-01-03..10) | Extra row `YI` → Serbia and Montenegro / `SCG`, as GeoNames maps it |
| FIPS codes without a GeoNames ISO match | Explicit mapping for `GZ` → PS, `JN` → SJ, US minor islands → UM, French scattered islands → TF; 12 remain without ISO (oceans, undersea features, disputed or uninhabited areas) |

The seed job fails, without writing anything, if any key is duplicated or a new unclassified country code appears.
