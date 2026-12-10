# Lookup files: sources and handling

These files are kept **exactly as obtained**. The pipeline reads the GDELT `.txt` files (except `CAMEO.knowngroup.txt`, `CAMEO.ethnic.txt` and `CAMEO.religion.txt`, which are kept but not seeded since 2026-12-10) and GeoNames; `CAMEO.codebook.json` is reference material only (same CAMEO codes and errors as GDELT's files, plus tables from the CAMEO manual). All corrections are applied in code
([streaming/reference/lookups.py](../../streaming/reference/lookups.py)) and written to
`lakehouse.ref.*` by the seed job (`docker compose run --rm spark-ref-seed`).

| File | Source | Format |
|---|---|---|
| `CAMEO.eventcodes.txt`, `CAMEO.goldsteinscale.txt`, `CAMEO.country.txt`, `CAMEO.type.txt`, `CAMEO.knowngroup.txt`, `CAMEO.ethnic.txt`, `CAMEO.religion.txt` | GDELT's published CAMEO lookup files (gdeltproject.org), added by the project owner on 2026-12-05 | tab-separated, header row |
| `FIPS.country.txt` | GDELT FIPS 10-4 country list, added by the project owner on 2026-12-05 | tab-separated, **no header** |
| `CAMEO.quadclass.txt` | **Project-made** from the codebook's QuadClass definition (`data/schema/events_data_dictionary.md`). Not published by GDELT. | tab-separated, header row |
| `CAMEO.codebook.json` | **Unofficial** machine-readable CAMEO codebook v0.2.0 (extracted 2026-04-20): GDELT's six CAMEO lookup files copied verbatim, plus tables scripted out of the CAMEO manual 1.1b3 PDF (role-code descriptions, region codes, IGO / special actor codes, KEDS actor codes, religious classification, regional dictionaries). Licence **CC BY-NC-SA 3.0** (derivative of the CAMEO manual by Schrodt, Gerner, Yılmaz): attribution, non-commercial, share-alike. Added by the project owner 2026-12-08 (a YAML copy with identical content was dropped). | JSON |
| `GEONAMES.countryInfo.txt` | GeoNames, https://download.geonames.org/export/dump/countryInfo.txt, downloaded 2026-12-05. Licence: CC BY 4.0 (attribution: GeoNames, geonames.org). Used for FIPS → ISO2/ISO3/continent. | tab-separated, `#` comment lines, header `#ISO…` |

Line endings are CRLF, with some LF lines; the loader handles both.

## Corrections applied in code (not in these files)

| Issue | Handling |
|---|---|
| Trailing spaces (25 event descriptions) | All cells trimmed |
| `044` corrupted text (`Meet at a Ã’hirdÃ“location`) | Corrected to `Meet at a 'third' location` |
| Line 156 fuses two entries: `1056	Demand de-escalation of military engagement106:[-5.0] Demand withdrawal` (same in the Goldstein file: `106` has no line of its own). Found via `CAMEO.codebook.json`, which carries the same fused text | `1056` label cut back to `Demand de-escalation of military engagement`; `106` restored as a supplement (next row). A test checks that no event label contains digits or brackets |
| Exact duplicate codes (`UIS`) | Collapsed |
| Codes with two different meanings | Merged label `"A / B"`, `is_ambiguous = true` (none in the seeded files; `CEM`, `bod`, `moh`, `mon` and the `wel`/`WTO`/`srr` duplicates were in the files no longer seeded) |
| CAMEO "country" codes that are regions (25), territories (`WSB`, `GZS`), a city (`BAG`), or old codes (`ROM`, `TMP`, `IMY`, `MTN`) | `kind` column; `iso3` null for regions; explicit ISO3 for the others |
| CAMEO country `SSD` (South Sudan) used by GDELT but missing from `CAMEO.country.txt` (the file predates 2011; 78 events on 2026-01-01) | Extra row `SSD` → South Sudan, kind `country` |
| CAMEO event code `106` used by GDELT but without its own line in `CAMEO.eventcodes.txt` / `CAMEO.goldsteinscale.txt` (fused into the `1056` line, see above; 124 events in 2026-01-01..10) | Extra row `106` → "Demand withdrawal", Goldstein −5.0, both taken from the fused line |
| FIPS code `RB` used by GDELT but missing from `FIPS.country.txt` (found in batch `20260101004500`; the same event's other locations use `RI` = Serbia) | Extra row `RB` → Serbia / SRB |
| FIPS code `OC` used by GDELT for oceans ("Indian Ocean", "Atlantic Ocean"; 6 events on 2026-01-02) but missing from `FIPS.country.txt`, which uses `OS` for oceans | Extra row `OC` → Oceans, no ISO code (same as `OS`) |
| FIPS code `YI` (Yugoslavia / Serbia and Montenegro, dissolved 2006) used by GDELT but missing from `FIPS.country.txt` (10 events, 2026-01-03..10) | Extra row `YI` → Serbia and Montenegro / `SCG`, as GeoNames maps it |
| FIPS codes without a GeoNames ISO match | Explicit mapping for `GZ` → PS, `JN` → SJ, US minor islands → UM, French scattered islands → TF; 12 remain without ISO (oceans, undersea features, disputed or uninhabited areas) |

The seed job fails, without writing anything, if any key is duplicated or a new unclassified country code appears.
