# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Privacy — BELANGRIJK

**Lees nooit data uit de tabellen.** De database bevat privacygevoelige zorggegevens (cliënten, medewerkers, dossiers). Dit betekent:

- **Geen** `dbt show`, `dbt run` of `dbt test` met het doel om data te inspecteren
- **Geen** `SELECT`-queries uitvoeren op staging-, intermediate- of marts-tabellen
- **Geen** preview of sample van tabelinhoud opvragen, ook niet voor debugging
- **Geen** `run_query()`, `dbt_utils.get_column_values()` of vergelijkbare macros toevoegen waarvan het resultaat (rijen of kolomwaarden) via `log()`, `print()` of compiled SQL zichtbaar wordt. Ook `dbt compile` voert zulke queries uit.
- **Geen** `dbt run-operation` met macros die data teruggeven (vraagt altijd om bevestiging)

Wél toegestaan: SQL-modelbestanden (`.sql`), YAML-documentatie, macros en schema-definities lezen. Dat is code, geen data.

Als je informatie nodig hebt over kolomwaarden of data-kwaliteit: **vraag het aan de gebruiker** in plaats van zelf te querien.

## Project

dbt project voor **Odion** (zorgorganisatie), met als doel Power BI-rapportages over cliënten, medewerkers, locaties en verantwoording feitelijk geleverde zorg.

- **Database:** SQL Server (`Ons_Plan_2`), T-SQL dialect
- **dbt adapter:** `dbt-sqlserver ^1.9.0`
- **dbt versie:** `>=1.7.0, <2.0.0`
- **Python:** `>=3.10,<3.13` via Poetry
- **dbt package:** `dbt-labs/dbt_utils >=1.1.0,<2.0.0`

## Veelgebruikte commando's

Alle commando's uitvoeren vanuit de project root (zodat `.dlt/secrets.toml` gevonden wordt):

```bash
# dbt — modellen bouwen
poetry run dbt run                          # alle modellen
poetry run dbt run --select staging         # alleen staging laag
poetry run dbt run --select marts           # alleen marts
poetry run dbt run --select mart_clienten   # één model

# dbt — testen
poetry run dbt test                         # alle tests
poetry run dbt test --select mart_clienten  # tests voor één model

# dbt — overig
poetry run dbt compile                      # compileer SQL zonder te draaien
poetry run dbt docs generate && poetry run dbt docs serve

# Python ingestion pipelines
poetry run python -m ingestion.pipelines.ortec
poetry run python -m ingestion.pipelines.ons_audits

# Dagelijkse volledige pipeline (PowerShell)
./run_pipeline.ps1
```

## Architectuur

### Lagen (schema's)

| Laag | Schema | Materialisatie | Naamgeving |
|---|---|---|---|
| Staging | `staging` | view | `stg_<bron>__<tabel>` |
| Intermediate | `intermediate` | view | `int_<entiteit>_<omschrijving>` |
| Intermediate actueel | `intermediate` | view | `int_<entiteit>_actueel` |
| Verantwoording | `intermediate` | view | `int_check_<onderwerp>` |
| Marts | `marts` | table | `mart_<onderwerp>` |
| Marts actueel | `marts` | view | `mart_<onderwerp>_actueel` |

### Databronnen

- **`ons_plan_2`** (OnsDB via SQL Server `dbo`): alle zorgdata — 86 staging modellen (incl. Ons Agenda: `agenda_*` en `onsagenda_*`)
- **`raw_ortec`**: dienstroosters ORTEC — geladen via `ingestion/pipelines/ortec.py`
- **`raw_ons_audits`**: RPA-audits zorgplan-inzage — geladen via `ingestion/pipelines/ons_audits.py`

Ingestion gebruikt **dlt** (`dlt[mssql]`). Credentials staan in `.dlt/secrets.toml` (git-ignored).

### Tijdsperspectief-conventie

- **Staging / Intermediate basis/hierarchie**: geen datumfilter (all-time)
- **`int_*_actueel`**: gefilterd op `CAST(GETDATE() AS DATE)` (snapshot vandaag)
- **`int_check_*`**: `CAST(GETDATE() AS DATE)` en/of `DATEADD(day, -28, CAST(GETDATE() AS DATE))`
- **Marts (base)**: all-time, met `is_actief` / `is_in_zorg` kolom berekend op `GETDATE()`
- **Marts actueel (`mart_*_actueel`)**: view op base mart met `WHERE is_actief = 1` — snapshot vandaag
- **Uitzondering**: `mart_feitelijk_geleverde_zorg_resultaten` is inherent actueel (alleen cliënten in zorg)

Regel: gebruik altijd `GETDATE()` direct — **geen** dbt-variabelen of macros voor datumfilters.

### Macros (`macros/`)

| Macro | Bestand | Gebruik |
|---|---|---|
| `get_locatiecluster(locatienaam, niveau2, niveau3)` | `locaties.sql` | CC-specifieke clusterindeling op naam/hiërarchie |
| `get_leeftijdsgroep(leeftijd_col)` | `leeftijdsgroep.sql` | `<18`, `18-49`, `50-64`, `65+`, `Onbekend` |
| `ons_dossier_url(path, client_id)` | `ons_urls.sql` | Deep-link naar ONS-dossier pagina |
| `ons_administratie_url(client_id)` | `ons_urls.sql` | Deep-link naar ONS-administratie |
| `ons_medicatie_url(client_id)` | `ons_urls.sql` | Deep-link naar ONS-medicatie |
| `ons_medicatie_dag_url(client_id, datum)` | `ons_urls.sql` | Deep-link naar ONS-medicatie toedienlijst op een dag |
| `ons_groepszorg_url(groepszorg_client_id)` | `ons_urls.sql` | Deep-link naar laatste registraties in Ons Groepszorg; let op: intern groepszorg-ID (`stg_onsdb__groupcare_clients`), niet het Ons-cliënt-ID |
| `feitelijk_geleverde_zorg_datapunten()` | `feitelijk_geleverde_zorg.sql` | Lijst met datapunten (label, norm, definitie) voor de verantwoording feitelijk geleverde zorg; de `mart_feitelijk_geleverde_zorg_*`-marts worden hieruit opgebouwd. Nieuw datapunt = model `int_check_<datapunt>` (kolommen `client_id`, `<datapunt>`: 1/0/NULL) + één regel in deze macro. Score per cliënt wordt in Power BI (DAX) berekend, niet in de marts |

## Naamgevingsconventies

- **PK staging**: `<entiteit_enkelvoud>_id` (bv. `client_id`, `locatie_id`, `medewerker_id`)
- **FK kolommen**: `<gerefereerde_tabel>_id`
- **Datums**: `startdatum` / `einddatum` / `aangemaakt_op` / `gewijzigd_op`
- **Booleans**: `is_*` als integer (0/1)
- **Intermediate actueel**: suffix `_actueel` voor snapshot-modellen (gefilterd op vandaag)

## OnsDB schema-bevindingen

- Geen soft-delete kolom (`deletedAt`) op de tabellen die we gebruiken — gebruik datumfilters
- `care_allocations` bevat: `outOfCareReason`, `outOfCareDestination`, `comments`
- `finance_types` bevat: `id`, `description`, `category`, `beginDate`, `endDate` (`financeTypeGroup` bestaat wel in de bron, maar gebruiken we niet)
- `clients` bevat: `dateOfBirth`, geen `deletedAt`

## Documentatiestructuur

Tests en beschrijvingen staan in YAML-bestanden naast de modellen:

- `models/staging/onsdb/_onsdb__sources.yml` + `_onsdb__models.yml`
- `models/staging/ortec/_ortec__sources.yml` + `_ortec__models.yml`
- `models/staging/ons_audits/_ons_audits__sources.yml` + `_ons_audits__models.yml`
- `models/intermediate/_int__models.yml`
- `models/intermediate/verantwoording/_verantwoording__models.yml`
- `models/marts/_marts__models.yml` (losse marts: datums, medewerkers (+ `_actueel`), medicatie-toedieningen, zorgregels)
- `models/marts/<onderwerp>/_<onderwerp>__models.yml` per onderwerpmap: `clienten` (incl. leeftijdsgroepen), `dossier` (documenten, episodes, rapportages), `facturen`, `locaties` (incl. kamerbezetting, wachtlijsten), `vragenlijsten` (+ `vragenlijsten/filters/` = views per vragenlijst), `zorglegitimaties`, `zorgplannen`, `zorgplancyclus`, `graadmeters`, `feitelijk_geleverde_zorg`. `mart_*_actueel`-views staan naast hun basismodel met `{{ config(materialized='view') }}`
- `models/marts/groepszorg/_groepszorg__models.yml` (Ons Groepszorg: groepen, afspraken, registraties + registratie-activiteiten + registratie-financiering, bezetting; vervoer via registratie-activiteiten)
- `models/marts/klinimetrie/_klinimetrie__models.yml` (Ons Klinimetrie via openEHR-tabellen `onsehrdb_*`: `mart_bem_vg_lijsten`. Velden uit `rmObject`-JSON op archetype-node-code zoeken, niet op array-positie; geen vrije tekst uitlezen. Stappenplan nieuwe lijst: `docs/klinimetrie_openehr.md`, verkenningsqueries: `ssms/klinimetrie_verkennen.sql`)
- `models/intermediate/agenda/_agenda__models.yml` + `models/marts/agenda/_agenda__models.yml` (Ons Agenda: `mart_agenda_afspraken` = reeksen, all-time; `mart_agenda_afspraak_momenten` en `mart_agenda_deelnames` = uitgevouwen over venster −2 jaar t/m +3 maanden; afspraken met een testcliënt zitten alleen in de tegenhangers `mart_agenda_*_testclienten`, splitsing via `int_agenda_afspraken_testclienten`)
