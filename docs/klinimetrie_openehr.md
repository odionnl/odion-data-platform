# Klinimetrielijsten uit Ons EHR (openEHR)

Lijsten uit de module **Klinimetrie** in Ons (zoals BEM-VG) staan niet in gewone tabellen, maar in de
openEHR-tabellen `onsehrdb_*`. Dit document legt uit hoe die in elkaar steken en hoe je een nieuwe lijst
ontsluit. De verkenningsqueries staan in [`ssms/klinimetrie_verkennen.sql`](../ssms/klinimetrie_verkennen.sql).

Uitgewerkt voorbeeld: `mart_bem_vg_lijsten` (`models/marts/klinimetrie/`).

## Het model in het kort

openEHR scheidt **structuur** (archetypes: wat kan er op een lijst staan) van **inhoud** (composities:
een ingevulde lijst). De inhoud staat als JSON in één kolom.

```
onsehrdb_modules ── module_contents ──► onsehrdb_archetype_concepts ──► onsehrdb_archetype_versions
 (bv. Clinimetrics)                      (bv. ...COMPOSITION.bem_vg_report)   (definitie in ADL2)
                                                                                     ▲
onsehrdb_persons ──ehrId──► onsehrdb_ehrs ◄──ownerId── onsehrdb_versioned_compositions ─┘ archetypeVersionId
 (client via                                            (één ingevulde lijst)
  originatingSystemItemId)                                    │ latestTrunkVersionId
                                                              ▼
                                                 onsehrdb_composition_versions
                                                  (rmObject = JSON met de antwoorden)
```

| Begrip | Tabel | Betekenis |
|---|---|---|
| Template | `archetype_concepts` / `_versions`, `rootNode = COMPOSITION` | De lijst als geheel, zoals die in Ons te kiezen is. Stelt één of meer archetypes samen. |
| Archetype | idem, `rootNode = OBSERVATION / EVALUATION / ...` | Bouwsteen met de eigenlijke vragen. Kan een ander archetype **specialiseren**. |
| Compositie | `versioned_compositions` | Eén ingevulde lijst bij één dossier. Status in `trunkLifecycleState`. |
| Compositieversie | `composition_versions` | Elke wijziging is een nieuwe versie; de actuele is `latestTrunkVersionId`. |
| Dossier → cliënt | `persons` | `ehrId` + `type = 'patient'` + `originatingSystemId = 'Administratie'` → `originatingSystemItemId` = `clients.objectId`. |

Status (`trunkLifecycleState`): **C** complete, **I** incomplete (concept), **D** deleted, A abandoned, T inactive.
Er is geen `deletedAt`; gebruik voor analyse alleen **C**.

## Stappenplan: nieuwe klinimetrielijst ontsluiten

Voer de stappen uit met `ssms/klinimetrie_verkennen.sql`. Alle queries geven alleen modelgegevens of
tellingen terug; die kun je veilig delen (ook met Claude).

1. **Lijst vinden** (stap 0) — zoek de `template_code` van de COMPOSITION in Klinimetrie.
2. **Definities lezen** (stap 1) — template plus onderliggende archetypes. Noteer per veld de
   **node-code** (`id77.1`, `id0.42`, …), het datatype en bij keuzelijsten de **at-codes** uit `value_sets`.
3. **Volume bekijken** (stap 2) — aantallen per maand/status; ook of er meer dan één templateversie is
   (dan kan de JSON-structuur verschillen).
4. **JSON-paden bepalen** (stap 3) — in welk blok (cluster) staan de velden?
5. **Uitlezen controleren** (stap 4) — per node-code hoe vaak gevuld, verdeling van at-codes, min/max van scores.
6. **Koppeling controleren** (stap 5) — alle lijsten moeten precies één cliënt opleveren.
7. **dbt-modellen bouwen** naar het voorbeeld van BEM-VG:
   - een staging-model `stg_onsdb__onsehrdb_<lijst>_...` dat de velden op node-code uit `rmObject` haalt
     (kopieer de opzet van `stg_onsdb__onsehrdb_bem_vg_afspraken.sql`);
   - een mart in `models/marts/klinimetrie/` die joint met `stg_onsdb__onsehrdb_versioned_compositions`
     (status C, `laatste_versie_id`) en `stg_onsdb__onsehrdb_persons`, en testcliënten uitsluit.

## Valkuilen

- **Lees de meest specifieke definitie.** Een specialisatie kan onderdelen van het basisarchetype uitzetten
  met `occurrences matches {0}`. Voorbeeld: `bem_vg` specialiseert `bem`, maar zet de Korte check
  (met totaalscore) uit. BEM-VG heeft dus **geen score**, ook al staat die in de basisdefinitie.
- **Zoek op node-code, niet op positie.** Niet-ingevulde onderdelen ontbreken in de JSON, dus
  `items[1]` is bij de ene lijst een ander blok dan bij de andere. Gebruik `OPENJSON` en filter op
  `$.archetype_node_id` (zie het BEM-VG-stagingmodel).
- **Waarden per datatype:**

  | Datatype | Pad binnen het element |
  |---|---|
  | `DV_CODED_TEXT` (keuzelijst) | `$.value.defining_code.code_string` (at-code) en `$.value.value` (label) |
  | `DV_ORDINAL` (score per antwoord) | `$.value.value` (getal) en `$.value.symbol.defining_code.code_string` |
  | `DV_QUANTITY` (getal, bv. totaalscore) | `$.value.magnitude` |
  | `DV_DATE` / `DV_DATE_TIME` | `$.value.value` (ISO-tekst; `TRY_CAST` naar date) |
  | `DV_TEXT` (vrije tekst) | `$.value.value` — **niet uitlezen**, zie AVG |

- **Gebruik `pathsAndValues` niet**; Nedap noemt dat veld niet-genormaliseerd. Gebruik `rmObject`.
- **Correcties zijn versies, geen nieuwe lijsten.** Meerdere lijsten per cliënt in korte tijd zijn
  echte herhaalde afnames (of dubbel ingevoerd); `is_laatste_lijst` helpt bij de keuze.
- **Kolom `type`** in `onsehrdb_persons` schrijf je in T-SQL als `[type]`.

## AVG

Klinimetrie bevat bijzondere persoonsgegevens. Daarom:

- Alleen **gecodeerde velden, scores en datums** uitlezen. Vrije tekst (bijv. de gespreksonderwerpen in
  BEM-VG, met o.a. alcohol- en drugsgebruik) niet opnemen in modellen.
- Uit `onsehrdb_persons` alleen koppelvelden; geen namen, BSN of contactgegevens.
- Geen `rmObject` doorzetten naar intermediate of marts.
- Toegang tot de marts in Power BI beperken tot wie het nodig heeft, of geaggregeerd tonen.

## Uitgewerkt: BEM-VG

Template `openEHR-EHR-COMPOSITION.bem_vg_report` → archetype `OBSERVATION.bem_vg` (specialiseert
`OBSERVATION.bem`). Ontsloten velden uit het Afsprakenformulier (`id31`):

| Node-code | Veld | Type |
|---|---|---|
| `id77.1` | BEM-VG-categorie (`at72.1`–`at76.1` = categorie 1–5) | DV_CODED_TEXT |
| `id69.1` | Cliënt maakt gebruik van medicijnrol (Ja/Nee/Onbekend) | DV_CODED_TEXT |
| `id0.42` | Afspraken gecommuniceerd met (huis)arts (in subblok Acties `id0.41`) | DV_DATE |
| `id0.44` | Afspraken gecommuniceerd met apotheek (`id0.41`) | DV_DATE |
| `id0.46` | Afspraken opgenomen in ondersteuningsplan (`id0.41`) | DV_DATE |

Niet ontsloten (vrije tekst): Gespreksonderwerpen `id0.2` (16 vragen) en ondersteuningsafspraken `id0.35`/`id0.38`.

Modellen: `stg_onsdb__onsehrdb_versioned_compositions`, `stg_onsdb__onsehrdb_persons`,
`stg_onsdb__onsehrdb_bem_vg_afspraken` → `mart_bem_vg_lijsten`.
