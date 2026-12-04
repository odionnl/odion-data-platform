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

## Uitbreiden: van één lijst naar meerdere

**Huidige opzet (één model per lijst).** Elke lijst heeft een eigen staging-model met één
`max(case when node_code = ... )`-regel per veld, en een eigen mart. Een veld toevoegen is één regel
in staging plus een kolom in de mart, bijvoorbeeld:

```sql
max(case when json_value(veld, '$.archetype_node_id') = 'id23'
         then try_cast(json_value(veld, '$.value.magnitude') as decimal(9,2)) end) as totaalscore,
```

Dat werkt prima zolang het om één of enkele lijsten gaat, en levert brede tabellen op die in Power BI
makkelijk te gebruiken zijn.

**Bij de tweede lijst: overstappen op een generiek model.** Zodra er een tweede klinimetrielijst bij
komt, is het verstandig de JSON-logica niet te kopiëren maar te generaliseren:

1. **`stg_onsdb__onsehrdb_klinimetrie_elementen`** — één rij per ingevuld veld, voor alle
   Klinimetrie-templates (lang formaat):

   | compositieversie_id | template | node_code | antwoord_code | antwoord_label | getal | datum |
   |---|---|---|---|---|---|---|

   Lees per element alleen gestructureerde waarden uit (zie de tabel met datatypes hierboven):
   `defining_code.code_string` + label, `magnitude`, ordinal-waarde en datums. **Nooit `$.value.value` van
   `DV_TEXT`-velden**, zodat vrije tekst er per constructie buiten blijft. De recursieve opzet van stap 4 in
   `ssms/klinimetrie_verkennen.sql` is een goed startpunt (alle elementen ongeacht diepte of positie).
2. **Seed `klinimetrie_velden.csv`** — per template en node-code een leesbare veldnaam
   (bv. `bem_vg_report, id77.1, bem_vg_categorie`). Alleen velden in de seed worden doorgezet; zo blijft
   het een bewuste keuze (dataminimalisatie) welke velden ontsloten worden.
3. **Marts per lijst** als filter + pivot op het generieke model (of een lange mart, vergelijkbaar met
   `mart_vragenlijst_antwoorden`). `mart_bem_vg_lijsten` wordt dan een van die afgeleide marts, met
   dezelfde kolommen als nu, zodat Power BI-rapporten blijven werken.

Een nieuwe lijst toevoegen is daarna: verkennen (stap 0–5), regels aan de seed toevoegen, en eventueel
een mart. Geen nieuwe JSON-SQL meer.

Waarom niet nu al: met één lijst weet je nog niet welke vorm het generieke model moet hebben
(welke datatypes, geneste clusters, herhalende onderdelen). Met twee echte voorbeelden wel.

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
