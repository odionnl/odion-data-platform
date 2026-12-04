/* =====================================================================
   Klinimetrie-lijst verkennen (Ons EHR / openEHR-tabellen onsehrdb_*)
   ---------------------------------------------------------------------
   Gebruik: zie docs/klinimetrie_openehr.md voor het stappenplan.

   Pas hieronder @template aan en voer per stap het blok uit
   (DECLARE-blok telkens mee selecteren: variabelen bestaan alleen
   binnen de batch).

   AVG: deze queries geven alleen modelgegevens (archetypes, paden,
   codes) en tellingen terug, geen antwoorden per cliënt. Voeg geen
   kolommen toe die rmObject, pathsAndValues of vrije tekst tonen.
   ===================================================================== */


/* ---------------------------------------------------------------------
   Stap 0 — Welke lijsten (COMPOSITION-templates) zijn er in Klinimetrie?
   Geen variabele nodig.
   --------------------------------------------------------------------- */
SELECT
    ac.id                  AS archetype_concept_id,
    ac.archetypeConceptId  AS template_code,
    ac.enabled,
    ac.globalArchetype,
    m.name                 AS module
FROM dbo.onsehrdb_archetype_concepts AS ac
JOIN dbo.onsehrdb_module_contents    AS mc ON mc.archetypeConceptId = ac.id
JOIN dbo.onsehrdb_modules            AS m  ON m.id = mc.moduleId
WHERE m.name IN ('Clinimetrics', 'Klinimetrie')
  AND ac.rootNode = 'COMPOSITION'
ORDER BY ac.archetypeConceptId;


/* ---------------------------------------------------------------------
   Variabelen — telkens meenemen bij stap 1 t/m 5
   --------------------------------------------------------------------- */
DECLARE @template nvarchar(200) = N'openEHR-EHR-COMPOSITION.bem_vg_report';   -- <== aanpassen

DECLARE @concept_id bigint = (
    SELECT id
    FROM dbo.onsehrdb_archetype_concepts
    WHERE archetypeConceptId LIKE @template + N'%'
);


/* ---------------------------------------------------------------------
   Stap 1 — Definities: template + onderliggende archetypes.
   Kopieer 'definition' via Results to Text (SSMS kapt lange cellen af).
   Lees altijd de MEEST SPECIFIEKE archetypeversie: een specialisatie
   kan onderdelen van de basis uitzetten (occurrences matches {0}).
   --------------------------------------------------------------------- */
SELECT av.id, av.archetypeId, av.createdAt, av.definition
FROM dbo.onsehrdb_archetype_versions AS av
WHERE av.archetypeConceptId = @concept_id;

-- Gerefereerde archetypes (beide richtingen, want de semantiek van
-- incoming/outgoing is niet eenduidig gedocumenteerd)
SELECT DISTINCT ref.archetypeId, ref.definition
FROM dbo.onsehrdb_archetype_versions   AS tpl
JOIN dbo.onsehrdb_archetype_references AS r
    ON tpl.id IN (r.incomingReferenceId, r.outgoingReferenceId)
JOIN dbo.onsehrdb_archetype_versions   AS ref
    ON ref.id IN (r.incomingReferenceId, r.outgoingReferenceId)
WHERE tpl.archetypeConceptId = @concept_id
ORDER BY ref.archetypeId;


/* ---------------------------------------------------------------------
   Stap 2 — Volume: aantal lijsten per maand en status.
   Status: C complete, I incomplete, D deleted, A abandoned, T inactive
   --------------------------------------------------------------------- */
SELECT
    FORMAT(vc.firstEventTime, 'yyyy-MM') AS maand,
    vc.trunkLifecycleState               AS status,
    COUNT(*)                             AS aantal_lijsten,
    COUNT(DISTINCT vc.ownerId)           AS aantal_dossiers,
    COUNT(DISTINCT vc.archetypeVersionId) AS aantal_templateversies
FROM dbo.onsehrdb_versioned_compositions AS vc
JOIN dbo.onsehrdb_archetype_versions     AS av ON av.id = vc.archetypeVersionId
WHERE av.archetypeConceptId = @concept_id
GROUP BY FORMAT(vc.firstEventTime, 'yyyy-MM'), vc.trunkLifecycleState
ORDER BY maand, status;


/* ---------------------------------------------------------------------
   Stap 3 — JSON-structuur van één afgeronde lijst: paden + node-codes,
   zonder waarden. Let op: posities ([0], [1]) verschillen per lijst,
   omdat niet-ingevulde onderdelen ontbreken. Gebruik de node-codes.
   --------------------------------------------------------------------- */
WITH voorbeeld AS (
    SELECT TOP 1 CAST(cv.rmObject AS nvarchar(max)) AS rm
    FROM dbo.onsehrdb_versioned_compositions AS vc
    JOIN dbo.onsehrdb_composition_versions   AS cv ON cv.id = vc.latestTrunkVersionId
    JOIN dbo.onsehrdb_archetype_versions     AS av ON av.id = vc.archetypeVersionId
    WHERE av.archetypeConceptId = @concept_id
      AND vc.trunkLifecycleState = 'C'
),
paden AS (
    SELECT CAST(N'$."' + j.[key] + N'"' AS nvarchar(4000)) AS pad,
           j.[key] AS sleutel, j.[value] AS waarde, j.[type] AS jsontype
    FROM voorbeeld AS v
    CROSS APPLY OPENJSON(v.rm) AS j
    UNION ALL
    SELECT CAST(p.pad + CASE WHEN p.jsontype = 4 THEN N'[' + j.[key] + N']'
                             ELSE N'."' + j.[key] + N'"' END AS nvarchar(4000)),
           j.[key], j.[value], j.[type]
    FROM paden AS p
    CROSS APPLY OPENJSON(p.waarde) AS j
    WHERE p.jsontype IN (4, 5)
)
SELECT pad, waarde AS node_code
FROM paden
WHERE sleutel = 'archetype_node_id'
ORDER BY pad
OPTION (MAXRECURSION 100);


/* ---------------------------------------------------------------------
   Stap 4 — Over ALLE afgeronde lijsten: per node-code hoe vaak die
   voorkomt, met verdeling van gecodeerde antwoorden (at-codes) en
   min/max van getallen (scores). Vrije tekst wordt niet getoond.
   Hiermee controleer je welke velden gevuld zijn en of het uitlezen
   op code_string / magnitude werkt.
   --------------------------------------------------------------------- */
WITH lijsten AS (
    SELECT vc.id AS lijst_id, CAST(cv.rmObject AS nvarchar(max)) AS rm
    FROM dbo.onsehrdb_versioned_compositions AS vc
    JOIN dbo.onsehrdb_composition_versions   AS cv ON cv.id = vc.latestTrunkVersionId
    JOIN dbo.onsehrdb_archetype_versions     AS av ON av.id = vc.archetypeVersionId
    WHERE av.archetypeConceptId = @concept_id
      AND vc.trunkLifecycleState = 'C'
),
knopen AS (
    SELECT l.lijst_id, j.[value] AS waarde, j.[type] AS jsontype
    FROM lijsten AS l
    CROSS APPLY OPENJSON(l.rm) AS j
    UNION ALL
    SELECT k.lijst_id, j.[value], j.[type]
    FROM knopen AS k
    CROSS APPLY OPENJSON(k.waarde) AS j
    WHERE k.jsontype IN (4, 5)
),
elementen AS (
    SELECT
        lijst_id,
        JSON_VALUE(waarde, '$.archetype_node_id') AS node_code,
        COALESCE(JSON_VALUE(waarde, '$.value.defining_code.code_string'),          -- DV_CODED_TEXT
                 JSON_VALUE(waarde, '$.value.symbol.defining_code.code_string'))   -- DV_ORDINAL
                                                  AS gecodeerd_antwoord,
        TRY_CAST(JSON_VALUE(waarde, '$.value.magnitude') AS decimal(18, 4)) AS getal  -- DV_QUANTITY
    FROM knopen
    WHERE jsontype = 5
      AND JSON_VALUE(waarde, '$.archetype_node_id') IS NOT NULL
)
SELECT
    node_code,
    gecodeerd_antwoord,
    COUNT(DISTINCT lijst_id) AS aantal_lijsten,
    MIN(getal)               AS min_getal,
    MAX(getal)               AS max_getal
FROM elementen
GROUP BY node_code, gecodeerd_antwoord
ORDER BY node_code, gecodeerd_antwoord
OPTION (MAXRECURSION 100);


/* ---------------------------------------------------------------------
   Stap 5 — Koppeling dossier -> cliënt controleren.
   Verwacht: één rij type = patient / Administratie, en
   aantal_lijsten = unieke_lijsten = gekoppeld_aan_client.
   --------------------------------------------------------------------- */
SELECT
    p.[type],
    p.originatingSystemId,
    COUNT(*)              AS aantal_lijsten,
    COUNT(DISTINCT vc.id) AS unieke_lijsten,
    COUNT(c.objectId)     AS gekoppeld_aan_client
FROM dbo.onsehrdb_versioned_compositions AS vc
JOIN dbo.onsehrdb_archetype_versions     AS av ON av.id = vc.archetypeVersionId
LEFT JOIN dbo.onsehrdb_persons           AS p  ON p.ehrId = vc.ownerId
LEFT JOIN dbo.clients                    AS c  ON c.objectId = TRY_CAST(p.originatingSystemItemId AS bigint)
WHERE av.archetypeConceptId = @concept_id
  AND vc.trunkLifecycleState = 'C'
GROUP BY p.[type], p.originatingSystemId;
