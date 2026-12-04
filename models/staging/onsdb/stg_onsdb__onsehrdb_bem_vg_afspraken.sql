-- BEM-VG (Klinimetrie): gestructureerde velden uit het Afsprakenformulier, per compositieversie.
-- Bron: template openEHR-EHR-COMPOSITION.bem_vg_report, archetype OBSERVATION.bem_vg.
--
-- Velden worden op archetype-node-code gezocht, niet op positie: niet-ingevulde
-- onderdelen ontbreken in de JSON, waardoor array-posities per lijst verschillen.
--   id31   Afsprakenformulier (cluster)
--   id77.1 BEM-VG-categorie (at72.1 t/m at76.1 = categorie 1 t/m 5)
--   id69.1 Cliënt maakt gebruik van medicijnrol (Ja/Nee/Onbekend)
--   id0.41 Acties (subcluster) met id0.42 / id0.44 / id0.46 (datums)
--
-- AVG: de vrije-tekstvelden (Gespreksonderwerpen id0.2, o.a. alcohol- en drugsgebruik,
-- en de ondersteuningsafspraken id0.35 / id0.38) worden bewust NIET uitgelezen.

with bem_vg_versies as (

    select id
    from {{ source('ons_plan_2', 'onsehrdb_archetype_versions') }}
    where archetypeId like 'openEHR-EHR-COMPOSITION.bem_vg_report.%'

),

bron as (

    select
        cv.id                                   as compositieversie_id,
        cv.versionedCompositionId               as compositie_id,
        cast(cv.rmObject as nvarchar(max))      as rm_object
    from {{ source('ons_plan_2', 'onsehrdb_composition_versions') }} cv
    where cv.archetypeVersionId in (select id from bem_vg_versies)

),

velden as (

    -- velden direct onder het Afsprakenformulier
    select b.compositieversie_id, el.[value] as veld
    from bron b
    cross apply openjson(b.rm_object, '$.content[0].data.events[0].data.items') blok
    cross apply openjson(blok.[value], '$.items') el
    where json_value(blok.[value], '$.archetype_node_id') = 'id31'

    union all

    -- velden in het subblok Acties
    select b.compositieversie_id, sub.[value]
    from bron b
    cross apply openjson(b.rm_object, '$.content[0].data.events[0].data.items') blok
    cross apply openjson(blok.[value], '$.items') el
    cross apply openjson(el.[value], '$.items') sub
    where json_value(blok.[value], '$.archetype_node_id') = 'id31'
      and json_value(el.[value], '$.archetype_node_id') = 'id0.41'

),

per_versie as (

    select
        compositieversie_id,
        max(case when json_value(veld, '$.archetype_node_id') = 'id77.1'
                 then json_value(veld, '$.value.defining_code.code_string') end)  as categorie_code,
        max(case when json_value(veld, '$.archetype_node_id') = 'id77.1'
                 then json_value(veld, '$.value.value') end)                      as categorie,
        max(case when json_value(veld, '$.archetype_node_id') = 'id69.1'
                 then json_value(veld, '$.value.value') end)                      as medicijnrol,
        max(case when json_value(veld, '$.archetype_node_id') = 'id0.42'
                 then json_value(veld, '$.value.value') end)                      as datum_arts_tekst,
        max(case when json_value(veld, '$.archetype_node_id') = 'id0.44'
                 then json_value(veld, '$.value.value') end)                      as datum_apotheek_tekst,
        max(case when json_value(veld, '$.archetype_node_id') = 'id0.46'
                 then json_value(veld, '$.value.value') end)                      as datum_ondersteuningsplan_tekst
    from velden
    group by compositieversie_id

),

definitief as (

    select
        b.compositieversie_id,
        b.compositie_id,
        p.categorie_code,
        p.categorie,
        p.medicijnrol,
        try_cast(p.datum_arts_tekst as date)                as datum_communicatie_arts,
        try_cast(p.datum_apotheek_tekst as date)            as datum_communicatie_apotheek,
        try_cast(p.datum_ondersteuningsplan_tekst as date)  as datum_opname_ondersteuningsplan
    from bron b
    left join per_versie p
        on p.compositieversie_id = b.compositieversie_id

)

select * from definitief
