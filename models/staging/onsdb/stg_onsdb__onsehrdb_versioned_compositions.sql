-- openEHR-composities: één rij per compositie (ingevulde lijst/meting).
-- De inhoud zelf staat in onsehrdb_composition_versions.rmObject en wordt hier niet opgenomen.

with bron as (

    select * from {{ source('ons_plan_2', 'onsehrdb_versioned_compositions') }}

),

definitief as (

    select
        id                      as compositie_id,
        ownerId                 as ehr_id,
        archetypeVersionId      as archetypeversie_id,
        firstTrunkVersionId     as eerste_versie_id,
        latestTrunkVersionId    as laatste_versie_id,
        -- C complete, I incomplete, D deleted, A abandoned, T inactive
        trunkLifecycleState     as status,
        firstEventTime          as gebeurtenis_op,
        timeCreated             as aangemaakt_op,
        updatedAt               as gewijzigd_op

    from bron

)

select * from definitief
