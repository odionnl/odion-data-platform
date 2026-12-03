-- Berekende afspraakmomenten. Let op: volgens OnsDB een momentopname die Ons Groepszorg
-- zelf bijwerkt of verwijdert — historische planning kan onvolledig zijn.

with bron as (

    select * from {{ source('ons_plan_2', 'groupcare_timeline_occurrences') }}

),

definitief as (

    select
        id                                  as groepszorg_afspraakmoment_id,
        [date]                              as afspraak_datum,
        timeline_id                         as groepszorg_afspraak_id,       -- → stg_onsdb__groupcare_timelines
        client_id                           as groepszorg_client_id,         -- → stg_onsdb__groupcare_clients
        group_id                            as groepszorg_groep_id,
        registration_id                     as groepszorg_registratie_id,    -- nullable
        cast(absent_by_client as int)       as is_afwezig_door_client,
        cast(absent_by_group as int)        as is_afwezig_door_groep,
        created_at                          as aangemaakt_op,
        updated_at                          as gewijzigd_op

    from bron

)

select * from definitief
