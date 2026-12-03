with bron as (

    select * from {{ source('ons_plan_2', 'groupcare_timelines') }}

),

definitief as (

    select
        id                              as groepszorg_afspraak_id,
        group_id                        as groepszorg_groep_id,
        client_id                       as groepszorg_client_id,     -- → stg_onsdb__groupcare_clients
        [day]                           as weekdag,
        case [day]
            when 0 then 'Zondag'
            when 1 then 'Maandag'
            when 2 then 'Dinsdag'
            when 3 then 'Woensdag'
            when 4 then 'Donderdag'
            when 5 then 'Vrijdag'
            when 6 then 'Zaterdag'
            else 'Onbekend'
        end                             as weekdag_omschrijving,
        repeating_type                  as herhaling_type,
        case repeating_type
            when 0 then 'Niet herhalend'
            when 2 then 'Wekelijks herhalend'
            else 'Onbekend'
        end                             as herhaling_omschrijving,
        week_pattern                    as herhaal_iedere_weken,
        start_date                      as startdatum,
        end_date                        as einddatum,
        cast(start_time as time)        as starttijd,
        cast(end_time as time)          as eindtijd,
        cast(archived as int)           as is_gearchiveerd,
        kilometers,
        created_at                      as aangemaakt_op,
        updated_at                      as gewijzigd_op

    from bron

)

select * from definitief
