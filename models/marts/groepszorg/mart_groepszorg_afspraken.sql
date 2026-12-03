-- Groepszorg-afspraken: de vaste planning. Eén rij per afspraak (cliënt × groep × weekdag
-- met periode en tijden). All-time; is_actief geeft aan of de afspraak vandaag loopt.
-- Testcliënten zijn uitgesloten.

with afspraken as (

    select * from {{ ref('stg_onsdb__groupcare_timelines') }}

),

gc_clienten as (

    select * from {{ ref('stg_onsdb__groupcare_clients') }}

),

clienten as (

    select * from {{ ref('stg_onsdb__clients') }}

),

testclienten as (

    select client_id from {{ ref('int_testclienten') }}

),

groepen as (

    select * from {{ ref('stg_onsdb__groupcare_groups') }}

),

gc_locaties as (

    select * from {{ ref('stg_onsdb__groupcare_locations') }}

),

locaties as (

    select * from {{ ref('stg_onsdb__locations') }}

),

definitief as (

    select

        -- Afspraak
        a.groepszorg_afspraak_id,
        a.weekdag,
        a.weekdag_omschrijving,
        a.herhaling_omschrijving,
        a.herhaal_iedere_weken,
        a.startdatum,
        a.einddatum,
        a.starttijd,
        a.eindtijd,
        a.kilometers,
        a.is_gearchiveerd,
        case
            when a.is_gearchiveerd = 0
             and a.startdatum <= CAST(GETDATE() AS DATE)
             and (a.einddatum is null or a.einddatum >= CAST(GETDATE() AS DATE))
                then 1 else 0
        end                                         as is_actief,

        -- Cliënt
        gc.client_id,
        c.clientnummer,

        -- Groep
        g.groepszorg_groep_id,
        g.groepsnaam,
        g.is_gearchiveerd                           as is_groep_gearchiveerd,

        -- Locatie en team van de groep
        loc.locatie_id                              as groep_locatie_id,
        loc.locatienaam                             as groep_locatienaam,
        g.team_id,
        t.teamnaam,

        -- Tijdstempel
        a.aangemaakt_op,
        a.gewijzigd_op

    from afspraken a
    left join gc_clienten gc
        on gc.groepszorg_client_id = a.groepszorg_client_id
    left join clienten c
        on c.client_id = gc.client_id
    left join groepen g
        on g.groepszorg_groep_id = a.groepszorg_groep_id
    left join gc_locaties gcl
        on gcl.groepszorg_locatie_id = g.groepszorg_locatie_id
    left join locaties loc
        on loc.locatie_id = gcl.locatie_id
    left join {{ ref('stg_onsdb__teams') }} t
        on t.team_id = g.team_id

    where gc.client_id is null
       or gc.client_id not in (select client_id from testclienten)

)

select * from definitief
