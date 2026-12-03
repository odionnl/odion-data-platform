-- Groepszorg-registraties met vervoer-activiteit 'Vervoer ghz cat 0', verrijkt met
-- woonadres van de cliënt en adres van de groepslocatie. Eén rij per registratie.
--
-- Bouwt op mart_groepszorg_registraties: testcliënten en verwijderde registraties
-- (status 4) zijn daar al uitgesloten. Geen datum- of statusfilter — Power BI filtert verder.
--
-- Vervoer wordt alleen bepaald op de registratie zelf (groupcare_activity_registrations).
-- Ons kopieert de activiteiten van de afspraak naar de registratie; wat daar staat is wat
-- er die dag echt gebeurd is. De afspraak (groupcare_activity_timelines) wordt bewust niet
-- gebruikt: die koppeling heeft geen historie en vervoer kan per dag zijn weggehaald.

with registraties as (

    select * from {{ ref('mart_groepszorg_registraties') }}

),

vervoer_activiteiten as (

    select ga.groepszorg_activiteit_id
    from {{ ref('stg_onsdb__groupcare_activities') }} ga
    inner join {{ ref('stg_onsdb__activities') }} a
        on a.activiteit_id = ga.activiteit_id
    where a.identificatienummer = 'Vervoer ghz cat 0'

),

vervoer_registraties as (

    select distinct groepszorg_registratie_id
    from {{ ref('stg_onsdb__groupcare_activity_registrations') }}
    where groepszorg_activiteit_id in (select groepszorg_activiteit_id from vervoer_activiteiten)

),

woonadressen as (

    -- Actief GBA-adres per cliënt. Bij meerdere actieve GBA-adressen (zou niet
    -- mogen voorkomen) verschijnt de registratie meerdere keren; de unique-test vangt dat.

    select *
    from {{ ref('int_clienten_met_adressen') }}
    where einddatum is null
      and adrestype like 'GBA%'

),

locaties as (

    select * from {{ ref('stg_onsdb__locations') }}

),

adressen as (

    select * from {{ ref('stg_onsdb__addresses') }}

),

definitief as (

    select

        -- Registratie
        r.groepszorg_registratie_id,
        r.registratie_datum,
        r.starttijd,
        r.eindtijd,
        r.status,
        r.is_gefiatteerd,
        r.groepszorg_afspraak_id,
        r.is_ad_hoc,

        -- Cliënt
        r.client_id,
        r.clientnummer,
        r.clientnaam,
        w.adres_volledig                        as woonadres,
        w.postcode                              as woonadres_postcode,
        w.plaatsnaam                            as woonadres_plaatsnaam,

        -- Groep
        r.groepszorg_groep_id,
        r.groepsnaam,
        r.is_groep_gearchiveerd,

        -- Locatie van de groep
        r.groep_locatie_id,
        r.groep_locatienaam,
        adr.postcode                            as groep_postcode,
        adr.plaatsnaam                          as groep_plaatsnaam,

        -- Tijdstempel
        r.aangemaakt_op,
        r.gewijzigd_op

    from registraties r
    inner join vervoer_registraties vr
        on vr.groepszorg_registratie_id = r.groepszorg_registratie_id
    left join woonadressen w
        on w.client_id = r.client_id
    left join locaties loc
        on loc.locatie_id = r.groep_locatie_id
    left join adressen adr
        on adr.adres_id = loc.adres_id

)

select * from definitief
