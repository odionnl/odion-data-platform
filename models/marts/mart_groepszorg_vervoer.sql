-- Groepszorg-registraties met vervoer-activiteit 'Vervoer ghz cat 0', verrijkt met
-- woonadres van de cliënt en adres van de groepslocatie. Eén rij per registratie.
--
-- Bouwt op mart_groepszorg_registraties: testcliënten en verwijderde registraties
-- (status 4) zijn daar al uitgesloten. Geen datum- of statusfilter — Power BI filtert verder.
--
-- Vervoer wordt op twee plekken gezocht:
--   1. op de registratie zelf (groupcare_activity_registrations) — ook ad-hoc registraties
--   2. op de afspraak waaruit de registratie komt (groupcare_activity_timelines)
-- activiteit_bron zegt waar het gevonden is; bij beide wint 'registratie'.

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

via_registratie as (

    select distinct groepszorg_registratie_id
    from {{ ref('stg_onsdb__groupcare_activity_registrations') }}
    where groepszorg_activiteit_id in (select groepszorg_activiteit_id from vervoer_activiteiten)

),

via_afspraak as (

    -- DISTINCT: activity_timelines is een M:N koppeltabel.
    select distinct groepszorg_afspraak_id
    from {{ ref('stg_onsdb__groupcare_activity_timelines') }}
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
        case
            when vr.groepszorg_registratie_id is not null then 'registratie'
            else 'afspraak'
        end                                     as activiteit_bron,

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
    left join via_registratie vr
        on vr.groepszorg_registratie_id = r.groepszorg_registratie_id
    left join via_afspraak va
        on va.groepszorg_afspraak_id = r.groepszorg_afspraak_id
    left join woonadressen w
        on w.client_id = r.client_id
    left join locaties loc
        on loc.locatie_id = r.groep_locatie_id
    left join adressen adr
        on adr.adres_id = loc.adres_id

    where vr.groepszorg_registratie_id is not null
       or va.groepszorg_afspraak_id is not null

)

select * from definitief
