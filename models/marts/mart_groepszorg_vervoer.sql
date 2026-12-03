-- Groepszorg-registraties gefilterd op vervoer-activiteit 'Vervoer ghz cat 0'.
-- De activiteit wordt via twee routes bepaald:
--   1. registratie → groupcare_activity_registrations (activiteit op de registratie zelf)
--   2. registratie → afspraak → groupcare_activity_timelines (geplande activiteit)
-- Route 1 vangt ook ad-hoc registraties zonder afspraak. Bij beide routes wint 'registratie'.
-- Eén rij per registratie. Geen datum- of statusfilter in de mart zelf — Power BI
-- filtert desgewenst verder op registratie_datum / status. Testcliënten
-- (int_testclienten) zijn uitgesloten.

with registraties as (

    select * from {{ ref('stg_onsdb__groupcare_registrations') }}

),

timelines as (

    select * from {{ ref('stg_onsdb__groupcare_activity_timelines') }}

),

gc_activiteiten as (

    select * from {{ ref('stg_onsdb__groupcare_activities') }}

),

activiteiten as (

    select * from {{ ref('stg_onsdb__activities') }}

),

activiteit_registraties as (

    select * from {{ ref('stg_onsdb__groupcare_activity_registrations') }}

),

vervoer_activiteiten as (

    -- Groepszorg-activiteit-id's die horen bij 'Vervoer ghz cat 0'.

    select
        ga.groepszorg_activiteit_id,
        a.activiteit_id,
        a.identificatienummer                   as activiteit_nummer,
        a.beschrijving                          as activiteit_beschrijving
    from gc_activiteiten ga
    inner join activiteiten a
        on a.activiteit_id = ga.activiteit_id
    where a.identificatienummer = 'Vervoer ghz cat 0'

),

vervoer_koppelingen as (

    -- Route 1: activiteit op de registratie zelf.
    select
        ar.groepszorg_registratie_id,
        va.activiteit_id,
        va.activiteit_nummer,
        va.activiteit_beschrijving,
        'registratie'                           as activiteit_bron,
        1                                       as prioriteit
    from activiteit_registraties ar
    inner join vervoer_activiteiten va
        on va.groepszorg_activiteit_id = ar.groepszorg_activiteit_id

    union all

    -- Route 2: activiteit via de afspraak (M:N koppeltabel).
    select
        r.groepszorg_registratie_id,
        va.activiteit_id,
        va.activiteit_nummer,
        va.activiteit_beschrijving,
        'afspraak'                              as activiteit_bron,
        2                                       as prioriteit
    from registraties r
    inner join timelines t
        on t.groepszorg_afspraak_id = r.groepszorg_afspraak_id
    inner join vervoer_activiteiten va
        on va.groepszorg_activiteit_id = t.groepszorg_activiteit_id

),

vervoer_per_registratie as (

    -- Eén koppeling per registratie; 'registratie' gaat voor 'afspraak'.
    select *
    from (
        select
            vk.*,
            row_number() over (
                partition by vk.groepszorg_registratie_id
                order by vk.prioriteit, vk.activiteit_id
            )                                   as rn
        from vervoer_koppelingen vk
    ) x
    where rn = 1

),

vervoer_registraties as (

    -- INNER JOIN op registraties: verwijderde registraties (status 4) vallen weg.

    select
        r.groepszorg_registratie_id,
        r.client_id,
        r.groepszorg_groep_id,
        r.groepszorg_afspraak_id,
        r.registratie_datum,
        r.starttijd,
        r.eindtijd,
        r.status,
        r.status_omschrijving,
        r.is_gefiatteerd,
        r.aangemaakt_op,
        r.gewijzigd_op,
        v.activiteit_id,
        v.activiteit_nummer,
        v.activiteit_beschrijving,
        v.activiteit_bron

    from vervoer_per_registratie v
    inner join registraties r
        on r.groepszorg_registratie_id = v.groepszorg_registratie_id

),

testclienten as (

    select client_id from {{ ref('int_testclienten') }}

),

clienten as (

    select * from {{ ref('stg_onsdb__clients') }}

),

woonadressen as (

    -- Actief GBA-adres per cliënt. Bij meerdere actieve GBA-adressen (zou niet
    -- mogen voorkomen) verschijnt de cliënt meerdere keren in de mart.

    select *
    from {{ ref('int_clienten_met_adressen') }}
    where einddatum is null
      and adrestype like 'GBA%'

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

adressen as (

    select * from {{ ref('stg_onsdb__addresses') }}

),

definitief as (

    select

        -- Registratie
        v.groepszorg_registratie_id,
        v.registratie_datum,
        v.starttijd,
        v.eindtijd,
        v.status_omschrijving as status,
        v.is_gefiatteerd,
        v.groepszorg_afspraak_id,
        case when v.groepszorg_afspraak_id is null then 1 else 0 end    as is_ad_hoc,

        -- Activiteit
        v.activiteit_id,
        v.activiteit_nummer,
        v.activiteit_beschrijving,
        v.activiteit_bron,

        -- Cliënt
        c.client_id,
        c.clientnummer,
        c.clientnaam,
        w.adres_volledig                        as woonadres,
        w.postcode                              as woonadres_postcode,
        w.plaatsnaam                            as woonadres_plaatsnaam,

        -- Groep
        g.groepszorg_groep_id,
        g.groepsnaam,
        g.is_gearchiveerd                       as is_groep_gearchiveerd,

        -- Locatie van de groep
        loc.locatie_id                          as groep_locatie_id,
        loc.locatienaam                         as groep_locatienaam,
        adr.postcode                            as groep_postcode,
        adr.plaatsnaam                          as groep_plaatsnaam,

        -- Tijdstempel
        v.aangemaakt_op,
        v.gewijzigd_op

    from vervoer_registraties v
    left join clienten c
        on c.client_id = v.client_id
    left join woonadressen w
        on w.client_id = v.client_id
    left join groepen g
        on g.groepszorg_groep_id = v.groepszorg_groep_id
    left join gc_locaties gcl
        on gcl.groepszorg_locatie_id = g.groepszorg_locatie_id
    left join locaties loc
        on loc.locatie_id = gcl.locatie_id
    left join adressen adr
        on adr.adres_id = loc.adres_id

    where v.client_id not in (select client_id from testclienten)

)

select * from definitief
