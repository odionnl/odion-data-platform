-- Groepszorg-registraties: één rij per registratie (niet-verwijderd), all-time.
-- Testcliënten zijn uitgesloten. Alle activiteiten per registratie staan in
-- mart_groepszorg_registratie_activiteiten; is_vervoer is een vlag voor de meest gebruikte.

with registraties as (

    select * from {{ ref('stg_onsdb__groupcare_registrations') }}

),

clienten as (

    select * from {{ ref('stg_onsdb__clients') }}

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

teams as (

    select * from {{ ref('stg_onsdb__teams') }}

),

vervoer_registraties as (

    -- Registraties met 'Vervoer ghz cat 0' op de registratie zelf. Bewust niet via de
    -- afspraak: die koppeling heeft geen historie en vervoer kan per dag zijn weggehaald.

    select distinct ar.groepszorg_registratie_id
    from {{ ref('stg_onsdb__groupcare_activity_registrations') }} ar
    inner join {{ ref('stg_onsdb__groupcare_activities') }} ga
        on ga.groepszorg_activiteit_id = ar.groepszorg_activiteit_id
    inner join {{ ref('stg_onsdb__activities') }} a
        on a.activiteit_id = ga.activiteit_id
    where a.identificatienummer = 'Vervoer ghz cat 0'

),

testclienten as (

    select client_id from {{ ref('int_testclienten') }}

),

medewerkers_per_registratie as (

    -- Medewerkers zijn M:N aan registraties gekoppeld; alleen een telling om fan-out
    -- te voorkomen (en geen medewerkergegevens op rijniveau).

    select
        groepszorg_registratie_id,
        count(distinct groepszorg_medewerker_id)    as aantal_betrokken_medewerkers

    from {{ ref('stg_onsdb__groupcare_employee_registrations') }}

    group by groepszorg_registratie_id

),

definitief as (

    select

        -- Registratie
        r.groepszorg_registratie_id,
        r.registratie_datum,
        r.starttijd,
        r.eindtijd,
        CAST(ROUND(DATEDIFF(minute, r.starttijd, r.eindtijd) / 60.0, 0) AS int) as aantal_uren,
        CAST(ROUND(DATEDIFF(minute, r.starttijd, r.eindtijd) / 240.0, 0) AS int) as aantal_dagdelen,
        r.status_omschrijving as status,
        r.is_gefiatteerd,
        r.groepszorg_afspraak_id,
        case when r.groepszorg_afspraak_id is null then 1 else 0 end    as is_ad_hoc,
        case when vr.groepszorg_registratie_id is not null then 1 else 0 end as is_vervoer,
        -- Fiatteringsachterstand: alleen gevuld voor niet-gefiatteerde registraties vóór vandaag
        case
            when r.is_gefiatteerd = 0 and r.registratie_datum < CAST(GETDATE() AS DATE)
                then DATEDIFF(day, r.registratie_datum, CAST(GETDATE() AS DATE))
        end                                 as dagen_open,
        coalesce(mr.aantal_betrokken_medewerkers, 0) as aantal_betrokken_medewerkers,

        -- Cliënt
        c.client_id,
        c.clientnummer,

        -- Groep
        g.groepszorg_groep_id,
        g.groepsnaam,
        g.is_gearchiveerd                   as is_groep_gearchiveerd,
        g.min_capaciteit,
        g.max_capaciteit,

        -- Locatie en team van de groep
        l.locatie_id                         as groep_locatie_id,
        l.locatienaam                        as groep_locatienaam,
        adr.postcode                         as groep_postcode,
        adr.plaatsnaam                       as groep_plaatsnaam,
        g.team_id,
        t.teamnaam,

        -- Tijdstempel
        r.aangemaakt_op,
        r.gewijzigd_op

    from registraties r
    left join clienten c
        on c.client_id = r.client_id
    left join groepen g
        on g.groepszorg_groep_id = r.groepszorg_groep_id
    left join gc_locaties gcl
        on gcl.groepszorg_locatie_id = g.groepszorg_locatie_id
    left join locaties l
        on l.locatie_id = gcl.locatie_id
    left join adressen adr
        on adr.adres_id = l.adres_id
    left join teams t
        on t.team_id = g.team_id
    left join medewerkers_per_registratie mr
        on mr.groepszorg_registratie_id = r.groepszorg_registratie_id
    left join vervoer_registraties vr
        on vr.groepszorg_registratie_id = r.groepszorg_registratie_id

    where r.client_id not in (select client_id from testclienten)

)

select * from definitief
