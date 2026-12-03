-- Niet-gefiatteerde groepszorg-registraties in het verleden (werklijst fiattering).
-- Eén rij per registratie. Testcliënten zijn uitgesloten.
-- Medewerkers zijn M:N aan registraties gekoppeld; daarom alleen een telling en
-- geen medewerkergegevens op rijniveau (voorkomt fan-out; dataminimalisatie).

with registraties as (

    select * from {{ ref('stg_onsdb__groupcare_registrations') }}
    where is_gefiatteerd = 0
      and registratie_datum < CAST(GETDATE() AS DATE)

),

medewerker_registraties as (

    select * from {{ ref('stg_onsdb__groupcare_employee_registrations') }}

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

teams as (

    select * from {{ ref('stg_onsdb__teams') }}

),

testclienten as (

    select client_id from {{ ref('int_testclienten') }}

),

medewerkers_per_registratie as (

    select
        groepszorg_registratie_id,
        count(distinct groepszorg_medewerker_id)        as aantal_betrokken_medewerkers

    from medewerker_registraties

    group by groepszorg_registratie_id

),

definitief as (

    select

        -- Registratie
        r.groepszorg_registratie_id,
        r.registratie_datum,
        r.status_omschrijving                           as status,
        DATEDIFF(day, r.registratie_datum, CAST(GETDATE() AS DATE))
                                                        as dagen_open,
        coalesce(mr.aantal_betrokken_medewerkers, 0)    as aantal_betrokken_medewerkers,

        -- Cliënt (alleen nummer: voldoende voor de werklijst)
        r.client_id,
        c.clientnummer,

        -- Groep
        g.groepszorg_groep_id,
        g.groepsnaam,
        g.is_gearchiveerd                               as is_groep_gearchiveerd,

        -- Locatie en team van de groep
        loc.locatie_id                                  as groep_locatie_id,
        loc.locatienaam                                 as groep_locatienaam,
        g.team_id,
        t.teamnaam

    from registraties r
    left join medewerkers_per_registratie mr
        on mr.groepszorg_registratie_id = r.groepszorg_registratie_id
    left join clienten c
        on c.client_id = r.client_id
    left join groepen g
        on g.groepszorg_groep_id = r.groepszorg_groep_id
    left join gc_locaties gcl
        on gcl.groepszorg_locatie_id = g.groepszorg_locatie_id
    left join locaties loc
        on loc.locatie_id = gcl.locatie_id
    left join teams t
        on t.team_id = g.team_id

    where r.client_id not in (select client_id from testclienten)

)

select * from definitief
