-- Groepszorg-groepen: één rij per groep, met locatie, team, capaciteit, weekdagen
-- en het aantal actieve deelnemers vandaag (lopende, niet-gearchiveerde afspraken).
-- Weekdagen worden afgeleid uit die afspraken: de weekdag-vlaggen op groupcare_groups
-- worden bij Odion niet gevuld (use_agenda_appointments = 0 voor alle groepen).
-- Geen filter op gearchiveerde groepen — Power BI filtert op is_gearchiveerd.

with groepen as (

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

afspraken as (

    select * from {{ ref('stg_onsdb__groupcare_timelines') }}

),

gc_clienten as (

    select * from {{ ref('stg_onsdb__groupcare_clients') }}

),

testclienten as (

    select client_id from {{ ref('int_testclienten') }}

),

actieve_afspraken as (

    -- Afspraken die vandaag lopen, exclusief testcliënten.

    select a.*

    from afspraken a
    inner join gc_clienten gc
        on gc.groepszorg_client_id = a.groepszorg_client_id

    where a.is_gearchiveerd = 0
      and a.startdatum <= CAST(GETDATE() AS DATE)
      and (a.einddatum is null or a.einddatum >= CAST(GETDATE() AS DATE))
      and gc.client_id not in (select client_id from testclienten)

),

actieve_deelnemers as (

    -- Per groep: unieke deelnemers totaal en per weekdag (0 = zondag … 6 = zaterdag).

    select
        groepszorg_groep_id,
        count(distinct groepszorg_client_id)                                        as aantal_actieve_deelnemers,
        count(distinct case when weekdag = 1 then groepszorg_client_id end)         as aantal_deelnemers_maandag,
        count(distinct case when weekdag = 2 then groepszorg_client_id end)         as aantal_deelnemers_dinsdag,
        count(distinct case when weekdag = 3 then groepszorg_client_id end)         as aantal_deelnemers_woensdag,
        count(distinct case when weekdag = 4 then groepszorg_client_id end)         as aantal_deelnemers_donderdag,
        count(distinct case when weekdag = 5 then groepszorg_client_id end)         as aantal_deelnemers_vrijdag,
        count(distinct case when weekdag = 6 then groepszorg_client_id end)         as aantal_deelnemers_zaterdag,
        count(distinct case when weekdag = 0 then groepszorg_client_id end)         as aantal_deelnemers_zondag

    from actieve_afspraken

    group by groepszorg_groep_id

),

definitief as (

    select

        -- Groep
        g.groepszorg_groep_id,
        g.groepsnaam,
        g.is_gearchiveerd,
        g.gearchiveerd_na,
        g.standaard_starttijd,
        g.standaard_eindtijd,
        g.min_capaciteit,
        g.max_capaciteit,
        coalesce(ad.aantal_actieve_deelnemers, 0)   as aantal_actieve_deelnemers,

        -- Weekdagen (afgeleid uit lopende afspraken)
        case when ad.aantal_deelnemers_maandag   > 0 then 1 else 0 end  as is_maandag,
        case when ad.aantal_deelnemers_dinsdag   > 0 then 1 else 0 end  as is_dinsdag,
        case when ad.aantal_deelnemers_woensdag  > 0 then 1 else 0 end  as is_woensdag,
        case when ad.aantal_deelnemers_donderdag > 0 then 1 else 0 end  as is_donderdag,
        case when ad.aantal_deelnemers_vrijdag   > 0 then 1 else 0 end  as is_vrijdag,
        case when ad.aantal_deelnemers_zaterdag  > 0 then 1 else 0 end  as is_zaterdag,
        case when ad.aantal_deelnemers_zondag    > 0 then 1 else 0 end  as is_zondag,
        coalesce(ad.aantal_deelnemers_maandag, 0)   as aantal_deelnemers_maandag,
        coalesce(ad.aantal_deelnemers_dinsdag, 0)   as aantal_deelnemers_dinsdag,
        coalesce(ad.aantal_deelnemers_woensdag, 0)  as aantal_deelnemers_woensdag,
        coalesce(ad.aantal_deelnemers_donderdag, 0) as aantal_deelnemers_donderdag,
        coalesce(ad.aantal_deelnemers_vrijdag, 0)   as aantal_deelnemers_vrijdag,
        coalesce(ad.aantal_deelnemers_zaterdag, 0)  as aantal_deelnemers_zaterdag,
        coalesce(ad.aantal_deelnemers_zondag, 0)    as aantal_deelnemers_zondag,

        -- Locatie
        loc.locatie_id                              as groep_locatie_id,
        loc.locatienaam                             as groep_locatienaam,
        adr.postcode                                as groep_postcode,
        adr.plaatsnaam                              as groep_plaatsnaam,

        -- Team
        g.team_id,
        t.teamnaam,

        -- Tijdstempel
        g.aangemaakt_op,
        g.gewijzigd_op

    from groepen g
    left join gc_locaties gcl
        on gcl.groepszorg_locatie_id = g.groepszorg_locatie_id
    left join locaties loc
        on loc.locatie_id = gcl.locatie_id
    left join adressen adr
        on adr.adres_id = loc.adres_id
    left join teams t
        on t.team_id = g.team_id
    left join actieve_deelnemers ad
        on ad.groepszorg_groep_id = g.groepszorg_groep_id

)

select * from definitief
