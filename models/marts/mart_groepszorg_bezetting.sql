-- Bezetting per groep per dag: gepland (afspraakmomenten) naast gerealiseerd
-- (registraties per status) en capaciteit. Alleen tellingen, geen cliëntgegevens.
-- Testcliënten zijn uitgesloten.
--
-- Let op: groupcare_timeline_occurrences is een momentopname die Ons Groepszorg
-- zelf bijwerkt of verwijdert; de geplande aantallen in het verleden kunnen daardoor
-- onvolledig zijn. Registraties zijn wel all-time.

with momenten as (

    select * from {{ ref('stg_onsdb__groupcare_timeline_occurrences') }}

),

registraties as (

    select * from {{ ref('stg_onsdb__groupcare_registrations') }}

),

gc_clienten as (

    select * from {{ ref('stg_onsdb__groupcare_clients') }}

),

groepen as (

    select * from {{ ref('stg_onsdb__groupcare_groups') }}

),

groepsafwezigheid as (

    select * from {{ ref('stg_onsdb__groupcare_unavailabilities') }}
    where is_gearchiveerd = 0

),

testclienten as (

    select client_id from {{ ref('int_testclienten') }}

),

gepland as (

    select
        m.groepszorg_groep_id,
        m.afspraak_datum                                as datum,
        count(*)                                        as aantal_gepland,
        sum(m.is_afwezig_door_client)                   as aantal_afwezig_gemeld_client,
        sum(m.is_afwezig_door_groep)                    as aantal_afwezig_gemeld_groep

    from momenten m
    inner join gc_clienten gc
        on gc.groepszorg_client_id = m.groepszorg_client_id

    where gc.client_id not in (select client_id from testclienten)

    group by m.groepszorg_groep_id, m.afspraak_datum

),

gerealiseerd as (

    select
        r.groepszorg_groep_id,
        r.registratie_datum                             as datum,
        count(*)                                        as aantal_registraties,
        sum(case when r.status = 0 then 1 else 0 end)   as aantal_aanwezig,
        sum(case when r.status = 1 then 1 else 0 end)   as aantal_afwezig,
        sum(case when r.status = 2 then 1 else 0 end)   as aantal_aangemaakt,
        sum(case when r.status = 3 then 1 else 0 end)   as aantal_no_show,
        sum(case when r.groepszorg_afspraak_id is null
                 then 1 else 0 end)                     as aantal_ongepland_geregistreerd,
        sum(r.is_gefiatteerd)                           as aantal_gefiatteerd

    from registraties r

    where r.client_id not in (select client_id from testclienten)

    group by r.groepszorg_groep_id, r.registratie_datum

),

groep_dagen as (

    select groepszorg_groep_id, datum from gepland
    union
    select groepszorg_groep_id, datum from gerealiseerd

),

definitief as (

    select
        gd.groepszorg_groep_id,
        gd.datum,
        g.groepsnaam,
        g.max_capaciteit,

        coalesce(gp.aantal_gepland, 0)                  as aantal_gepland,
        coalesce(gp.aantal_afwezig_gemeld_client, 0)    as aantal_afwezig_gemeld_client,
        coalesce(gp.aantal_afwezig_gemeld_groep, 0)     as aantal_afwezig_gemeld_groep,

        coalesce(gr.aantal_registraties, 0)             as aantal_registraties,
        coalesce(gr.aantal_aanwezig, 0)                 as aantal_aanwezig,
        coalesce(gr.aantal_afwezig, 0)                  as aantal_afwezig,
        coalesce(gr.aantal_aangemaakt, 0)               as aantal_aangemaakt,
        coalesce(gr.aantal_no_show, 0)                  as aantal_no_show,
        coalesce(gr.aantal_ongepland_geregistreerd, 0)  as aantal_ongepland_geregistreerd,
        coalesce(gr.aantal_gefiatteerd, 0)              as aantal_gefiatteerd,

        case
            when g.max_capaciteit > 0
                then cast(coalesce(gr.aantal_aanwezig, 0) as decimal(10, 4)) / g.max_capaciteit
        end                                             as bezettingsgraad,

        case
            when exists (
                select 1
                from groepsafwezigheid ga
                where ga.groepszorg_groep_id = gd.groepszorg_groep_id
                  and gd.datum >= ga.startdatum
                  and (ga.einddatum is null or gd.datum <= ga.einddatum)
            ) then 1 else 0
        end                                             as is_groep_gesloten,

        case when gd.datum <= CAST(GETDATE() AS DATE) then 1 else 0 end
                                                        as is_verleden

    from groep_dagen gd
    left join groepen g
        on g.groepszorg_groep_id = gd.groepszorg_groep_id
    left join gepland gp
        on gp.groepszorg_groep_id = gd.groepszorg_groep_id
       and gp.datum = gd.datum
    left join gerealiseerd gr
        on gr.groepszorg_groep_id = gd.groepszorg_groep_id
       and gr.datum = gd.datum

)

select * from definitief
