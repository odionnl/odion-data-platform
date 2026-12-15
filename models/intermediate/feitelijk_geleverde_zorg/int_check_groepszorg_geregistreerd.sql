-- Check: is de aanwezigheid in Ons Groepszorg (bv. dagbesteding) bijgehouden?
--
-- Van toepassing als de cliënt in de beoordelingsperiode groepszorg had:
--   - een niet-gearchiveerde afspraak die in de periode liep (wekelijks herhalend), of
--     een eenmalige afspraak met een startdatum in de periode, of
--   - een (ad-hoc) registratie in de periode.
-- Behaald (1) als er in de periode minstens één afgeronde registratie is: status Aanwezig,
-- Afwezig of No-show. Een registratie die op Aangemaakt blijft staan, telt niet.
-- Gefiatteerd of niet maakt niet uit.
-- Niet van toepassing (NULL) voor cliënten zonder groepszorg in de periode.
--
-- Beoordelingsperiode: de evaluatieperiode tot en met gisteren. Vandaag telt niet mee,
-- omdat registraties van vandaag nog niet afgerond hoeven te zijn.

with clienten as (

    select * from {{ ref('int_clienten_in_zorg_actueel') }}

),

registraties as (

    select * from {{ ref('stg_onsdb__groupcare_registrations') }}

),

afspraken as (

    select * from {{ ref('stg_onsdb__groupcare_timelines') }}

),

groepszorg_clienten as (

    select * from {{ ref('stg_onsdb__groupcare_clients') }}

),

registraties_in_periode as (

    select
        client_id,
        status_omschrijving

    from registraties
    where registratie_datum >= dateadd(day, -{{ var('evaluatieperiode_dagen') }}, cast(getdate() as date))
      and registratie_datum <  cast(getdate() as date)

),

-- Afspraken die in de periode liepen
afspraken_in_periode as (

    select distinct
        groepszorg_clienten.client_id

    from afspraken
    inner join groepszorg_clienten
        on groepszorg_clienten.groepszorg_client_id = afspraken.groepszorg_client_id
    where afspraken.is_gearchiveerd = 0
      and afspraken.startdatum < cast(getdate() as date)
      and (
            -- Wekelijks herhalend: periode van de afspraak overlapt met de beoordelingsperiode
            (
                afspraken.herhaling_omschrijving = 'Wekelijks herhalend'
                and (afspraken.einddatum is null
                     or afspraken.einddatum >= dateadd(day, -{{ var('evaluatieperiode_dagen') }}, cast(getdate() as date)))
            )
            -- Eenmalig: de afspraak valt in de beoordelingsperiode
            or (
                afspraken.herhaling_omschrijving = 'Niet herhalend'
                and afspraken.startdatum >= dateadd(day, -{{ var('evaluatieperiode_dagen') }}, cast(getdate() as date))
            )
      )

),

-- Cliënten voor wie het datapunt van toepassing is
van_toepassing as (

    select client_id from afspraken_in_periode
    union
    select client_id from registraties_in_periode

),

afgeronde_registraties as (

    select distinct client_id
    from registraties_in_periode
    where status_omschrijving in ('Aanwezig', 'Afwezig', 'No-show')

),

definitief as (

    select
        clienten.client_id,
        case
            when van_toepassing.client_id is null then null
            when afgeronde_registraties.client_id is not null then 1
            else 0
        end as groepszorg_geregistreerd

    from clienten
    left join van_toepassing
        on van_toepassing.client_id = clienten.client_id
    left join afgeronde_registraties
        on afgeronde_registraties.client_id = clienten.client_id

)

select * from definitief
