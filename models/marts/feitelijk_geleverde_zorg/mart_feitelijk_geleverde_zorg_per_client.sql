-- Verantwoording feitelijk geleverde zorg per cliënt in zorg (snapshot vandaag).
-- Brede variant van mart_feitelijk_geleverde_zorg_per_client_datapunt: één rij per cliënt,
-- één kolom per datapunt, plus een totaalscore en deep-links naar ONS.
--
-- De datapuntkolommen worden opgebouwd uit macros/feitelijk_geleverde_zorg.sql.
-- Voeg nieuwe datapunten daar toe, niet hier.

with clienten as (

    select * from {{ ref('int_clienten_in_zorg_actueel') }}

),

datapunten as (

    select * from {{ ref('mart_feitelijk_geleverde_zorg_per_client_datapunt') }}

),

per_client as (

    select
        client_id,

        -- Eén kolom per datapunt: 1 = behaald, 0 = niet behaald, NULL = niet van toepassing
        {% for dp in feitelijk_geleverde_zorg_datapunten() %}
        max(case when datapunt = '{{ dp.datapunt }}' then waarde end) as {{ dp.datapunt }},
        {% endfor %}

        -- Score: gemiddelde over de datapunten die voor deze cliënt van toepassing zijn.
        -- AVG slaat NULL (niet van toepassing) over, dus de deler past zich vanzelf aan.
        -- Fractie tussen 0 en 1 (bv. 0.67) — Power BI formatteert dit als percentage.
        cast(round(avg(cast(waarde as decimal(9,6))), 2) as decimal(5,2)) as client_score

    from datapunten
    group by client_id

),

definitief as (

    select
        clienten.client_id,
        clienten.client_naam,

        {% for dp in feitelijk_geleverde_zorg_datapunten() %}
        per_client.{{ dp.datapunt }},
        {% endfor %}

        per_client.client_score,

        -- Deep-links naar ONS per check. Medicatie-url alleen als de check van toepassing is,
        -- zodat Power BI geen link toont bij cliënten zonder medicatie.
        {{ ons_dossier_url('care_plan', 'clienten.client_id') }} as url_ons_zorgplan,
        {{ ons_dossier_url('reports', 'clienten.client_id') }}   as url_ons_rapportages,
        case
            when per_client.medicatie_afgetekend is not null
            then {{ ons_medicatie_url('clienten.client_id') }}
        end                                                     as url_ons_medicatie,

        -- Metadata
        cast(getdate() as date)                                 as peildatum,
        dateadd(day, -{{ var('evaluatieperiode_dagen') }}, cast(getdate() as date)) as startdatum

    from clienten
    left join per_client
        on per_client.client_id = clienten.client_id

)

select * from definitief
