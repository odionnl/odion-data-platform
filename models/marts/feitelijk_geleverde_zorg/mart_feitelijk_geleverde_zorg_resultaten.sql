-- Verantwoording feitelijk geleverde zorg: één rij per cliënt in zorg per datapunt
-- (snapshot vandaag). Bedoeld voor Power BI, zodat datapunten als dimensie op een
-- as/slicer gebruikt kunnen worden en er niet per datapunt een aparte measure nodig is.
--
-- Grain: één rij per cliënt per datapunt.
-- waarde = NULL betekent "niet van toepassing" (bv. medicatie_afgetekend als de cliënt geen
-- medicatie heeft). Power BI negeert NULL bij AVERAGE, dus een gemiddelde over waarde geeft
-- direct het slagingspercentage.
--
-- Een score per cliënt staat hier bewust niet in: die wordt in Power BI met DAX berekend
-- (gemiddelde van waarde per cliënt), zodat hij meebeweegt met de geselecteerde datapunten.
--
-- De datapunten worden opgebouwd uit macros/feitelijk_geleverde_zorg.sql: per datapunt het
-- model int_check_<datapunt>. Voeg nieuwe datapunten daar toe, niet hier.
--
-- Cliënt- en locatie-informatie zit bewust niet in deze mart: die komt in Power BI via de
-- relatie op client_id (mart_clienten_actueel / mart_locatiekoppelingen_actueel).

with clienten as (

    select * from {{ ref('int_clienten_in_zorg_actueel') }}

),

-- Intern cliënt-ID van Ons Groepszorg, voor de deep-link naar Groepszorg.
-- Gegroepeerd op client_id zodat de grain (cliënt × datapunt) nooit kan verdubbelen.
groepszorg_clienten as (

    select
        client_id,
        max(groepszorg_client_id) as groepszorg_client_id
    from {{ ref('stg_onsdb__groupcare_clients') }}
    where client_id is not null
    group by client_id

),

datapunten as (

    {% for dp in feitelijk_geleverde_zorg_datapunten() %}
    select
        clienten.client_id,
        '{{ dp.datapunt }}'                     as datapunt,
        {{ sql_tekst(dp.label) }}               as datapunt_label,
        {{ loop.index }}                        as datapunt_volgorde,
        check_{{ loop.index }}.{{ dp.datapunt }} as waarde,
        -- Link alleen als het datapunt van toepassing is
        case
            when check_{{ loop.index }}.{{ dp.datapunt }} is not null
            then {{ feitelijk_geleverde_zorg_url(dp, 'clienten.client_id', 'groepszorg_clienten.groepszorg_client_id') }}
        end                                     as url_ons
    from clienten
    left join groepszorg_clienten
        on groepszorg_clienten.client_id = clienten.client_id
    left join {{ ref('int_check_' ~ dp.datapunt) }} as check_{{ loop.index }}
        on check_{{ loop.index }}.client_id = clienten.client_id
    {% if not loop.last %}union all{% endif %}
    {% endfor %}

)

select
    client_id,
    cast(datapunt as varchar(50))           as datapunt,
    cast(datapunt_label as varchar(100))    as datapunt_label,
    cast(datapunt_volgorde as int)          as datapunt_volgorde,
    cast(waarde as int)                     as waarde,
    cast(url_ons as varchar(200))           as url_ons,
    cast(getdate() as date)                 as peildatum,
    dateadd(day, -{{ var('evaluatieperiode_dagen') }}, cast(getdate() as date)) as startdatum_beoordelingsperiode

from datapunten
