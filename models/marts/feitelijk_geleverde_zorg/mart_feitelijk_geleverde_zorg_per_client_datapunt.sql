-- Verantwoording feitelijk geleverde zorg in long format: één rij per cliënt in zorg per
-- datapunt. Bedoeld voor Power BI, zodat datapunten als dimensie op een as/slicer gebruikt
-- kunnen worden en er niet per datapunt een aparte measure nodig is.
-- Dit is de basis: mart_feitelijk_geleverde_zorg_per_client is hiervan de brede variant.
--
-- Grain: één rij per cliënt per datapunt.
-- waarde = NULL betekent "niet van toepassing" (bv. medicatie_afgetekend als de cliënt geen
-- medicatie heeft). Power BI negeert NULL bij AVERAGE, dus een gemiddelde over waarde geeft
-- direct het slagingspercentage.
--
-- De datapunten worden opgebouwd uit macros/feitelijk_geleverde_zorg.sql: per datapunt het
-- model int_check_<datapunt>. Voeg nieuwe datapunten daar toe, niet hier.
--
-- Locatie-informatie zit bewust niet in deze mart: die komt in Power BI via de
-- relatie op client_id (mart_clienten_actueel / mart_locatiekoppelingen_actueel).

with clienten as (

    select * from {{ ref('int_clienten_in_zorg_actueel') }}

),

datapunten as (

    {% for dp in feitelijk_geleverde_zorg_datapunten() %}
    select
        clienten.client_id,
        '{{ dp.datapunt }}'                     as datapunt,
        {{ sql_tekst(dp.label) }}               as datapunt_label,
        {{ loop.index }}                        as datapunt_volgorde,
        check_{{ loop.index }}.{{ dp.datapunt }} as waarde
    from clienten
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
    cast(getdate() as date)                 as peildatum

from datapunten
