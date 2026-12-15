-- Definities per datapunt voor de verantwoording feitelijk geleverde zorg.
-- Kleine, statische dimensietabel: één rij per datapunt, met de streefwaarde
-- en een leesbare definitie van wanneer het datapunt behaald is.
-- Koppelt in Power BI op `datapunt` aan mart_feitelijk_geleverde_zorg_resultaten,
-- zodat de gerealiseerde score tegen de norm afgezet kan worden.
--
-- De norm is een fractie tussen 0 en 1, op dezelfde schaal als het gemiddelde van waarde in
-- mart_feitelijk_geleverde_zorg_resultaten. Power BI formatteert dit als percentage.
--
-- LET OP: de datapunten, normwaarden en definities zijn organisatiebeleid en staan in
-- macros/feitelijk_geleverde_zorg.sql. Pas ze daar aan, niet hier.

with definities as (

    {% for dp in feitelijk_geleverde_zorg_datapunten() %}
    select
        '{{ dp.datapunt }}'                 as datapunt,
        {{ sql_tekst(dp.label) }}           as datapunt_label,
        {{ loop.index }}                    as datapunt_volgorde,
        {{ dp.norm }}                       as norm,
        {{ sql_tekst(dp.definitie) }}       as definitie
    {% if not loop.last %}union all{% endif %}
    {% endfor %}

)

select
    cast(datapunt as varchar(50))           as datapunt,
    cast(datapunt_label as varchar(100))    as datapunt_label,
    cast(datapunt_volgorde as int)          as datapunt_volgorde,
    cast(norm as decimal(5,2))              as norm,
    cast(definitie as nvarchar(500))        as definitie

from definities
