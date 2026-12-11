-- Ons Agenda-afspraken op reeksniveau: één rij per afspraak (eenmalig of herhalende reeks).
-- Dimensie voor mart_agenda_afspraak_momenten en mart_agenda_deelnames (join op afspraak_id).
-- All-time (geen venster), met is_actief berekend op GETDATE(). Logica: zie int_agenda_afspraken.
-- Afspraken waarbij een testcliënt is uitgenodigd zijn uitgesloten (int_agenda_afspraken_testclienten);
-- die staan in mart_agenda_afspraken_testclienten.
-- Grain: één rij per afspraak_id.

with afspraken as (

    select * from {{ ref('int_agenda_afspraken') }}

),

testclient_afspraken as (

    select * from {{ ref('int_agenda_afspraken_testclienten') }}

)

select a.*
from afspraken a
where not exists (
    select 1
    from testclient_afspraken t
    where t.afspraak_id = a.afspraak_id
)
