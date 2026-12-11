-- Ons Agenda-afspraken waarbij minstens één testcliënt is uitgenodigd: tegenhanger van mart_agenda_afspraken.
-- Bedoeld om rapportages te testen zonder echte cliëntafspraken. Let op: andere genodigden van deze
-- afspraken (medewerkers, eventueel ook echte cliënten) zijn wél echt.
-- All-time (geen venster), met is_actief berekend op GETDATE(). Logica: zie int_agenda_afspraken.
-- Grain: één rij per afspraak_id.

with afspraken as (

    select * from {{ ref('int_agenda_afspraken') }}

),

testclient_afspraken as (

    select * from {{ ref('int_agenda_afspraken_testclienten') }}

)

select a.*
from afspraken a
inner join testclient_afspraken t
    on t.afspraak_id = a.afspraak_id
