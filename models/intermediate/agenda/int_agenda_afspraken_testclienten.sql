-- Ons Agenda-afspraken waarbij minstens één testcliënt (int_testclienten) is uitgenodigd.
-- Centrale definitie voor de splitsing tussen mart_agenda_* (zonder) en mart_agenda_*_testclienten (alleen deze).
-- Grain: één rij per afspraak_id.

with genodigden as (

    select * from {{ ref('int_agenda_genodigden') }}

),

testclienten as (

    select * from {{ ref('int_testclienten') }}

)

select distinct g.afspraak_id
from genodigden g
inner join testclienten t
    on t.client_id = g.client_id
where g.afspraak_id is not null
