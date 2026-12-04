-- openEHR-personen: koppeling tussen dossier (ehr_id) en cliënt in Ons Administratie.
-- AVG: alleen koppelvelden. Namen, BSN, geboortedatum en contactgegevens uit de bron
-- worden bewust niet opgenomen.

with bron as (

    select * from {{ source('ons_plan_2', 'onsehrdb_persons') }}

),

definitief as (

    select
        id                          as ehr_persoon_id,
        ehrId                       as ehr_id,
        [type]                      as persoon_type,        -- employee, patient, other
        originatingSystemId         as bronsysteem,
        case
            when [type] = 'patient' and originatingSystemId = 'Administratie'
                then try_cast(originatingSystemItemId as bigint)
        end                         as client_id

    from bron

)

select * from definitief
