-- Activiteiten per groepszorg-registratie: één rij per registratie × activiteit.
-- Koppel-mart naast mart_groepszorg_registraties (relatie op groepszorg_registratie_id).
-- Bevat alleen registraties die ook in mart_groepszorg_registraties staan
-- (dus geen verwijderde registraties en geen testcliënten).

with registraties as (

    select groepszorg_registratie_id from {{ ref('mart_groepszorg_registraties') }}

),

activiteit_registraties as (

    select * from {{ ref('stg_onsdb__groupcare_activity_registrations') }}

),

gc_activiteiten as (

    select * from {{ ref('stg_onsdb__groupcare_activities') }}

),

activiteiten as (

    select * from {{ ref('stg_onsdb__activities') }}

),

activiteitgroepen as (

    select * from {{ ref('stg_onsdb__activity_groups') }}

),

definitief as (

    select
        ar.groepszorg_activiteit_registratie_id,
        ar.groepszorg_registratie_id,
        a.activiteit_id,
        a.identificatienummer                   as activiteit_nummer,
        a.beschrijving                          as activiteit_beschrijving,
        a.activiteitgroep_id,
        ag.activiteitgroep_naam                 as uursoortcategorie,
        ar.is_declarabel,
        ar.aangemaakt_op,
        ar.gewijzigd_op

    from activiteit_registraties ar
    inner join registraties r
        on r.groepszorg_registratie_id = ar.groepszorg_registratie_id
    left join gc_activiteiten ga
        on ga.groepszorg_activiteit_id = ar.groepszorg_activiteit_id
    left join activiteiten a
        on a.activiteit_id = ga.activiteit_id
    left join activiteitgroepen ag
        on ag.activiteitgroep_id = a.activiteitgroep_id

)

select * from definitief
