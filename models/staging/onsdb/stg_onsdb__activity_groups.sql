with bron as (

    select * from {{ source('ons_plan_2', 'activity_groups') }}

),

definitief as (

    select
        objectId                as activiteitgroep_id,
        description             as activiteitgroep_naam,
        createdAt               as aangemaakt_op,
        updatedAt               as gewijzigd_op

    from bron

)

select * from definitief
