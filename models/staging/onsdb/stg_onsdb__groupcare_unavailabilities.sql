with bron as (

    select * from {{ source('ons_plan_2', 'groupcare_unavailabilities') }}

),

definitief as (

    select
        id                      as groepszorg_groepsafwezigheid_id,
        group_id                as groepszorg_groep_id,
        start_date              as startdatum,
        end_date                as einddatum,
        cast(archived as int)   as is_gearchiveerd,
        created_at              as aangemaakt_op,
        updated_at              as gewijzigd_op

    from bron

)

select * from definitief
