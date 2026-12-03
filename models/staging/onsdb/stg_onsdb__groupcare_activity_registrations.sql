with bron as (

    select * from {{ source('ons_plan_2', 'groupcare_activity_registrations') }}

),

definitief as (

    select
        id                      as groepszorg_activiteit_registratie_id,
        activity_id             as groepszorg_activiteit_id,     -- → stg_onsdb__groupcare_activities
        registration_id         as groepszorg_registratie_id,    -- → stg_onsdb__groupcare_registrations
        cast(declared as int)   as is_declarabel,
        created_at              as aangemaakt_op,
        updated_at              as gewijzigd_op

    from bron

)

select * from definitief
