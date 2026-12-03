with bron as (

    select * from {{ source('ons_plan_2', 'groupcare_employee_registrations') }}

),

definitief as (

    select
        id                      as groepszorg_medewerker_registratie_id,
        employee_id             as groepszorg_medewerker_id,     -- → stg_onsdb__groupcare_employees
        registration_id         as groepszorg_registratie_id,    -- → stg_onsdb__groupcare_registrations
        cast(verifier as int)   as is_fiatteur,
        created_at              as aangemaakt_op,
        updated_at              as gewijzigd_op

    from bron

)

select * from definitief
