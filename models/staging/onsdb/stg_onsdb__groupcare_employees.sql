with bron as (

    select * from {{ source('ons_plan_2', 'groupcare_employees') }}

),

definitief as (

    select
        id              as groepszorg_medewerker_id,
        external_id     as medewerker_id  -- ObjectId in Ons Administratie (→ stg_onsdb__employees)

    from bron

)

select * from definitief
