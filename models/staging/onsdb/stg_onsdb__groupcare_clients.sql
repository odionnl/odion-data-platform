with bron as (

    select * from {{ source('ons_plan_2', 'groupcare_clients') }}

),

definitief as (

    select
        id              as groepszorg_client_id,
        external_id     as client_id  -- ObjectId in Ons Administratie (→ stg_onsdb__clients)

    from bron

)

select * from definitief
