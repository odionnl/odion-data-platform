-- BEM-VG-lijsten (Klinimetrie): uitkomst per afgeronde lijst.
-- Alleen afgeronde lijsten (status C), op basis van de nieuwste versie van elke lijst.
-- Testcliënten (int_testclienten) zijn uitgesloten.
-- AVG: geen vrije tekst en geen namen; alleen client_id, datums en gecodeerde uitkomsten.
-- Grain: één rij per lijst_id.

with composities as (

    select * from {{ ref('stg_onsdb__onsehrdb_versioned_compositions') }}
    where status = 'C'

),

afspraken as (

    select * from {{ ref('stg_onsdb__onsehrdb_bem_vg_afspraken') }}

),

personen as (

    select * from {{ ref('stg_onsdb__onsehrdb_persons') }}
    where client_id is not null

),

testclienten as (

    select * from {{ ref('int_testclienten') }}

),

lijsten as (

    select
        c.compositie_id                                             as lijst_id,
        p.client_id,
        cast(coalesce(c.gebeurtenis_op, c.aangemaakt_op) as date)   as afnamedatum,
        a.categorie_code,
        case a.categorie_code
            when 'at72.1' then 1
            when 'at73.1' then 2
            when 'at74.1' then 3
            when 'at75.1' then 4
            when 'at76.1' then 5
        end                                                         as categorie_nummer,
        a.categorie,
        a.medicijnrol,
        a.datum_communicatie_arts,
        a.datum_communicatie_apotheek,
        a.datum_opname_ondersteuningsplan,
        c.aangemaakt_op,
        c.gewijzigd_op
    from composities c
    inner join afspraken a
        on a.compositieversie_id = c.laatste_versie_id
    inner join personen p
        on p.ehr_id = c.ehr_id
    where not exists (
        select 1 from testclienten t where t.client_id = p.client_id
    )

),

definitief as (

    select
        lijsten.*,
        row_number() over (
            partition by client_id
            order by afnamedatum, aangemaakt_op, lijst_id
        )                                                           as volgnummer_client,
        case when row_number() over (
            partition by client_id
            order by afnamedatum desc, aangemaakt_op desc, lijst_id desc
        ) = 1 then 1 else 0 end                                     as is_laatste_lijst
    from lijsten

)

select * from definitief
