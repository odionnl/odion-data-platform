-- Financiering van de cliënt op de datum van elke groepszorg-registratie.
-- Grain: één rij per registratie × financieringstype dat op de registratiedatum geldig was.
-- Koppel-mart naast mart_groepszorg_registraties (relatie op groepszorg_registratie_id, 1:N).
--
-- Geldig = zorglegitimatie met startdatum <= registratie_datum en
-- (einddatum leeg of einddatum >= registratie_datum) — einddatum telt mee (inclusief).
-- Datums zijn de geknipte datums uit stg_onsdb__care_orders (zoals mart_zorglegitimaties).
--
-- Registraties zonder geldige zorglegitimatie krijgen één rij met lege financieringstype-kolommen,
-- zodat elke registratie in deze mart voorkomt.

with registraties as (

    select
        groepszorg_registratie_id,
        client_id,
        registratie_datum
    from {{ ref('mart_groepszorg_registraties') }}

),

zorglegitimaties as (

    select
        client_id,
        financieringstype_id,
        startdatum,
        einddatum
    from {{ ref('stg_onsdb__care_orders') }}

),

financieringstypen as (

    select
        financieringstype_id,
        financieringstype_naam
    from {{ ref('stg_onsdb__finance_types') }}

),

geldig_per_type as (

    -- Per registratie en financieringstype: hoeveel legitimaties van dat type geldig waren.

    select
        r.groepszorg_registratie_id,
        z.financieringstype_id,
        count(*)                                            as aantal_geldige_legitimaties

    from registraties r
    inner join zorglegitimaties z
        on z.client_id = r.client_id
       and z.startdatum <= r.registratie_datum
       and (z.einddatum is null or z.einddatum >= r.registratie_datum)

    group by r.groepszorg_registratie_id, z.financieringstype_id

),

definitief as (

    select
        r.groepszorg_registratie_id,
        g.financieringstype_id,
        case
            when g.groepszorg_registratie_id is null then null
            else coalesce(ft.financieringstype_naam, 'Onbekend')
        end                                                 as financieringstype_op_registratiedatum,
        coalesce(g.aantal_geldige_legitimaties, 0)          as aantal_geldige_legitimaties

    from registraties r
    left join geldig_per_type g
        on g.groepszorg_registratie_id = r.groepszorg_registratie_id
    left join financieringstypen ft
        on ft.financieringstype_id = g.financieringstype_id

)

select * from definitief
