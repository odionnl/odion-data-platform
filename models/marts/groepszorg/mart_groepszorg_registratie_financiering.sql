-- Financiering van de cliënt op de datum van elke groepszorg-registratie.
-- Eén rij per registratie (1-op-1 met mart_groepszorg_registraties).
--
-- Geldig = zorglegitimatie met startdatum <= registratie_datum en
-- (einddatum leeg of einddatum >= registratie_datum) — einddatum telt mee (inclusief).
-- Datums zijn de geknipte datums uit stg_onsdb__care_orders (zoals mart_zorglegitimaties).
--
-- Bij meerdere geldige legitimaties op één dag:
--   - is_jeugdwet_op_registratiedatum = 1 als er minstens één Jeugdwet is
--   - financieringstype_op_registratiedatum = hoogste prioriteit, zelfde rangorde als
--     int_clienten_financiering_actueel (ZZP > WMO > Jeugdwet > PGB > Onderaanneming > overig)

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

geldige_legitimaties as (

    -- Eén rij per registratie × geldige legitimatie op de registratiedatum.

    select
        r.groepszorg_registratie_id,
        coalesce(ft.financieringstype_naam, 'Onbekend')     as financieringstype_naam,
        row_number() over (
            partition by r.groepszorg_registratie_id
            order by
                case coalesce(ft.financieringstype_naam, '')
                    when 'Zorgzwaartepakket' then 1
                    when 'Wet maatschappelijke ondersteuning' then 2
                    when 'Jeugdwet' then 3
                    when 'PGB' then 4
                    when 'Onderaanneming' then 5
                    else 999
                end,
                ft.financieringstype_naam
        )                                                   as prioriteit

    from registraties r
    inner join zorglegitimaties z
        on z.client_id = r.client_id
       and z.startdatum <= r.registratie_datum
       and (z.einddatum is null or z.einddatum >= r.registratie_datum)
    left join financieringstypen ft
        on ft.financieringstype_id = z.financieringstype_id

),

per_registratie as (

    select
        groepszorg_registratie_id,
        max(case when prioriteit = 1 then financieringstype_naam end)      as financieringstype_op_registratiedatum,
        max(case when financieringstype_naam = 'Jeugdwet' then 1 else 0 end) as is_jeugdwet_op_registratiedatum,
        count(*)                                                            as aantal_geldige_legitimaties

    from geldige_legitimaties

    group by groepszorg_registratie_id

),

definitief as (

    select
        r.groepszorg_registratie_id,
        pr.financieringstype_op_registratiedatum,
        coalesce(pr.is_jeugdwet_op_registratiedatum, 0)     as is_jeugdwet_op_registratiedatum,
        coalesce(pr.aantal_geldige_legitimaties, 0)         as aantal_geldige_legitimaties

    from registraties r
    left join per_registratie pr
        on pr.groepszorg_registratie_id = r.groepszorg_registratie_id

)

select * from definitief
