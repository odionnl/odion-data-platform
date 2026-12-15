/*
    Testen datapunt groepszorg_geregistreerd (verantwoording feitelijk geleverde zorg).

    Vooraf bouwen (alleen nieuwe objecten, bestaande marts blijven ongemoeid):
        poetry run dbt run --select int_check_groepszorg_geregistreerd mart_feitelijk_geleverde_zorg_resultaten

    Alle queries geven alleen aantallen terug, geen cliëntgegevens (dataminimalisatie).
    Beoordelingsperiode: laatste 28 dagen t/m vandaag, gelijk aan de check.
*/

declare @einddatum  date = cast(getdate() as date);
declare @startdatum date = dateadd(day, -28, @einddatum);


/* 1. Uitkomst van het nieuwe datapunt: behaald / niet behaald / niet van toepassing */
select
    case waarde when 1 then '1 behaald' when 0 then '0 niet behaald' else 'NULL n.v.t.' end as uitkomst,
    count(*) as aantal_clienten
from dbo_marts.mart_feitelijk_geleverde_zorg_resultaten
where datapunt = 'groepszorg_geregistreerd'
group by waarde
order by uitkomst;


/* 2. Ter vergelijking: alle datapunten naast elkaar */
select
    datapunt_volgorde,
    datapunt,
    sum(case when waarde = 1 then 1 else 0 end)      as behaald,
    sum(case when waarde = 0 then 1 else 0 end)      as niet_behaald,
    sum(case when waarde is null then 1 else 0 end)  as niet_van_toepassing,
    cast(avg(cast(waarde as decimal(9,4))) as decimal(5,2)) as slagingspercentage
from dbo_marts.mart_feitelijk_geleverde_zorg_resultaten
group by datapunt_volgorde, datapunt
order by datapunt_volgorde;


/* 3. Uursoorten: registraties in de periode van cliënten waarvoor het datapunt
      van toepassing is, per uursoortcategorie, status en uitkomst van de check.
      Een registratie met meerdere activiteiten telt per categorie één keer. */
with check_groepszorg as (
    select client_id, waarde
    from dbo_marts.mart_feitelijk_geleverde_zorg_resultaten
    where datapunt = 'groepszorg_geregistreerd'
      and waarde is not null
),
registraties as (
    select r.groepszorg_registratie_id, r.client_id, r.status, c.waarde
    from dbo_marts.mart_groepszorg_registraties as r
    inner join check_groepszorg as c on c.client_id = r.client_id
    where r.registratie_datum between @startdatum and @einddatum
)
select
    coalesce(a.uursoortcategorie, '(geen activiteit)') as uursoortcategorie,
    r.status,
    r.waarde                                            as check_uitkomst,
    count(distinct r.groepszorg_registratie_id)         as aantal_registraties,
    count(distinct r.client_id)                         as aantal_clienten
from registraties as r
left join dbo_marts.mart_groepszorg_registratie_activiteiten as a
    on a.groepszorg_registratie_id = r.groepszorg_registratie_id
group by coalesce(a.uursoortcategorie, '(geen activiteit)'), r.status, r.waarde
order by uursoortcategorie, r.status, check_uitkomst;


/* 4. Op welke combinatie van uursoortcategorieën rust een 'behaald'?
      Per cliënt met waarde = 1 de categorieën van de afgeronde registraties
      (Aanwezig/Afwezig/No-show) in de periode, daarna geteld per combinatie.
      Veel cliënten met bv. alleen vervoer zou betekenen dat de check te ruim is. */
with behaald as (
    select client_id
    from dbo_marts.mart_feitelijk_geleverde_zorg_resultaten
    where datapunt = 'groepszorg_geregistreerd'
      and waarde = 1
),
categorieen_per_client as (
    select distinct
        r.client_id,
        coalesce(a.uursoortcategorie, '(geen activiteit)') as uursoortcategorie
    from dbo_marts.mart_groepszorg_registraties as r
    inner join behaald as b on b.client_id = r.client_id
    left join dbo_marts.mart_groepszorg_registratie_activiteiten as a
        on a.groepszorg_registratie_id = r.groepszorg_registratie_id
    where r.registratie_datum between @startdatum and @einddatum
      and r.status in ('Aanwezig', 'Afwezig', 'No-show')
),
combinaties as (
    select
        client_id,
        string_agg(uursoortcategorie, ' + ') within group (order by uursoortcategorie) as combinatie
    from categorieen_per_client
    group by client_id
)
select combinatie, count(*) as aantal_clienten
from combinaties
group by combinatie
order by aantal_clienten desc;


/* 5. Waarom 'niet behaald'? Per cliënt met waarde = 0: had die in de periode
      wel registraties (die dus op Aangemaakt bleven staan) of alleen een afspraak? */
with niet_behaald as (
    select client_id
    from dbo_marts.mart_feitelijk_geleverde_zorg_resultaten
    where datapunt = 'groepszorg_geregistreerd'
      and waarde = 0
),
registraties_in_periode as (
    select client_id, count(*) as aantal
    from dbo_marts.mart_groepszorg_registraties
    where registratie_datum between @startdatum and @einddatum
    group by client_id
)
select
    case when r.client_id is null
         then 'alleen afspraak, geen registratie'
         else 'wel registratie(s), niet afgerond' end as reden,
    count(*) as aantal_clienten
from niet_behaald as n
left join registraties_in_periode as r on r.client_id = n.client_id
group by case when r.client_id is null
              then 'alleen afspraak, geen registratie'
              else 'wel registratie(s), niet afgerond' end;
