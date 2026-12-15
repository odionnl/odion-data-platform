{#
    Datapunten voor de verantwoording feitelijk geleverde zorg.

    Dit is de enige plek waar de lijst met datapunten staat. De twee marts in
    models/marts/feitelijk_geleverde_zorg/ worden hieruit opgebouwd:
      - mart_feitelijk_geleverde_zorg_definities (één rij per datapunt)
      - mart_feitelijk_geleverde_zorg_resultaten (één rij per cliënt per datapunt)

    Een score per cliënt staat bewust niet in de marts: die wordt in Power BI met DAX berekend,
    zodat hij meebeweegt met de datapunten die in de slicer geselecteerd zijn.

    Per datapunt:
      datapunt   technische naam. Er moet een model int_check_<datapunt> bestaan met de kolommen
                 client_id en <datapunt> (1 = behaald, 0 = niet behaald, NULL = niet van toepassing).
                 Het model bevat één rij per cliënt uit int_clienten_in_zorg_actueel.
      label      leesbare naam voor Power BI
      norm       streefwaarde als fractie tussen 0 en 1 (organisatiebeleid)
      definitie  leesbare definitie van wanneer het datapunt behaald is (organisatiebeleid)
      url        optioneel: ONS-pagina waar het datapunt te controleren is (kolom url_ons).
                 'dossier:<pad>' = ONS-dossier (bv. 'dossier:care_plan'), 'medicatie' = ONS-medicatie,
                 'groepszorg' = laatste registraties in Ons Groepszorg.
                 Weglaten als er geen passende pagina is.

    De volgorde in de lijst is de sorteervolgorde in Power BI (datapunt_volgorde).

    Nieuw datapunt toevoegen:
      1. Maak models/intermediate/feitelijk_geleverde_zorg/int_check_<datapunt>.sql en documenteer het
         in _feitelijk_geleverde_zorg__models.yml in die map.
      2. Voeg hieronder een regel toe.
      De marts en Power BI pakken het nieuwe datapunt daarna vanzelf op.
#}

{% macro feitelijk_geleverde_zorg_datapunten() %}
    {{ return([
        {
            'datapunt':  'actueel_zorgplan',
            'label':     'Actueel zorgplan',
            'norm':      0.75,
            'url':       'dossier:care_plan',
            'definitie': "Op de peildatum is er een geldig zorgplan aanwezig voor de cliënt met de status 'actief'."
        },
        {
            'datapunt':  'recente_rapportages',
            'label':     'Recente rapportages',
            'norm':      0.90,
            'url':       'dossier:reports',
            'definitie': "In de beoordelingsperiode is er minimaal 1 rapportage gedaan. Dit mag elke vorm van rapportage zijn (Rapportage, Medisch, Stemming, etc.)."
        },
        {
            'datapunt':  'medicatie_afgetekend',
            'label':     'Medicatie afgetekend',
            'norm':      0.90,
            'url':       'medicatie',
            'definitie': "In de beoordelingsperiode is minimaal 1 keer de voorgeschreven medicatie in het toedienoverzicht van de cliënt toegediend, aangereikt of klaargezet."
        },
        {
            'datapunt':  'zorgdossier_bekeken',
            'label':     'Zorgdossier bekeken',
            'norm':      0.90,
            'definitie': "In de beoordelingsperiode is het zorgdossier minimaal 1 keer geopend of aangepast door een zorgmedewerker. Deze zorgmedewerker heeft minimaal 1 keer op het rooster gestaan van de locatie van de cliënt in de beoordelingsperiode."
        },
        {
            'datapunt':  'groepszorg_geregistreerd',
            'label':     'Groepszorg geregistreerd',
            'norm':      0.90,
            'url':       'groepszorg',
            'definitie': "In de beoordelingsperiode is minimaal 1 groepszorgregistratie (bv. dagbesteding) afgerond met de status Aanwezig, Afwezig of No-show. Alleen voor cliënten met groepszorg in de beoordelingsperiode."
        },
    ]) }}
{% endmacro %}


{# Tekst als T-SQL unicode-literal (N'...'), met enkele aanhalingstekens geëscaped. #}
{% macro sql_tekst(tekst) %}N'{{ tekst | replace("'", "''") }}'{% endmacro %}


{#
    Deep-link naar ONS voor een datapunt (sleutel 'url' uit de lijst hierboven), of NULL.
    client_id            kolom met het cliënt-ID uit Ons Administratie
    groepszorg_client_id kolom met het interne cliënt-ID uit Ons Groepszorg (voor 'groepszorg')
#}
{% macro feitelijk_geleverde_zorg_url(dp, client_id, groepszorg_client_id) -%}
    {%- set url = dp.get('url') -%}
    {%- if url is none -%}
        cast(null as varchar(200))
    {%- elif url == 'medicatie' -%}
        {{ ons_medicatie_url(client_id) }}
    {%- elif url == 'groepszorg' -%}
        {{ ons_groepszorg_url(groepszorg_client_id) }}
    {%- elif url.startswith('dossier:') -%}
        {{ ons_dossier_url(url[8:], client_id) }}
    {%- else -%}
        {{ exceptions.raise_compiler_error("Onbekende url '" ~ url ~ "' bij datapunt " ~ dp.datapunt) }}
    {%- endif -%}
{%- endmacro %}
