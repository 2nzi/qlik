WITH
s0 AS (
  -- @qlik L1-9  Fiches: LOAD ...
  SELECT id_fiche, site, gravite, date_fiche, cout FROM fiches
),
s1 AS (
  -- @qlik L11-13  Left Join (Fiches) LOAD AddYears(date_fiche,-2) as date_moins_2 Resident Fiches   (sans cle ni agregat)
  SELECT s0.*, r.date_moins_2 FROM s0
  LEFT JOIN (SELECT add_months(date_fiche, -24) AS date_moins_2 FROM s0) r ON 1 = 1
),
s2 AS (
  -- @qlik L15-18  Left Join (Fiches) LOAD id_fiche, If(gravite>=4,'Critique','Standard') as niveau Resident Fiches
  SELECT s1.*, r.niveau FROM s1
  LEFT JOIN (SELECT id_fiche, CASE WHEN gravite >= 4 THEN 'Critique' ELSE 'Standard' END AS niveau FROM s1) r ON s1.id_fiche = r.id_fiche
)
SELECT * FROM s2
