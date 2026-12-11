WITH
s0 AS (
  -- @qlik L1-9  Fiches: LOAD ...
  SELECT id_fiche, site, gravite, date_fiche, cout FROM fiches
),
s1 AS (
  -- @qlik L11-13  Left Join (Fiches) LOAD AddYears(Max(date_fiche),-2) as seuil Resident Fiches
  SELECT s0.*, r.seuil FROM s0
  CROSS JOIN (SELECT add_months(MAX(date_fiche), -24) AS seuil FROM s0) r
),
s2 AS (
  -- @qlik L15-18  Left Join (Fiches) LOAD id_fiche, If(date_fiche>=seuil,1,0) as recent Resident Fiches
  SELECT s1.*, r.recent FROM s1
  LEFT JOIN (SELECT id_fiche, CASE WHEN date_fiche >= seuil THEN 1 ELSE 0 END AS recent FROM s1) r ON s1.id_fiche = r.id_fiche
),
s3 AS (
  -- @qlik L20-23  Left Join (Fiches) LOAD site, Sum(cout) as cout_site Resident Fiches Group By site
  SELECT s2.*, r.cout_site FROM s2
  LEFT JOIN (SELECT site, SUM(cout) AS cout_site FROM s2 GROUP BY site) r ON s2.site = r.site
),
s4 AS (
  -- @qlik L25-28  Left Join (Fiches) LOAD site, Count(id_fiche) as nb_fiches_site Resident Fiches Group By site
  SELECT s3.*, r.nb_fiches_site FROM s3
  LEFT JOIN (SELECT site, COUNT(id_fiche) AS nb_fiches_site FROM s3 GROUP BY site) r ON s3.site = r.site
),
s5 AS (
  -- @qlik L30-33  Left Join (Fiches) LOAD id_fiche, Round(cout - cout_site/nb_fiches_site, 0.1) as ecart_moyenne Resident Fiches
  SELECT s4.*, r.ecart_moyenne FROM s4
  LEFT JOIN (SELECT id_fiche, ROUND(cout - cout_site * 1.0 / nb_fiches_site, 1) AS ecart_moyenne FROM s4) r ON s4.id_fiche = r.id_fiche
),
s6 AS (
  -- @qlik L35-38  Left Join (Fiches) LOAD id_fiche, If(gravite>=4,'Critique','Standard') as niveau Resident Fiches
  SELECT s5.*, r.niveau FROM s5
  LEFT JOIN (SELECT id_fiche, CASE WHEN gravite >= 4 THEN 'Critique' ELSE 'Standard' END AS niveau FROM s5) r ON s5.id_fiche = r.id_fiche
),
s7 AS (
  -- @qlik L40-44  Left Join (Fiches) LOAD id_fiche, If(niveau='Critique' and recent=1,'P1',If(ecart_moyenne>0,'P2','P3')) as priorite Resident Fiches
  SELECT s6.*, r.priorite FROM s6
  LEFT JOIN (SELECT id_fiche, CASE WHEN niveau = 'Critique' AND recent = 1 THEN 'P1' WHEN ecart_moyenne > 0 THEN 'P2' ELSE 'P3' END AS priorite FROM s6) r ON s6.id_fiche = r.id_fiche
)
SELECT * FROM s7