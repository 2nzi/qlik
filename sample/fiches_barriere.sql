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
  -- @qlik L25-31  Left Join (Fiches) LOAD * INLINE [site, responsable ...]
  SELECT s3.*, r.responsable FROM s3
  LEFT JOIN (SELECT 'Brest' AS site, 'Martin' AS responsable UNION ALL SELECT 'Brest', 'Lucas' UNION ALL SELECT 'Rennes', 'Durand' UNION ALL SELECT 'Nantes', 'Moreau') r ON s3.site = r.site
),
s5 AS (
  -- @qlik L33-36  Left Join (Fiches) LOAD id_fiche, If(gravite>=4,'Critique','Standard') as niveau Resident Fiches
  SELECT s4.*, r.niveau FROM s4
  LEFT JOIN (SELECT id_fiche, CASE WHEN gravite >= 4 THEN 'Critique' ELSE 'Standard' END AS niveau FROM s4) r ON s4.id_fiche = r.id_fiche
)
SELECT * FROM s5
