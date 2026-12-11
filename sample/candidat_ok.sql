WITH
s0 AS (SELECT id_fiche, site, gravite, date_fiche, cout FROM fiches),
s1 AS (SELECT s0.*, add_months(date_fiche, -24) AS date_moins_2 FROM s0),
s2 AS (SELECT s1.*, CASE WHEN gravite >= 4 THEN 'Critique' ELSE 'Standard' END AS niveau FROM s1)
SELECT * FROM s2
