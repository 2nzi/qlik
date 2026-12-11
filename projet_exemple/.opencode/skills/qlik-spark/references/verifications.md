# Verifications et jeu de test

Extrait des regles de traduction Qlik vers Spark SQL.

## 7. Vérifications obligatoires après chaque étape traduite

Règles de cardinalité à contrôler (nombre de lignes avant / après) :

| Étape Qlik | Lignes après |
|---|---|
| Left Join, clé unique à droite | inchangé |
| Left Join, clé non unique à droite | somme, par clé, des correspondances (>= avant) |
| Left Join sans champ commun, droite de 1 ligne | inchangé |
| Left Join sans champ commun, droite de M lignes | N x M |
| Left Join Resident + Group By sur la clé | inchangé |
| Concatenate | N1 + N2 (après filtre) |
| ApplyMap | inchangé |
| Preceding load | inchangé (sauf `Where`) |

Pour chaque table : comparer **nombre de lignes**, **schéma** (noms et types) et
**somme d'une colonne numérique** entre la sortie Qlik et la sortie Spark.
Un écart de lignes après un `LEFT JOIN` indique presque toujours une clé non
unique.

Contrôle SQL type :

```sql
SELECT COUNT(*) AS n, SUM(montant) AS s FROM resultat;
SELECT cle, COUNT(*) FROM droite GROUP BY cle HAVING COUNT(*) > 1;  -- clé unique ?
```

## 8. Jeu de test de référence

Le script `exploration_left_join_qlik.qvs` contient 15 cas sur 10 fiches
fictives (somme `cout` = 1910, `vCas` de 1 à 15). Résultats attendus (calculés
par simulation de la règle de join, à confirmer dans Qlik) :

| Cas | Sujet | Lignes | Somme cout |
|---|---|---|---|
| 1 | clé simple unique | 10 | 1910 |
| 2 | clé non unique à droite | 14 | 2360 |
| 3 | clé composite involontaire | 10 | 1910 (3 correspondances seulement) |
| 4 | seuil global (Max) | 10 | 1910 |
| 5 | AddYears sans clé ni agrégat | 100 | 19100 |
| 6 | chaîne, clé `site` | 10, 30, 354 | 1910, 5410, 57310 |
| 7 | chaîne, clé `id_fiche` | 10, 10, 10 | 1910 |
| 8 | Where dans le join | 10 | 1910 |
| 9 | Group By + join | 10 | 1910 |
| 10 | LOAD * Resident | 10 | 1910 |
| 11 | Previous + Order By | 10 | 1910 |
| 12 | ApplyMap | 10 | 1910 |
| 13 | clé synthétique | 10 | 1910 |
| 14 | version propre de la chaîne | 10 | 1910 |
| 15 | ApplyMap, mapping doublonné | 10 | 1910 |

Utiliser ces cas comme tests de non-régression du traducteur.

---
