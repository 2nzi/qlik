# Concatenate, Mapping/ApplyMap, Exists

Extrait des regles de traduction Qlik vers Spark SQL.

### 4.10 `Concatenate`

```qlik
Concatenate (T1) LOAD a, b, 'Objectif' as c Resident T2
Where Len(Trim(b))>0;
```
```sql
SELECT a, b, CAST(NULL AS STRING) AS c FROM t1
UNION ALL
SELECT a, b, 'Objectif' AS c FROM t2 WHERE b IS NOT NULL AND trim(b) <> ''
```

- `UNION ALL` SQL aligne par **position** : même ordre de colonnes des deux
  côtés, colonnes manquantes ajoutées en `CAST(NULL AS type)`.
- En DataFrame : `df1.unionByName(df2, allowMissingColumns=True)`.
- **Concaténation automatique** : si un LOAD produit exactement le même
  ensemble de champs qu'une table existante, Qlik concatène sans mot-clé, sauf
  `NoConcatenate`. Le traducteur doit détecter ce cas sur les schémas suivis.
- Ensembles de champs différents sans `Concatenate` : table séparée (risque de
  clé synthétique si >= 2 champs communs). Spark n'a aucune association
  implicite : chaque lien doit être un `JOIN` explicite.

### 4.11 `Mapping LOAD` + `ApplyMap`

```qlik
MapResp: Mapping LOAD site, responsable FROM m.qvd (qvd);
LOAD *, ApplyMap('MapResp', site, 'Inconnu') as responsable ...
```
```sql
SELECT t.*, COALESCE(m.responsable, 'Inconnu') AS responsable
FROM t
LEFT JOIN (SELECT site, MIN(responsable) AS responsable
           FROM mapping GROUP BY site) m
  ON t.site = m.site
```

- Aucune duplication de lignes (le mapping est dédoublonné par le `GROUP BY`).
- `[A VERIFIER]` Quelle valeur Qlik garde pour une clé présente deux fois dans
  le mapping : `MIN` n'est qu'un choix déterministe, pas forcément celui de Qlik.
- Petit mapping : ajouter `/*+ BROADCAST(m) */`.
- Sans 3e argument, `ApplyMap` renvoie la valeur de la clé elle-même quand elle
  est absente (pas `NULL`) : `COALESCE(m.responsable, t.site)`.

### 4.12 `Where Exists(champ)`

```sql
SELECT * FROM t LEFT SEMI JOIN autre a ON t.k = a.k      -- Exists
SELECT * FROM t LEFT ANTI JOIN autre a ON t.k = a.k      -- Not Exists
```
