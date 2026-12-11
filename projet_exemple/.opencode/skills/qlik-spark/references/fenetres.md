# Previous/Peek, RowNo, AutoNumber, Distinct, CrossTable

Extrait des regles de traduction Qlik vers Spark SQL.

### 4.13 `Previous()` / `Peek()` avec `Order By`

```qlik
LOAD *, If(site=Previous(site), date_fiche-Previous(date_fiche)) as jours
Resident T Order By site, date_fiche;
```
```sql
SELECT *,
       CASE WHEN site = LAG(site) OVER w
            THEN datediff(date_fiche, LAG(date_fiche) OVER w) END AS jours
FROM t
WINDOW w AS (PARTITION BY site ORDER BY date_fiche)
```

Cumul : `SUM(x) OVER (PARTITION BY k ORDER BY d ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)`.
Toujours fournir un `ORDER BY` explicite : Spark ne garantit aucun ordre.

### 4.14 `RowNo()` / `RecNo()` / `AutoNumber()`

- `RowNo()` : `ROW_NUMBER() OVER (ORDER BY <ordre explicite>)`. Sans
  `PARTITION BY`, une seule partition : à éviter sur gros volumes. Si seul un
  identifiant unique est nécessaire : `monotonically_increasing_id()`.
- `AutoNumber(expr)` : `xxhash64(col1, col2)` (stable, sans tri global).
  `DENSE_RANK() OVER (ORDER BY ...)` seulement sur petites tables. Les entiers
  d'`AutoNumber` n'ont de sens que dans un rechargement : ne pas les comparer
  entre exécutions.

### 4.15 `Distinct`, jointures nommées

`Distinct` -> `SELECT DISTINCT`. `Inner Join` -> `INNER JOIN`, `Outer Join` ->
`FULL OUTER JOIN`, `Right Join` -> `RIGHT JOIN`, `Join` seul -> `FULL OUTER JOIN`.

### 4.16 `CrossTable`, `While IterNo()`

```sql
SELECT id, stack(2, 'jan', jan, 'fev', fev) AS (mois, valeur) FROM t   -- CrossTable
SELECT id, explode(sequence(1, n)) AS i FROM t                          -- While IterNo()
```

---
