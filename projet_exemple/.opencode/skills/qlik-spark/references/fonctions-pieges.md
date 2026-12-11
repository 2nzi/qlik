# Fonctions et pieges de comportement

Extrait des regles de traduction Qlik vers Spark SQL.

## 5. Fonctions

| Qlik | Spark SQL |
|---|---|
| `AddYears(d, n)` | `add_months(d, 12*n)` (pas de `add_years`) |
| `AddMonths(d, n)` | `add_months(d, n)` |
| `Date#(x,'YYYY-MM-DD')` | `to_date(x, 'yyyy-MM-dd')` (casse des motifs différente) |
| `Today()` / `Now()` | `current_date()` / `current_timestamp()` |
| `Year(d)`, `Month(d)` | `year(d)`, `month(d)` |
| `MonthStart(d)` | `trunc(d, 'MM')` |
| `If(c, a, b)` | `CASE WHEN c THEN a ELSE b END` |
| `If(c, a)` (sans else) | `CASE WHEN c THEN a END` |
| `Match(x,'a','b')` | `x IN ('a','b')` |
| `Len(Trim(x))>0` | `trim(x) <> ''` |
| `IsNull(x)` | `x IS NULL` |
| `SubField(x,'\|',1)` | `split(x, '\\|')[0]` (regex, échapper) |
| `Left(x,3)`, `Len(x)` | `left(x,3)`, `length(x)` |
| `Count(Distinct x)` | `COUNT(DISTINCT x)` |
| `a & b` | `concat_ws('', a, b)` |

---

## 6. Pièges de comportement

1. **`&` vs `concat`** : Qlik traite `NULL` comme vide. `concat(a,b)` renvoie
   `NULL` si un argument est nul. Utiliser `concat_ws('', a, b)`.
2. **`Join` sans mot-clé** : outer join, pas left.
3. **Clés nulles** : `NULL = NULL` ne rapproche rien dans un join, en Qlik comme
   en Spark. Une fenêtre `PARTITION BY` regroupe en revanche les `NULL`
   (voir 4.7, `[A VERIFIER]`).
4. **Casse des noms de champs** : sensible dans Qlik, insensible par défaut dans
   Spark SQL. Deux champs `Site` et `site` d'une même table Qlik entrent en
   conflit en Spark.
5. **Format de date** : motifs Qlik (`YYYY`, `DD`) != motifs Spark (`yyyy`, `dd`).
6. **Ordre** : aucun ordre implicite en Spark. Tout `Previous`/`Peek`/`RowNo`
   exige un `ORDER BY` explicite.
7. **Les lignes d'un join Qlik peuvent exploser** : toujours calculer le nombre
   de lignes attendu avant de traduire (voir section 7).

---
