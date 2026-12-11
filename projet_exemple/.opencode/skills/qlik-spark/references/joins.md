# Joins, self-joins, valeurs globales, Where dans un join

Extrait des regles de traduction Qlik vers Spark SQL.

## 2. Comment Qlik joint (à connaître avant toute traduction)

- `Left Join (T) LOAD ... ;` : le LOAD est la table de droite, `T` la table de
  gauche. `T` est **modifiée** (colonnes ajoutées), aucune nouvelle table.
- Il n'y a **pas de `ON`**. La clé = **tous les champs de même nom** présents à
  la fois dans `T` (à cet instant) et dans la sortie du LOAD. Casse comprise.
- Un champ de plus dans le LOAD, du même nom qu'un champ de `T`, devient une
  condition de join en plus, sans erreur.
- Aucun champ commun : **produit cartésien**.
- Clé non unique côté droit : la ligne gauche est **dupliquée** une fois par
  correspondance.
- Aucune correspondance : champs ajoutés = `NULL`, ligne conservée.
- `Join` sans mot-clé = **outer join** (pas left).
- `Where` dans le LOAD de droite : filtre la table de droite avant le join
  (les lignes de gauche non concernées restent avec `NULL`).

---

## 3. Algorithme de traduction d'un `Left Join (T) LOAD ... Resident S`

```
F  = champs sortis par le LOAD (après alias)
K  = F ∩ schéma(T)                      # clé du join (noms identiques)
agg = le LOAD contient-il un agrégat / un Group By ?
self = (S == T)
```

| K | agg | self | Traduction |
|---|---|---|---|
| vide | oui, sans Group By (1 ligne) | indifférent | `CROSS JOIN` d'une CTE d'**une ligne** (voir 4.4) |
| vide | non | oui, expression sur champs de la ligne | **colonne calculée** (le cartésien Qlik serait N×N : signaler `-- DEVIATION?`) |
| vide | non | non | `CROSS JOIN` + commentaire `-- CARTESIEN N x M` |
| non vide | oui | oui | **fenêtre** `AGG(...) OVER (PARTITION BY K)` (voir 4.7). Variante `GROUP BY` + `JOIN` si groupe très déséquilibré |
| non vide | oui | non | `LEFT JOIN` sur sous-requête `GROUP BY K` (voir 4.8) |
| non vide | non | oui | si K identifie une ligne de façon unique : **colonne calculée**. Sinon : traduction fidèle = `LEFT JOIN` de T sur elle-même (explosion) + `-- DEVIATION?` |
| non vide | non | non | `LEFT JOIN` sur S (conserve les doublons comme Qlik). Dédoublonner seulement si demandé |

Cas `Where` dans le LOAD de droite :

- `self` + calcul ligne à ligne : `CASE WHEN <cond> THEN <val> END` (sans `ELSE`).
- source différente de T : `WHERE` dans la sous-requête de droite.

Ne pas décider seul quand la ligne du tableau contient `DEVIATION?` : écrire les
deux variantes, la fidèle active, la propre commentée.

---

### 4.1 Preceding load (deux LOAD empilés)

Le LOAD du bas s'exécute en premier ; celui du haut reçoit ses champs (`*`).
Pas de join, une seule passe.

```qlik
T: LOAD *, If(total>100,'Eleve','Normal') as niveau;
LOAD id, qte*prix as total FROM src;
```
```sql
SELECT *, CASE WHEN total > 100 THEN 'Eleve' ELSE 'Normal' END AS niveau
FROM (SELECT id, qte*prix AS total FROM src)
```

Alternative Spark >= 3.4 : réutiliser l'alias dans le même `SELECT`
(`lateral column alias`). Ne pas l'utiliser si une colonne réelle porte déjà ce
nom (la colonne réelle gagne).

Un `LOAD *;` seul en haut, sans `Where`, `Distinct`, `Order By` ni
`NoConcatenate`, ne fait rien : le supprimer.

### 4.2 Left Join, clé = champs communs

```qlik
Left Join (T) LOAD site, responsable FROM r.qvd (qvd);
```
```sql
SELECT t.*, r.responsable FROM t LEFT JOIN r ON t.site = r.site
```

Clé composite (deux champs communs) : `ON t.a = r.a AND t.b = r.b`.

### 4.3 Clé non unique à droite

Même `LEFT JOIN`. Les lignes sont dupliquées comme en Qlik. Ne pas dédoublonner
sans consigne.

### 4.4 Valeur globale (aucun champ commun, agrégat sur une ligne)

```qlik
Left Join (T) LOAD AddYears(Max(d),-2) as seuil Resident T;
```
```sql
WITH m AS (SELECT add_months(MAX(d), -24) AS seuil FROM t)
SELECT t.*, m.seuil FROM t CROSS JOIN m
```

Ne pas écrire `MAX(d) OVER ()` : fenêtre sans partition = une seule partition
(risque d'OOM sur gros volume).

### 4.5 Cartésien involontaire (aucun champ commun, sans agrégat)

```qlik
Left Join (T) LOAD AddYears(d,-2) as d2 Resident T;   // N x N lignes
```

Traduction fidèle : `CROSS JOIN`. Presque toujours un bug du script d'origine.
Proposer en commentaire la variante propre : `add_months(d, -24) AS d2`.

### 4.6 Self-join, calcul ligne à ligne

```qlik
Left Join (T) LOAD id, If(a>b,1,0) as flag Resident T;
```
```sql
SELECT t.*, CASE WHEN a > b THEN 1 ELSE 0 END AS flag FROM t
```

Valable seulement si `id` est unique (sinon voir tableau section 3).

### 4.7 Self-join avec `Group By`

```qlik
Left Join (T) LOAD site, Sum(cout) as total Resident T Group By site;
```
```sql
SELECT *, SUM(cout) OVER (PARTITION BY site) AS total FROM t
```

Variante pour groupes très déséquilibrés (un site concentre la majorité des
lignes) :

```sql
SELECT t.*, a.total FROM t
LEFT JOIN (SELECT site, SUM(cout) AS total FROM t GROUP BY site) a
  ON t.site = a.site
```

`[A VERIFIER]` Clé nulle : un join Qlik ne rapproche pas les `NULL`, alors qu'une
fenêtre regroupe les lignes `site IS NULL` dans une partition. Pour coller à
Qlik : `CASE WHEN site IS NOT NULL THEN SUM(cout) OVER (PARTITION BY site) END`.
Tester sur un jeu avec un `site` vide avant de généraliser.

### 4.8 Autre table avec `Group By`

```qlik
Left Join (T1) LOAD site, Sum(duree) as d Resident T2 Group By site;
```
```sql
SELECT t1.*, a.d FROM t1
LEFT JOIN (SELECT site, SUM(duree) AS d FROM t2 GROUP BY site) a
  ON t1.site = a.site
```

Une fenêtre ne convient pas : l'agrégat vient d'une autre table. Tout champ du
LOAD qui n'est ni dans le `Group By` ni agrégé est une erreur côté Qlik.
Une constante (`'oui' as c3`) est autorisée : elle devient un drapeau
"correspondance trouvée" (`NULL` pour les lignes sans correspondance).

### 4.9 `Where` dans un bloc de join

```qlik
Left Join (T) LOAD id, 'Critique' as niveau Resident T Where gravite>=4;
```
```sql
SELECT *, CASE WHEN gravite >= 4 THEN 'Critique' END AS niveau FROM t
```

Ce n'est pas un filtre sur T : les autres lignes restent, avec `NULL`.
