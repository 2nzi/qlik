# qlik-review v0

Relecteur d'une traduction Qlik -> Spark SQL. Il ne modifie jamais ta traduction :
il ajoute des commentaires `REVIEW`, propose une version compactee, la valide, et
n'ecrit `*.proposed.sql` que pour les propositions que tu as acceptees.

Dependances : Python 3.10+, bibliotheque standard seulement.
Validation Spark (optionnelle) : `pyspark`.

## Entree attendue

Une chaine de CTE, une CTE par bloc Qlik. La 1re lit la table de base avec une
liste de colonnes explicite. Le marqueur `-- @qlik Lx-y ...` est optionnel.

```sql
WITH
s0 AS (
  -- @qlik L1-9
  SELECT id_fiche, site, gravite, date_fiche, cout FROM fiches
),
s1 AS (  -- valeur globale (aucun champ commun, 1 ligne)
  SELECT s0.*, r.seuil FROM s0
  CROSS JOIN (SELECT add_months(MAX(date_fiche), -24) AS seuil FROM s0) r
),
s2 AS (  -- colonne ligne a ligne, cle id_fiche
  SELECT s1.*, r.recent FROM s1
  LEFT JOIN (SELECT id_fiche, CASE WHEN date_fiche >= seuil THEN 1 ELSE 0 END AS recent FROM s1) r
    ON s1.id_fiche = r.id_fiche
),
s3 AS (  -- agregat par groupe
  SELECT s2.*, r.cout_site FROM s2
  LEFT JOIN (SELECT site, SUM(cout) AS cout_site FROM s2 GROUP BY site) r ON s2.site = r.site
)
SELECT * FROM s3
```

Les trois formes ci-dessus sont les seules reconnues (texte normalise : espaces et
retours a la ligne sans importance). Toute autre CTE est une **barriere** :
conservee telle quelle. Une cle de join n'est consideree unique que si tu la declares
avec `--unique`, et seulement **jusqu'a la premiere barriere** (un bloc inconnu peut
dupliquer des lignes).

## Utilisation

```
python review.py scan     fiches.sql --unique id_fiche
python review.py validate fiches.sql --data fiches.csv            # sqlite (stdlib)
python review.py validate fiches.sql --data fiches.csv --spark    # pyspark local
# edite fiches.review.sql : remplace "decision   : ?" par "accept" (ou reject / keep-literal)
python review.py apply    fiches.sql
```

1. `scan` : lit `fiches.sql`, ecrit `fiches.review.sql` (ton SQL + commentaires) et
   `fiches.review.json`. Tes decisions deja ecrites sont conservees (les identifiants
   `R....` sont des hash du contenu : stables tant que le bloc ne change pas).
2. `validate` : execute l'original et chaque proposition sur `--data` (CSV de la table
   de base, 1re ligne = noms de colonnes) et compare les resultats ligne a ligne
   (multi-ensemble, colonnes comparees par nom). Le verdict est ecrit dans le commentaire.
3. Tu decides dans le commentaire.
4. `apply` : ecrit `fiches.proposed.sql` avec les seules propositions `accept`.

## Ce que fait la compaction

Les blocs consecutifs reconnus forment un **segment**. Pour chaque colonne ajoutee,
le niveau est `1 + max(niveau des colonnes du segment qu'elle lit)`. Les colonnes
d'un meme niveau sont calculees dans un seul `SELECT`. Les colonnes de groupe
(`GROUP BY` + join sur la meme table) deviennent `AGG(...) OVER (PARTITION BY cle)`.
Si le schema avant le segment est connu (segment qui suit `s0`), la derniere CTE
restaure l'ordre des colonnes d'origine.

La derniere CTE du segment garde le nom du dernier bloc d'origine : les CTE qui
suivent (barrieres) n'ont pas besoin d'etre modifiees.

## Limites connues (v0)

- Trois formes reconnues seulement. Adapte les expressions regulieres `SCALAR`,
  `GROUP`, `ROW` de `review.py` a ce que ton generateur produit reellement.
- Une seule cle par bloc ligne a ligne et par groupe. Pas de cle composite.
- Cle de groupe nulle : une fenetre regroupe les NULL, pas un join. La fenetre generee est
  donc protegee (`CASE WHEN cle IS NOT NULL ...`) pour rester identique a la traduction
  litterale. Ce comportement est decouvert par les donnees synthetiques (elles contiennent
  des NULL) : a confirmer cote Qlik pour une cle vide.
- La validation sqlite execute le SQL Spark tel quel, avec une fonction `add_months`
  ajoutee. D'autres fonctions Spark (`datediff`, `to_date`...) ne marchent pas en sqlite :
  utilise alors `--spark`.
- Le mode `--spark` n'a pas ete teste.
- Pas de comparaison avec la trace de lignes Qlik (oracle) : a ajouter.

## Essai rapide

```
cd sample
python ../review.py scan fiches_literal.sql --unique id_fiche
python ../review.py validate fiches_literal.sql --data fiches.csv
python ../review.py scan fiches_barriere.sql --unique id_fiche   # une barriere dans la chaine
```

## Commande `check` (pour un candidat ecrit a la main ou par un LLM)

```
python review.py check sql/fiches.sql candidates/R89af.sql --data data/fiches.csv
```

Compare le candidat (une requete complete `WITH ... SELECT`) a l'original : nombre de
lignes, colonnes, lignes en trop de chaque cote. Code de retour 0 = identique,
1 = lignes differentes, 2 = colonnes differentes.

## Constats sur les blocs non reconnus

Un bloc conserve tel quel peut porter des constats textuels (pas de parseur SQL) :
`SELF_JOIN`, `CARTESIEN possible`, `FENETRE_SANS_PARTITION`, `CLE_COMPOSITE`, `UNION`.

## Projet OpenCode d'exemple

`projet_exemple/` contient l'organisation proposee : `AGENTS.md`, un skill
`.opencode/skills/qlik-spark/` (procedure + references decoupees), la commande
`/review`, un sous-agent relecteur, `tools/review.py`, `sql/`, `data/`, `candidates/`.
Les noms de dossiers et la syntaxe des permissions suivent la doc OpenCode consultee le
2026-12-10 : a verifier sur ta version (`opencode --version`).


## Plusieurs tables en entree, donnees de test synthetiques

Les blocs lisent souvent d'autres tables que la table de base. Declare chaque table lue :

```
python review.py validate sql/fiches.sql --data fiches=data/fiches.csv --data interventions=data/interventions.csv
python review.py check sql/fiches.sql candidates/R12.sql --data fiches=data/fiches.csv --data interventions=data/interventions.csv
```

Sans fichier de donnees reel, genere-les depuis le schema (celui de tes dictionnaires) :

```
python review.py synth schemas.json --out data --rows 40
```

`schemas.json` : `{"table": {"colonne": "type"}}` avec les types `id` (unique), `key`
(peu de valeurs, donc des **doublons**, plus 5 % de **NULL**, memes valeurs entre tables pour
les colonnes de meme nom), `int`, `double`, `date`, `string`. Les doublons et les NULL
sont voulus : ce sont eux qui revelent les ecarts (multiplication de lignes, cles nulles).

## Forme reconnue en plus : agregat par groupe sur une autre table

```sql
LEFT JOIN (SELECT site, SUM(duree_h) AS duree_totale_site FROM interventions GROUP BY site) r
  ON s0.site = r.site
```

La cle est unique a droite par construction : nombre de lignes preserve, constat `OK`,
rien a reecrire. Une jointure vers une sous-requete sans `GROUP BY` ni `DISTINCT` recoit
le constat `JOIN_DROITE_NON_PROUVEE_UNIQUE`.
