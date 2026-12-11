---
description: Relecture et correction d'une traduction Qlik vers Spark SQL (self-joins, cartesiens, chaines de CTE, Concatenate, ApplyMap, Previous). A charger pour relire un fichier de sql/ ou corriger un bloc.
---
# Relecture d'une traduction Qlik vers Spark SQL

## Outils
- `python tools/review.py scan sql/X.sql --unique <colonne>` : constats + propositions
  par regle, ecrit `sql/X.review.sql` et `sql/X.review.json`.
- `python tools/review.py validate sql/X.sql --data table=data/table.csv [--data autre=...]` : valide les propositions (une option `--data` par table lue).
- `python tools/review.py check sql/X.sql candidates/Rxxxx.sql --data table=data/table.csv ...` :
  compare un SQL candidat a l'original (lignes, colonnes, ecart).
- `python tools/review.py apply sql/X.sql` : applique seulement les decisions `accept`.

- `python tools/review.py synth schemas.json --out data` : genere des CSV de test (doublons et NULL inclus) a partir du schema.

## Procedure de relecture
1. Lire `sql/X.review.json` (propositions et blocs conserves). Ne pas relire tout le SQL.
2. Les propositions `COMPACTION` sont deja produites par le harnais : ne pas les refaire.
   Verifier seulement leur validation.
3. Pour chaque bloc `BLOC_CONSERVE` : lire le texte du bloc ET le marqueur `-- @qlik`
   (la partie du script Qlik d'origine). Identifier le motif, puis lire UNIQUEMENT la
   reference concernee :
   - Left Join / Resident / Group By / valeur globale / cartesien -> references/joins.md
   - Concatenate / Mapping / ApplyMap / Exists -> references/concatenate-mapping.md
   - Previous / Peek / RowNo / AutoNumber / CrossTable -> references/fenetres.md
   - fonctions et pieges de comportement -> references/fonctions-pieges.md
   - controles de cardinalite -> references/verifications.md
4. Ecrire UN candidat par bloc (ou un seul pour une chaine) dans `candidates/<id>.sql`,
   sous forme d'une requete complete (WITH ... SELECT), jamais en modifiant `sql/`.
5. Lancer `check` sur chaque candidat. Ne presenter un candidat comme equivalent que si
   le verdict est IDENTIQUE. Un verdict DIFFERENT n'est pas un echec : l'original
   reproduit peut-etre fidelement Qlik. Le dire, chiffrer l'ecart, et poser la question
   metier (les doublons ou le produit cartesien sont-ils voulus ?).
6. Terminer par un rapport court : par bloc, statut (OK, propose, a trancher), chiffres
   du `check`, et question a poser a l'utilisateur.

## Interdits
- Ne pas modifier `sql/*.sql` ni les fichiers `*.review.sql`.
- Ne pas ecrire `accept` a la place de l'utilisateur.
- Ne pas affirmer qu'une reecriture est equivalente sans verdict `check` IDENTIQUE.
- Ne pas inventer de fonction du socle : s'il n'y en a pas de listee, utiliser du SQL Spark.
