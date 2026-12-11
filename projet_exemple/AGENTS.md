# Projet de migration Qlik vers Spark SQL

- `sql/` : traductions produites par le parseur (une chaine de CTE par script Qlik).
- `data/` : CSV de test de la table de base (jeu fictif ou echantillon anonymise).
- `tools/review.py` : harnais de relecture (scan, validate, check, apply).
- `candidates/` : seul dossier ou l'agent peut ecrire des SQL candidats.
- Les regles de traduction sont dans le skill `qlik-spark` : le charger avant de
  relire ou corriger une traduction.
- Ne jamais ecrire `decision : accept` dans un fichier `*.review.sql` : cette
  decision appartient a l'utilisateur.
