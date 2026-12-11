---
description: Relire une traduction Qlik vers Spark (harnais puis agent), sans rien appliquer
---
Traduction a relire : $1
Options du harnais : $2

Resultat du scan :

!`python tools/review.py scan $1 $2`

Charge le skill qlik-spark et suis sa procedure de relecture. Traite les blocs
conserves, ecris les candidats dans candidates/, lance `check` sur chacun, puis
fais le rapport. N'applique rien et n'ecris aucune decision.
