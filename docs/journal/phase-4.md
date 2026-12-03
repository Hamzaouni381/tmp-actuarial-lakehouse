# Phase 4 : Non-régression SAS vs Spark

## Le but en une phrase
Prouver, **ligne par ligne et colonne par colonne**, que Spark sort exactement les mêmes résultats que SAS.
Comparer les totaux (phase 3) ne suffit pas : deux erreurs peuvent se compenser dans un total.

## Commande
```
docker compose run --rm spark python -m tmp_lakehouse.quality
```
Code de sortie 1 s'il y a un écart : un ordonnanceur (CI, Job Databricks) voit l'échec.
Le détail de chaque ligne en écart est écrit dans la table Delta `quality/non_regression_details`.

## Comment ça marche (`src/tmp_lakehouse/quality/non_regression.py`)
1. Lire le CSV SAS **en texte**, puis convertir chaque colonne au type de la colonne Spark du même nom.
2. Faire un **FULL OUTER JOIN** sur la clé métier : une ligne présente d'un seul côté donne `only_sas` ou `only_spark`.
3. Comparer chaque colonne : les nombres avec une tolérance, le texte et les dates à l'identique (null = null).
4. Produire un résumé par table, plus la liste des colonnes en écart pour chaque ligne.

C'est la technique de **datacompy**, écrite en Spark natif : pas de dépendance en plus, et elle tourne telle quelle sur Databricks.

## Les 3 pièges SAS
| Piège | Exemple | Solution |
|---|---|---|
| Dates = jours depuis le 01/01/1960 | `20278` = 2015-07-09 | `date_add('1960-01-01', n)` |
| Avant 1960, ces nombres sont **négatifs** | `-521` = 1958-07-29 | Reconnaître une date texte à sa forme `AAAA-MM-JJ`, pas à la présence d'un « - » |
| SAS calcule en double, Spark en décimal exact | `63076.7200000001` vs `63076.72` | Écart réel si \|sas − spark\| > 1e-6 + 1e-9 × \|sas\| |
| Valeur manquante SAS = `.` ou vide | `.` | Transformée en null |

Le piège n°2 a vraiment eu lieu. Au premier lancement, 477 `birth_date` étaient en écart : c'étaient exactement les 477 assurés nés avant 1960.
Le bug était dans le **comparateur**, pas dans le pipeline. Leçon : un outil de contrôle doit être testé, lui aussi (test `test_negative_sas_date_is_before_1960`).

## Résultat
| Table | Lignes | Écarts |
|---|---|---|
| controle_volumes | 4 | 0 |
| rejets (comparés en nombre d'occurrences, car la clé peut être en double) | 11 065 | 0 |
| inventaire_detail | 5 841 | 0 |
| inventaire_synthese | 57 | 0 |
| primes_sinistres_annee | 80 | 0 |
| sp_rapport | 5 | 0 |
| exposition_ae | 182 | 0 |
| ae_synthese | 17 | 0 |

**0 écart.** La migration est prouvée sur toutes les sorties SAS.

## Question d'entretien
**« Comment avez-vous prouvé que la migration était correcte ? »**
J'ai fait une comparaison exhaustive ligne à ligne contre les sorties du vrai SAS : une jointure externe complète sur la clé métier, puis une comparaison colonne par colonne.
J'ai utilisé une tolérance numérique justifiée par l'écart double/décimal, et j'ai converti les dates SAS.
Le rapport est écrit dans une table Delta, et le contrôle fait échouer le job s'il trouve un écart.
