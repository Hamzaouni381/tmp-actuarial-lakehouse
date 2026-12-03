# Feuille de route : TMP Actuarial Lakehouse

## Le besoin
Un assureur calcule ses indicateurs actuariels « Temporaire Décès » (inventaire à date d'arrêté, capitaux sous risque, cotisations, sinistres, S/P, exposition, ratio A/E) avec des programmes **SAS** : licences coûteuses, un seul serveur, peu de tests.
Objectif : **migrer vers PySpark/Delta sur Databricks** avec des résultats **identiques**, prouvés par des tests de non-régression SAS vs Spark.

## Décisions
| Sujet | Choix | Raison |
|---|---|---|
| Cloud | Databricks Free Edition (serverless) | Le vrai produit, gratuit |
| Dev local | PySpark 4.1 + Delta 4.1 dans Docker (Java 17, Python 3.12) | Parité avec le serverless Databricks ; Java 19 de l'hôte incompatible |
| SAS legacy | SAS OnDemand for Academics | Exécuter du vrai SAS pour avoir des sorties de référence (plan B : sorties attendues en pandas) |
| Données | Générateur PySpark avec seed fixe + table de mortalité officielle téléchargée (INSEE) | Volume contrôlable, défauts de qualité injectés, aucun chiffre inventé |
| Sorties SAS | Commitées dans `sas_legacy/outputs/` (exception à « jamais de données ») | Le CI ne peut pas exécuter SAS : il régénère les CSV bruts (déterministes) et compare Spark à ces références |
| Dépendances | uv + uv.lock | Reproductibilité |
| Tests | pytest + chispa, datacompy pour la réconciliation | Standards |
| Déploiement | Databricks Asset Bundles | Jobs as code |
| CI | GitHub Actions | Gratuit, standard |
| Hors v1 | Airflow, dbt, Kafka, Azure ADLS | Hors sujet pour la v1 |

## Architecture
```
Générateur ──CSV──► data/raw ──┬──► SAS (ODA) ──► sas_legacy/outputs (référence)
                               ▼
                 BRONZE (brut + métadonnées d'ingestion)
                               ▼
                 SILVER (typage, dédoublonnage, qualité, quarantaine)
                               ▼
                 GOLD (inventaire, capitaux sous risque, S/P, exposition, A/E)
                               ▼
                 NON-RÉGRESSION : gold vs sorties SAS → rapport d'écarts
Orchestration : Databricks Job (bronze ∥ → silver → gold ∥ → contrôle)
```
Données : `insured`, `policies`, `premiums`, `claims`, `mortality_table`.

## Phases
| Phase | Contenu | Livrable |
|---|---|---|
| 0. Fondations ✅ | Git, uv, Docker, premier test Delta, permissions + hooks Claude Code, CLAUDE.md | `pytest` vert dans Docker |
| 1. Données synthétiques ✅ | Générateur PySpark (hasard par hash, broadcast join, window), seed, ~2 % de défauts + manifeste, table INSEE DEC6 2023-2025 | 5 CSV + tests d'invariants |
| 2. SAS legacy ✅ | DATA step, PROC SQL, MERGE, RETAIN, PROC TRANSPOSE ; 4 programmes exécutés sur ODA (0 erreur, A/E = 0,786) | Programmes + sorties de référence + `docs/sas_logic.md` |
| 3. Migration PySpark ✅ | Medallion, window functions, pivot, Delta MERGE ; table gold S/P en **Spark SQL** ; skill `/migrate-sas` ; totaux identiques à SAS (5 841 contrats, A/E = 0,7861), 100 % des défauts injectés traités | Pipeline local (`python -m tmp_lakehouse.pipeline`) + 71 tests |
| 4. Non-régression ✅ | Comparateur Spark natif (façon datacompy, sans dépendance), tolérances, dates SAS (jours depuis 1960, négatives avant 1960) ; 8 tables, **0 écart** | `python -m tmp_lakehouse.quality` + tables `quality/` + 81 tests |
| 5. Databricks ✅ | Unity Catalog (5 schémas), Volume, Asset Bundle, Job serverless 8 tâches (bronze ∥ → silver → gold → non-régression), wheel sans pyspark ; exercice worktree reporté | Job déployé et exécuté : tout vert, **0 écart** avec SAS sur Databricks |
| 6. Vitrine | CI, README bilingue, ADRs, ligne de CV | Repo public prêt |

## Règles de travail
- Une phase à la fois, chacune commence en mode Plan.
- Développement assisté par Claude Code (plan mode, hooks, revue de code).
- `/clear` entre les tâches sans lien ; commit à chaque étape verte ; `/code-review` en fin de phase.
- SQL : 20 min/jour d'exercices en parallèle (compétence n°1 en entretien).

## Points ouverts
- Le hook PreToolUse affiche un avertissement Python (« Could not find platform independent libraries »). Il fonctionne quand même ; à corriger.
- PySpark est figé en 4.1.1 **en local seulement** (groupe uv `spark`) : delta-spark 4.1 ne fonctionne plus avec 4.1.4. Sur Databricks, le wheel n'embarque pas pyspark (environnement serverless 4).
- Le hook `guard_protected.py` bloque aussi les commandes qui **lisent** `data/raw/` (copie vers le Volume) : n'interdire que les écritures vers ces dossiers.
- Le hook de formatage (ruff `--fix`) supprime un import ajouté **avant** son utilisation : ajouter l'utilisation d'abord, l'import ensuite.
