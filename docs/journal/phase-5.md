# Phase 5 : Databricks

## Le but en une phrase
Faire tourner **le même code** sur Databricks (dans le cloud), en Job planifiable, avec le contrôle SAS comme dernière étape.

## Analogie
- **Docker sur ton PC** = ta cuisine à la maison : parfait pour essayer les recettes.
- **Databricks** = une cuisine de restaurant professionnelle : les mêmes recettes (notre code Spark), mais avec de gros fours allumés à la demande (*serverless*).
- **Le Job** = un chef qui lance les plats dans l'ordre, tout seul.
- **Unity Catalog** = le garde-manger rangé et fermé à clé : chaque table a un nom clair et des droits d'accès.

## Ce qui a été construit
| Élément | Où | Rôle |
|---|---|---|
| 5 schémas `workspace.{landing,bronze,silver,gold,quality}` | Unity Catalog | Un schéma par couche medallion |
| Volume `workspace.landing.files` | Unity Catalog | Les fichiers d'entrée : `raw/` (5 CSV) et `sas_outputs/` (le corrigé SAS) |
| Job `tmp-lakehouse-pipeline` (8 tâches) | `databricks.yml` | 5 bronze en parallèle → silver → gold → non_regression |
| Wheel `tmp_lakehouse` | `uv build` | Notre code, empaqueté et installé sur le serverless |
| `tmp-lakehouse <étape>` | `src/tmp_lakehouse/cli.py` | Un seul point d'entrée, que chaque tâche appelle avec son étape |

```
bronze_insured  ┐
bronze_policies ├─► silver ─► gold ─► non_regression
bronze_premiums │
bronze_claims   │
bronze_mortality┘
```

## Les choix importants
1. **Un seul module connaît l'emplacement des tables** : `common/tables.py`.
   - En local, ce sont des dossiers Delta.
   - Sur Databricks, ce sont des tables `catalogue.couche.table`.
   - Le reste du code ne voit pas la différence. C'était prévu dès la phase 3, et le passage au cloud n'a donc touché qu'un fichier de logique.
   - Les tests vérifient les deux modes : en local, le catalogue intégré de Spark `spark_catalog` accepte les mêmes noms en 3 parties.
2. **PySpark ne fait plus partie des dépendances du paquet.** Databricks fournit déjà Spark. Si notre wheel demandait `pyspark==4.1.1`, il **remplacerait** le Spark de la plateforme.
   - PySpark est donc dans un groupe uv `spark`, installé seulement en local, dans Docker.
3. **`get_spark()` reconnaît Databricks** grâce à la variable `DATABRICKS_RUNTIME_VERSION`.
   - Sur Databricks, il réutilise la session de la plateforme.
   - En serverless, `sparkContext` est interdit : notre code ne l'utilisait déjà pas en dehors du local.
4. **L'infrastructure est décrite dans du code** (Asset Bundle).
   - `databricks bundle deploy` crée les schémas, le Volume et le Job.
   - Aucune URL ni aucun jeton dans le dépôt : le CLI lit le profil local `~/.databrickscfg`.
5. **Une étape qui échoue lève une exception** : la tâche passe au rouge et les suivantes ne tournent pas. C'est le cas d'un écart de volumes en silver, d'un qx manquant en gold, ou d'un écart avec SAS dans la tâche finale.
6. **Le planning** : tous les jours à 6h (heure de Paris), mais **en pause**. Le Job tourne à la demande, pour ne rien consommer inutilement.

## Résultat (premier lancement, environ 4 min)
Toutes les tâches sont vertes, avec les mêmes chiffres qu'en local et que SAS :
- 5 841 contrats en cours ;
- 11 065 rejets ;
- A/E = 0,7861 ;
- non-régression : **0 écart** sur 8 tables.

Une requête SQL sur le SQL warehouse le confirme :
`SELECT … FROM workspace.gold.ae_synthese WHERE periode='TOTAL'` → `142 | 180.639 | 0.7861`.

## Commandes
```powershell
databricks bundle validate                     # vérifier databricks.yml
databricks bundle deploy                       # wheel + schémas + volume + job
powershell -ExecutionPolicy Bypass -File .\scripts\upload_landing.ps1 -DbProfile "<profil>"
databricks bundle run tmp_lakehouse            # lancer le job et attendre
```
Le profil est passé par `$env:DATABRICKS_CONFIG_PROFILE = "<profil>"` ou par `-p "<profil>"`.

## Incidents
- `databricks fs cp` ne crée pas le dossier cible : on ajoute un `fs mkdir` avant, dans le script.
- Le hook `guard_protected.py` bloque toute commande qui contient `cp` et `data/raw`, même pour une simple **lecture** (envoi vers le cloud).
  - Il n'a pas été contourné : l'envoi est un script lancé par l'humain.
  - Piste d'amélioration : n'interdire que les écritures **vers** ces dossiers.

## Question d'entretien
**« Comment passez-vous du local à Databricks sans réécrire le code ? »**
Toute la lecture et l'écriture des tables passent par un seul module, qui choisit entre chemins Delta et noms Unity Catalog selon la configuration.
Le code est empaqueté en wheel, sans PySpark en dépendance, pour garder le Spark de la plateforme.
Un Asset Bundle déclare les schémas, le Volume et un Job multi-tâches.
La dernière tâche compare Databricks aux sorties SAS et fait échouer le Job en cas d'écart.
