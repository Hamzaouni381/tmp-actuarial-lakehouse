# Journal : Phase 3 (Migration PySpark)

## Ce qui a été construit
Les 4 programmes SAS sont traduits en un pipeline **médaillon** PySpark + Delta Lake, lancé en une commande : `python -m tmp_lakehouse.pipeline`.

```
data/raw/*.csv ──► BRONZE ──────► SILVER ──────────────────────► GOLD
                   texte brut      typé, contrôlé, MERGE          inventaire, S/P, exposition, A/E
                   + traçabilité   + quarantaine (rejets)         (overwrite)
                                   + contrôle des volumes
```

| SAS | Spark | Fichiers |
|---|---|---|
| `00_setup.sas` (constantes, format, `%age`) | configuration et fonctions communes | `common/config.py`, `common/actuarial.py` |
| `01_import_qualite.sas` (lecture `stg_*`) | **bronze** : tout en texte + `_source_file`, `_ingested_at`, `_line_seq` | `bronze/ingest.py` |
| `01_import_qualite.sas` (règles, rejets, volumes) | **silver** : 4 étapes de contrôle dans l'ordre SAS, quarantaine, MERGE | `silver/` |
| `02_inventaire.sas` | gold `inventaire_detail`, `inventaire_synthese` | `gold/inventaire.py` |
| `03_primes_sinistres.sas` | gold `primes_sinistres_annee` (**Spark SQL**), `sp_rapport` (pivot) | `gold/sql/*.sql`, `gold/primes_sinistres.py` |
| `04_exposition_ae.sas` | gold `exposition_segments`, `exposition_ae`, `ae_synthese` | `gold/exposition_ae.py` |

Toutes les lectures et écritures Delta passent par **un seul module** (`common/tables.py`). En phase 5, seul ce module changera pour viser Unity Catalog.

Le skill Claude Code **`/migrate-sas`** (`.claude/skills/migrate-sas/SKILL.md`) contient la recette de traduction : lire, dresser la carte des règles, coder, tester chaque frontière, plus un dictionnaire SAS → Spark avec ses pièges. Il a servi à migrer les programmes 02, 03 et 04.

## Résultats clés (vraies données, comparées aux sorties SAS)
| Contrôle | SAS | Spark |
|---|---|---|
| Volumes lus = rejetés + retenus (4 tables) | écart 0 | écart 0, mêmes nombres |
| Lignes de rejets | 11 065 | 11 065 |
| Contrats en cours au 31/12/2025 | 5 841 | 5 841 |
| Capitaux sous risque | 1 042 194 000 | 1 042 194 000,00 |
| Primes émises 2010-2025 | 36 962 987,81 | 36 962 987,81 |
| Sinistres | 142 pour 27 991 000 | 142 pour 27 991 000,00 |
| Segments d'exposition | 67 243 | 67 243 |
| A/E total | 0,78610 | 0,7861 |

**Ce n'est pas encore la preuve de la migration.** Des totaux égaux peuvent cacher des détails différents (un assuré dans la mauvaise tranche d'âge ne change pas le nombre total de contrats). La comparaison **ligne par ligne** est l'objet de la phase 4.

**Test de bout en bout** : un petit portefeuille généré, avec ~2 % de défauts, traverse tout le pipeline. **100 %** des défauts du manifeste sont traités comme prévu : rejetés avec le bon motif, ou réparés pour les défauts récupérables. Un second passage du pipeline ne change rien (idempotence).

## Problèmes rencontrés
| Problème | Cause | Solution |
|---|---|---|
| `io.delta.tables.DeltaTable does not exist in the JVM` | PySpark 4.1.4 a supprimé une classe interne (`IgnoreCachedData`) utilisée par Delta 4.1 | PySpark figé en **4.1.1**, la version maximale que Delta déclare supporter |
| Un cast sur une valeur invalide **plante** au lieu de rendre « manquant » | Spark 4 est en **mode ANSI** par défaut | `try_cast`, `try_to_date`, `try_divide` : ils imitent le `??` et la valeur manquante de SAS |
| Le manifeste des défauts est lu **vide** | Spark ignore les fichiers dont le nom commence par `_` ou `.` (pour lui, ce sont des métadonnées comme `_delta_log`) | Lecture avec le module `csv` de Python ; le garde-fou « la liste n'est pas vide » l'a détecté |
| `PATH_NOT_FOUND` sur une table silver | gold lancé avant que bronze et silver n'aient jamais tourné | La commande `pipeline` enchaîne les couches dans l'ordre |

## Techniques pratiquées
| Technique | Où |
|---|---|
| Schéma explicite tout en texte, vérification de l'en-tête (`enforceSchema=False`) | bronze |
| Colonne cachée `_metadata.file_path`, `monotonically_increasing_id` | bronze |
| `F.when().when()` en chaîne = `if / else if` SAS | silver, règles ligne |
| Window `row_number()` pour garder le **premier** doublon | silver, `dedup` |
| Broadcast join + colonnes drapeau = `MERGE ... IN=` SAS | silver, `ref_check` |
| `unionByName` de tous les rejets en une quarantaine | silver |
| **Delta MERGE** (`whenMatchedUpdateAll` conditionnel, `whenNotMatchedBySourceDelete`) | silver, `common/tables.py` |
| **Spark SQL** : CTE, `FULL OUTER JOIN`, `COALESCE`, `SUM() OVER (ROWS ...)` | gold S/P |
| `pivot` avec valeurs explicites = `PROC TRANSPOSE` | gold `sp_rapport` |
| `explode(sequence())` = boucle `DO ... OUTPUT` | gold exposition |
| `least` / `greatest` (ignorent les null comme `min` / `max` SAS) | gold exposition |
| `try_divide` | ratios A/E |

## Pour la phase 4 (non-régression)
- Comparer **chaque ligne et chaque colonne** des 8 sorties SAS avec les tables gold et silver.
- **Tolérances** : SAS additionne en `double` (`63076.7200000001`), Spark en décimal exact (`63076.72`). Les ratios diffèrent à la 15e décimale.
- **Dates** : `inventaire_detail.csv` contient des nombres SAS (jours depuis le 01/01/1960) ; Spark garde de vraies dates.
- `rejets` : comparer `(table, row_id, reason)` ; la quarantaine Spark contient en plus la ligne brute en JSON.
- **Écarts connus avec SAS** (relevés par la revue de code ; aucun ne se produit dans nos données, à surveiller si la phase 4 trouve un écart) :
  | Cas | SAS | Spark |
  |---|---|---|
  | Identifiant parent vide (`policy_id` blanc dans les deux fichiers) | `MERGE BY` associe deux blancs | une jointure `=` n'associe jamais deux null → `ORPHAN_*` |
  | Montant hors `Decimal(14,2)` (plus de 12 chiffres, ou 3 décimales) | gardé tel quel (`double`) | null → ligne rejetée, ou arrondi au centime |
  | Date sans zéro (`5/3/1985`, `2020-1-2`) | lue par `ddmmyy10.` / `yymmdd10.` | probablement refusée par les formats stricts `dd/MM/yyyy`, `yyyy-MM-dd` |

## Revue de code de fin de phase
`/code-review` a relevé 9 points. Les corrections :
- **Données personnelles** : un PDF personnel avait été commité par un `git add -A`. Il a été effacé de **tout l'historique** avant le moindre push (`git filter-branch`), et `*.pdf` est ignoré. Leçon : préférer `git add <fichiers>` à `git add -A`, et relire `git status` avant chaque commit.
- **Contrôle des volumes avant l'écriture** : s'il échoue, le silver reste intact (avant, les tables étaient déjà écrites). Le contrôle de la table de mortalité passe lui aussi avant toute écriture gold.
- **`sp_rapport`** : une colonne par année **présente dans les données**, comme `PROC TRANSPOSE`, et non plus seulement 2010-2025.
- **Portefeuille vide** : les chiffres manquants s'affichent `n/a` au lieu de faire planter le résumé.

## Auto-test d'entretien
Réponds à voix haute AVANT d'ouvrir la réponse.

<details><summary>1. Qu'est-ce que l'architecture médaillon et pourquoi trois couches ?</summary>

Bronze garde la copie fidèle de ce qui a été reçu, silver contient des données propres et contrôlées, gold les indicateurs métier. Chaque couche a une seule responsabilité et son résultat est conservé. On peut remonter d'un chiffre gold jusqu'à la ligne brute (traçabilité), relancer seulement gold après un changement de formule, et modifier une règle de qualité sans toucher aux calculs. Le code SAS avait déjà ces étapes (`stg_`, `ok_`, programmes 02 à 04), mais dans `WORK`, effacé à chaque session.
</details>

<details><summary>2. Pourquoi un MERGE en silver et un overwrite en gold ? Qu'est-ce que l'idempotence ?</summary>

Silver contient des entités avec une clé métier (`policy_id`) : le MERGE insère les nouvelles lignes, met à jour celles qui ont changé et supprime celles qui ont disparu. Il ne réécrit que ce qui change, et l'historique Delta dit quoi. Gold contient des agrégats : on les recalcule entièrement, un overwrite suffit. Idempotent veut dire que relancer le traitement avec les mêmes données donne le même résultat, sans doublon. C'est indispensable quand un job planifié est relancé après une panne.
</details>

<details><summary>3. Quel piège de Spark 4 rencontre-t-on en migrant du SAS ?</summary>

Le mode ANSI, activé par défaut : `cast("abc" as int)`, `to_date("2024-02-30")` ou une division par 0 lèvent une erreur et arrêtent le job. SAS renvoie simplement une valeur manquante. On utilise `try_cast`, `try_to_date` et `try_divide`, qui renvoient null. À l'inverse, pour la table de mortalité (référence officielle), on garde volontairement un `cast` simple : une valeur illisible doit arrêter le job.
</details>

<details><summary>4. Pourquoi ne pas dédoublonner avec dropDuplicates ?</summary>

`dropDuplicates` garde une ligne **au hasard** parmi les doublons, et ne dit pas lesquelles il a supprimées. SAS `nodupkey` garde la **première** dans l'ordre du fichier et liste les autres (`dupout=`). On numérote les lignes avec `row_number()` sur `partitionBy(clé).orderBy(_line_seq)`, on garde le numéro 1 et on envoie les autres en quarantaine avec le motif `DUPLICATE`.
</details>

<details><summary>5. Comment traduire un RETAIN SAS ? Quel piège ?</summary>

Avec une window function : `SUM(x) OVER (PARTITION BY produit ORDER BY annee ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)`. Le `PARTITION BY` remplace le `FIRST.produit` qui remet le cumul à zéro. Piège : sans `ROWS`, le cadre par défaut est `RANGE`, et deux lignes avec la même année seraient additionnées ensemble.
</details>

<details><summary>6. Quel est le piège de explode(sequence(a, b)) ?</summary>

Si `a > b`, `sequence(5, 3)` renvoie `[5, 4, 3]` : elle compte à l'envers. Une boucle SAS `do i = 5 to 3` ne s'exécute **aucune** fois. Il faut filtrer `a <= b` avant d'exploser, par exemple pour un contrat qui commence après la date d'arrêté.
</details>

<details><summary>7. Comment prouver que les contrôles qualité fonctionnent ?</summary>

En injectant des défauts **connus** (le manifeste du générateur) et en mesurant combien sont détectés : ici 100 %, chacun avec le bon motif, et aucun défaut récupérable rejeté à tort. Le test vérifie d'abord que le manifeste n'est pas vide. Sans ce garde-fou, il serait passé alors que Spark avait lu 0 ligne (fichier commençant par `_`).
</details>

<details><summary>8. Les totaux Spark et SAS sont identiques : la migration est-elle prouvée ?</summary>

Non. Des totaux égaux peuvent cacher des détails différents, ou deux erreurs qui se compensent. Il faut comparer chaque ligne et chaque colonne, avec une tolérance pour les nombres à virgule et une conversion des dates SAS. C'est la phase 4.
</details>

<details><summary>9. Après la migration, les données passent-elles dans SAS et dans Spark ?</summary>

Seulement pendant le **double run** : quelques mois où les deux systèmes tournent en parallèle sur les mêmes données mensuelles, avec une comparaison automatique à chaque fois. Après plusieurs mois sans écart inexpliqué et la validation des actuaires, Spark devient la référence et SAS est **décommissionné** (fin des licences). Les sorties SAS figées restent dans le repo comme **tests de non-régression** pour les futures modifications du code.
</details>

<details><summary>10. Pourquoi un broadcast join pour vérifier les clés étrangères ?</summary>

L'ensemble des identifiants parents (au plus 11 000 contrats) est petit : Spark en envoie une copie à chaque exécuteur, et la grande table (434 000 primes) n'a pas besoin d'être redistribuée sur le réseau (pas de *shuffle*). Dans `explain()`, on voit `BroadcastHashJoin` au lieu de `SortMergeJoin`.
</details>
