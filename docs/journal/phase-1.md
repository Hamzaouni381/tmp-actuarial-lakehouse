# Journal : Phase 1 (Données synthétiques)

## Ce qui a été construit
- **Table de mortalité officielle** : téléchargement du fichier INSEE DEC6, contrôle de son empreinte SHA-256, puis lecture des quotients. Résultat : `mortality_table.csv` (2 sexes × 105 âges).
- **Lecteur xlsx « maison »** (`generate/xlsx.py`) : l'INSEE publie en *Strict Open XML*, un format qu'openpyxl ne lit pas. Un xlsx n'est qu'un zip de fichiers XML : la bibliothèque standard suffit.
- **Générateur en PySpark** (`generate/portfolio.py`) : assurés → contrats → années de contrat → décès et résiliations → primes → sinistres.
- **Hasard reproductible** (`common/hashrand.py`) : chaque nombre aléatoire est calculé à partir d'un hash `xxhash64(seed, salt, id)`.
- **Injection de défauts** (`generate/defects.py`) : ~2 % des lignes, avec un manifeste qui liste chacune d'elles.
- **Écriture d'un seul CSV** par table (`common/io.py`), triée pour donner des fichiers identiques octet pour octet.
- Tests : hasard, invariants métier, défauts, déterminisme, table de mortalité.
- Dictionnaire de données : [`docs/data_model.md`](../data_model.md).

## Techniques Spark pratiquées
| Technique | Où |
|---|---|
| `spark.range` + colonnes calculées | `build_insured` |
| `explode(sequence(...))` | contrats par assuré, années par contrat, échéances par contrat |
| Broadcast join | années de contrat × table de mortalité |
| `groupBy().agg(avg)` | tarification |
| Window function `row_number()` | premier événement (décès ou résiliation) de chaque contrat |
| `left_anti` / `left_semi` join, `exceptAll` | tests de clés étrangères et de lignes intactes |
| `unionByName` | ajout des doublons |
| `cache()` / `unpersist()` | `sim` réutilisé par trois sorties |
| `DecimalType` | montants (jamais `double` pour de l'argent) |

## Auto-test d'entretien
Réponds à voix haute AVANT d'ouvrir la réponse.

<details><summary>1. Pourquoi ne pas utiliser F.rand(seed) pour générer des données reproductibles ?</summary>

`F.rand(seed)` initialise un générateur par partition et tire les nombres dans l'ordre des lignes. Si le partitionnement ou l'ordre change (shuffle, jointure, autre nombre de cœurs), les lignes reçoivent d'autres nombres. Un hash de l'identifiant de la ligne donne toujours la même valeur à la même ligne, où qu'elle se trouve. Le test `test_rand_does_depend_on_partitioning` le démontre.
</details>

<details><summary>2. Qu'est-ce qu'un broadcast join et quand l'utiliser ?</summary>

Spark envoie une copie de la petite table à chaque exécuteur. La grande table n'a alors pas besoin d'être redistribuée (pas de shuffle). C'est utile quand un côté est petit : une table de référence, comme les 210 lignes de la table de mortalité. Dans `explain()`, on voit `BroadcastHashJoin` au lieu de `SortMergeJoin`.
</details>

<details><summary>3. Window function ou groupBy : quelle différence ?</summary>

`groupBy` réduit chaque groupe à une seule ligne d'agrégats. Une window function calcule une valeur pour chaque ligne, en regardant les autres lignes de sa partition, sans les fusionner. Pour garder le type ET la date du premier événement d'un contrat, on fait `row_number()` sur `partitionBy(policy_id).orderBy(event_date)`, puis on filtre `= 1`.
</details>

<details><summary>4. Pourquoi Spark écrit-il un dossier plein de part-files au lieu d'un seul CSV ?</summary>

Chaque partition est écrite en parallèle par une tâche différente : un fichier par partition. Pour un seul fichier, on regroupe tout en une partition (`repartition(1)`), ce qui n'est acceptable que pour des petits volumes, puis on renomme le part-file. En production, on garde plutôt les dossiers (Delta/Parquet).
</details>

<details><summary>5. Pourquoi DecimalType plutôt que double pour les montants ?</summary>

Un `double` est binaire : 0,1 n'y est pas représentable exactement, et les sommes accumulent des erreurs d'arrondi. `DecimalType(14, 2)` stocke exactement les centimes. C'est indispensable pour comparer au centime près les résultats Spark et SAS en phase 4.
</details>

<details><summary>6. À quoi sert le manifeste des défauts ?</summary>

C'est la vérité terrain de la qualité des données. En phase 3, on pourra mesurer que la couche silver détecte 100 % des défauts injectés, et pas seulement « quelques-uns ». Sans manifeste, impossible de connaître le rappel des contrôles qualité.
</details>

<details><summary>7. Qu'est-ce que l'IBNR et où apparaît-il ici ?</summary>

*Incurred But Not Reported* : des sinistres survenus mais pas encore déclarés à la date d'arrêté. Dans le générateur, un décès déclaré après le 31/12/2025 existe dans la simulation interne, mais pas dans `claims.csv` : le contrat reste `IN_FORCE` et ses primes restent impayées. Les actuaires provisionnent ces sinistres.
</details>

<details><summary>8. Pourquoi vérifier l'empreinte SHA-256 du fichier INSEE ?</summary>

Pour la reproductibilité et la traçabilité : si l'INSEE remplace le fichier, l'empreinte change et le script s'arrête, au lieu d'utiliser en silence d'autres données de référence. C'est le même principe que `uv.lock` pour les dépendances.
</details>
