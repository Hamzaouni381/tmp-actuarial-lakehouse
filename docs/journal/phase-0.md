# Journal : Phase 0 (Fondations)

## Ce qui a été construit
- Dépôt Git, `.gitignore` (pas de données, pas de secrets), `.gitattributes` (fins de ligne LF).
- Projet Python géré par **uv** : `pyproject.toml` + `uv.lock` (PySpark 4.1.4, delta-spark 4.1.0).
- Image **Docker** : Python 3.12 + Java 17 + dépendances, code monté en direct dans `/app`.
- `get_spark()` : création unique de la SparkSession avec Delta.
- Premier test : écriture/relecture Delta, append, time travel, lecture de `_delta_log`.
- Claude Code : `settings.json` (allow/deny), hook de formatage ruff, hook de protection des données de référence, `CLAUDE.md`.

## Auto-test d'entretien
Réponds à voix haute AVANT d'ouvrir la réponse.

<details><summary>1. Pourquoi Spark a-t-il besoin de Java alors que j'écris du Python ?</summary>

Spark est écrit en Scala et tourne sur la JVM. PySpark n'est qu'une API qui envoie des ordres à la JVM via py4j. Spark 4.x exige Java 17 ou 21 ; j'ai pris 17 pour être aligné sur le serverless Databricks.
</details>

<details><summary>2. Différence entre une image et un conteneur Docker ?</summary>

L'image est la recette figée (OS + Java + Python + librairies). Le conteneur est une exécution jetable de cette image. On peut lancer plusieurs conteneurs depuis la même image.
</details>

<details><summary>3. À quoi sert uv.lock ?</summary>

Il fige la version exacte de chaque dépendance, y compris les dépendances indirectes. Mon PC, Docker et la CI installent donc exactement la même chose : c'est la reproductibilité.
</details>

<details><summary>4. C'est quoi _delta_log ?</summary>

Le journal de transactions de Delta : un JSON numéroté par version, qui liste les fichiers Parquet ajoutés et retirés, le schéma et l'opération. Il apporte ACID, UPDATE/MERGE, le time travel et le contrôle du schéma.
</details>

<details><summary>5. Pourquoi les couches de dépendances et de code sont-elles séparées dans le Dockerfile ?</summary>

Pour le cache : les dépendances (lourdes) ne sont réinstallées que si uv.lock change. Modifier le code ne reconstruit que la dernière couche, en quelques secondes.
</details>

<details><summary>6. Hook ou CLAUDE.md : quand utiliser l'un ou l'autre ?</summary>

CLAUDE.md donne du contexte et des conventions, que l'IA peut oublier. Un hook est exécuté par l'outil à chaque fois, de façon déterministe. Les règles critiques (protéger les données de référence) vont dans un hook ou une règle deny.
</details>

<details><summary>7. Où vivent les données en entreprise ?</summary>

Dans le stockage cloud gouverné (ADLS, S3, Volumes Databricks), jamais dans Git ni sur un poste. En local, uniquement des données jetables.
</details>
