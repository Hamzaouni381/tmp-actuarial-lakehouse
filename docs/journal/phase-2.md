# Journal : Phase 2 (SAS legacy)

## Ce qui a été construit
- **6 programmes SAS** dans [`sas_legacy/programs/`](../../sas_legacy/programs/), écrits à la manière d'un code de production ancien, et commentés avec leur équivalent PySpark.
- **Exécution réelle** sur SAS OnDemand for Academics (serveur Europe 1). Elle a fonctionné du premier coup, avec 0 ERROR et 0 WARNING dans le log.
- **8 sorties de référence** dans [`sas_legacy/outputs/`](../../sas_legacy/outputs/), avec le log d'exécution dans `sas_legacy/logs/` (identifiant ODA masqué).
- La spécification des règles, [`docs/sas_logic.md`](../sas_logic.md), et la fiche de traduction [`docs/sas_pour_dev_python.md`](../sas_pour_dev_python.md).

## Résultats clés
| Contrôle | Résultat |
|---|---|
| Volumes : lus = rejetés + retenus | ✅ écart 0 sur les 4 tables |
| Défauts « rejetables » du manifeste retrouvés dans `rejets` | ✅ 100 %, au nombre près (ex. 1 749 doublons de primes) |
| Défauts « récupérables » (dates JJ/MM/AAAA, virgules, espaces, minuscules) | ✅ corrigés, aucun rejet |
| Rejets en cascade | 81 contrats, ~5 600 primes et 3 sinistres dont le parent avait été rejeté |
| Inventaire au 31/12/2025 | 5 841 contrats en cours |
| A/E total 2010-2025 | **0,786** (142 décès réels pour 180,6 attendus) |

**Lecture de l'A/E.** On attendait environ 0,72 : abattement de sélection de 0,6 × effet du tabac (80 % × 1 + 20 % × 2 = 1,2).
L'écart est normal : avec 142 décès, l'incertitude statistique vaut environ ±0,07 (√142 / 180).
Pour la même raison, l'A/E annuel varie entre 0,27 et 1,47, et le S/P par produit et par année est très instable. Un petit portefeuille ne donne pas d'indicateurs annuels fiables : c'est pourquoi on regarde le cumul.

## Observations pour la phase 4 (non-régression)
- **Flottants SAS** : `primes_emises = 63076.7200000001`. SAS calcule en `double`, alors que Spark utilisera `DecimalType`. Il faudra comparer avec une **tolérance**, pas à l'égalité stricte.
- **Dates brutes** : `inventaire_detail.csv` contient `issue_date = 20278`, c'est-à-dire 20 278 jours après le 01/01/1960, soit le 09/07/2015. Il faudra les convertir avant de comparer.
- **Ordre des règles** : le motif d'un rejet dépend de l'ordre ligne → doublon → référentiel → couverture. Spark devra appliquer le même ordre.

## Auto-test d'entretien
<details><summary>1. Comment se traduit un MERGE SAS en Spark, et quel est le piège ?</summary>

`merge a(in=x) b(in=y); by id; if x and y;` correspond à `a.join(b, "id", "inner")`, et `if x;` correspond à une jointure gauche. Premier piège : les deux tables doivent être **triées** par `id` avant le MERGE. Deuxième piège : si les **deux** tables ont des doublons sur la clé, le MERGE ne fait pas un produit cartésien comme une jointure SQL. Il les associe ligne à ligne, ce qui donne un résultat différent de Spark.
</details>

<details><summary>2. Que fait RETAIN, et quel est son équivalent Spark ?</summary>

Dans un DATA step, chaque variable est remise à vide à chaque nouvelle ligne. `RETAIN` garde sa valeur d'une ligne à la suivante : c'est ce qui permet un cumul. Avec `BY` et `FIRST.groupe`, on remet le compteur à zéro à chaque nouveau groupe. En Spark : `F.sum(x).over(Window.partitionBy(groupe).orderBy(annee).rowsBetween(Window.unboundedPreceding, 0))`.
</details>

<details><summary>3. Qu'est-ce qu'une date SAS ?</summary>

Un nombre de jours depuis le 01/01/1960, le format ne servant qu'à l'affichage. Le 31/12/2025 vaut 24 106. En migration, un export brut contient ces nombres : il faut les convertir (`date(1960, 1, 1) + timedelta(days=n)`) avant de comparer.
</details>

<details><summary>4. Pourquoi « récupérer » certains défauts plutôt que rejeter la ligne ?</summary>

Parce que l'information n'est pas perdue : `15/03/2024` reste une date valide, et `1234,56` un montant valide. Rejeter ces lignes ferait perdre des contrats et fausserait les indicateurs. On rejette seulement quand l'information manque ou se contredit : sexe absent, capital négatif, clé orpheline.
</details>

<details><summary>5. Qu'est-ce qu'un rejet en cascade, et pourquoi le compter à part ?</summary>

Quand un assuré est rejeté, ses contrats n'ont plus de parent valide, donc ils sont rejetés aussi, ainsi que leurs primes. Compter ces rejets à part (`REJECTED_PARENT`) distingue la cause racine (1 assuré) de ses conséquences (des dizaines de primes). Sans ça, on surestime la quantité de données réellement mauvaises.
</details>

<details><summary>6. L'A/E vaut 0,79 : qu'en conclure ?</summary>

Les assurés meurent environ 21 % de moins que la population générale décrite par la table INSEE. C'est l'effet de sélection médicale à la souscription. Avec 142 décès, l'intervalle de confiance reste large (±0,07 environ) : il ne faut pas sur-interpréter les A/E annuels, qui varient de 0,27 à 1,47.
</details>
