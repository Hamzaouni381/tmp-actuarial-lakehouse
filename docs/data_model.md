# Modèle de données brutes (`data/raw/`)

Extraction simulée d'un système de gestion de contrats **Temporaire Décès** à la date d'arrêté **31/12/2025**.
Un fichier CSV par table, UTF-8, séparateur `,`, en-tête sur la première ligne, dates `AAAA-MM-JJ`, montants avec un point décimal.
Toutes les colonnes sont du **texte** dans le CSV : c'est la couche silver qui type les données (et qui rencontre les défauts).

Les fichiers sont produits par `python -m tmp_lakehouse.generate` (seed 42, 10 000 assurés), avec en entrée la table de mortalité téléchargée par `python -m tmp_lakehouse.generate.mortality`.

```
insured 1 ──< policies 1 ──< premiums
                       1 ──o claims (0 ou 1 par contrat)
mortality_table : référence (sex, age) -> qx
```

## insured : assurés
| Colonne | Type | Description |
|---|---|---|
| `insured_id` | texte | Clé : `I` + 7 chiffres |
| `birth_date` | date | Date de naissance |
| `sex` | `F`/`M` | Sexe |
| `smoker` | `Y`/`N` | Fumeur à la souscription |
| `region` | code | Région métropolitaine (ARA, IDF, PAC…) |

## policies : contrats
| Colonne | Type | Description |
|---|---|---|
| `policy_id` | texte | Clé : `P` + n° assuré (7 chiffres) + n° d'ordre du contrat |
| `insured_id` | texte | → `insured` |
| `product_code` | texte | `TMP05`, `TMP10`, `TMP15`, `TMP20`, `TMP25` (durée en années) |
| `issue_date` | date | Date d'effet |
| `term_years` | entier | Durée de la couverture |
| `end_date` | date | Dernier jour couvert = effet + durée − 1 jour |
| `sum_assured` | montant | Capital décès |
| `premium_frequency` | `M`/`Q`/`A` | Fractionnement : mensuel, trimestriel, annuel |
| `annual_premium` | montant | Prime annuelle |
| `status` | texte | À la date d'arrêté : `IN_FORCE`, `LAPSED` (résilié), `DEATH` (sinistre déclaré), `EXPIRED` (terme atteint) |
| `lapse_date` | date | Date de résiliation (vide sinon) |

Règles : âge à la souscription entre 18 et 65 ans ; âge + durée ≤ 75 ans.

## premiums : échéances de primes
| Colonne | Type | Description |
|---|---|---|
| `premium_id` | texte | Clé : `policy_id` + `-` + n° d'échéance (3 chiffres) |
| `policy_id` | texte | → `policies` |
| `due_date` | date | Date d'échéance |
| `amount` | montant | Prime annuelle × fractionnement / 12 |
| `paid_date` | date | Date d'encaissement (vide si impayée) |
| `payment_status` | `PAID`/`UNPAID` | Statut à la date d'arrêté |

Les échéances s'arrêtent à la première de ces dates : fin de contrat, arrêté, veille de la résiliation, veille du décès **déclaré**.
Un décès non encore déclaré n'arrête pas la facturation : les échéances qui suivent restent `UNPAID`.

## claims : sinistres décès
| Colonne | Type | Description |
|---|---|---|
| `claim_id` | texte | Clé : `C` + numéro du contrat |
| `policy_id` | texte | → `policies` |
| `death_date` | date | Date du décès |
| `notification_date` | date | Date de déclaration à l'assureur (1 à 180 jours après le décès) |
| `claim_amount` | montant | = capital du contrat |
| `settlement_date` | date | Date de règlement (vide si en cours) |
| `claim_status` | `PAID`/`PENDING` | Statut à la date d'arrêté |

Un décès déclaré **après** l'arrêté n'apparaît pas dans le fichier : l'assureur ne le connaît pas encore. C'est la notion d'**IBNR** (*Incurred But Not Reported*).

## mortality_table : table de mortalité (référence)
| Colonne | Type | Description |
|---|---|---|
| `source` | texte | `INSEE DEC6` |
| `period` | texte | `2023-2025` |
| `sex` | `F`/`M` | Sexe |
| `age` | entier | Âge en années révolues, de 0 à 104 |
| `qx` | décimal (5 chiffres) | Probabilité de décéder avant l'âge `age + 1` |

**Source** : INSEE, *DEC6 – Table de mortalité en données triennales, France*, publication du 15/06/2026, feuille `2025` (années 2023 à 2025, **résultat provisoire**).
URL et empreinte SHA-256 figées dans [`insee.py`](../src/tmp_lakehouse/generate/insee.py). La période 2023-2025 est la plus récente et ne contient pas les années de surmortalité Covid (2020-2022).
Limite : c'est la mortalité de la **population générale**. Une population assurée, sélectionnée médicalement, meurt moins : d'où l'abattement de sélection ci-dessous.

## Hypothèses de simulation (pas des chiffres de référence)
Elles sont réunies dans [`config.py`](../src/tmp_lakehouse/generate/config.py).

| Hypothèse | Valeur |
|---|---|
| Abattement de sélection appliqué aux qx INSEE | × 0,6 |
| Surmortalité des fumeurs | × 2 |
| Part de fumeurs / de femmes | 20 % / 50 % |
| Résiliation annuelle | 5 % |
| Chargement de la prime | 25 % |
| Capital | log-normal, médiane 150 000 €, entre 20 000 € et 2 000 000 €, arrondi au millier |
| Fractionnement M / Q / A | 50 % / 20 % / 30 % |
| Assurés avec un second contrat | 15 % |
| Primes impayées | 1 % |

Prime annuelle = capital × moyenne sur la durée de `qx × abattement × facteur fumeur` × 1,25.

## Défauts injectés (~2 % des lignes de chaque table)
Chaque ligne touchée reçoit **un** défaut. Tous sont listés dans `_defects_manifest.csv` (`table, row_id, defect_type`) : `row_id` est l'identifiant **d'origine**, avant dégradation.

| Table | Défauts |
|---|---|
| insured | `DUPLICATE`, `WHITESPACE_ID`, `MISSING_BIRTH_DATE`, `DATE_FORMAT_DMY`, `MISSING_SEX`, `INVALID_SEX` (`X`), `LOWERCASE_SEX` |
| policies | `DUPLICATE`, `WHITESPACE_ID`, `DATE_FORMAT_DMY` (issue_date), `DECIMAL_COMMA` (annual_premium), `NON_POSITIVE_SUM_ASSURED`, `ORPHAN_INSURED` |
| premiums | `DUPLICATE`, `DATE_FORMAT_DMY` (due_date), `DECIMAL_COMMA` (amount), `MISSING_AMOUNT`, `ORPHAN_POLICY` |
| claims | `DUPLICATE`, `DATE_FORMAT_DMY` (death_date), `DECIMAL_COMMA` (claim_amount), `ORPHAN_POLICY`, `DEATH_OUTSIDE_COVERAGE` |

`_run_info.json` contient les paramètres, le nombre de lignes par fichier et le nombre de défauts par type.
