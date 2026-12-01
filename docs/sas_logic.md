# Logique de la chaîne SAS legacy (spécification de la migration)

La chaîne SAS de [`sas_legacy/programs/`](../sas_legacy/programs/) est l'**existant** à migrer. Ses règles sont **la spécification** du pipeline PySpark de la phase 3, et ses sorties, dans [`sas_legacy/outputs/`](../sas_legacy/outputs/), sont **la référence** de la phase 4.
Pour lire le code SAS, voir [`sas_pour_dev_python.md`](sas_pour_dev_python.md).

```
raw.zip ─► 01_import_qualite ─► TMP.INSURED / POLICIES / PREMIUMS / CLAIMS / MORTALITY
                │                         │
                └─► rejets, controle_volumes
                                          ├─► 02_inventaire        ─► inventaire_detail, inventaire_synthese
                                          ├─► 03_primes_sinistres  ─► primes_sinistres_annee, sp_rapport
                                          └─► 04_exposition_ae     ─► exposition_ae, ae_synthese
```
Constantes ([`00_setup.sas`](../sas_legacy/programs/00_setup.sas)) : date d'arrêté **31/12/2025**, années d'exposition **2010 à 2025**.

## 01 – Import et qualité
Toutes les colonnes sont d'abord lues comme du **texte**, puis converties.

**Valeurs récupérées** (corrigées, la ligne est conservée) :
| Défaut | Correction |
|---|---|
| Espaces autour d'un identifiant | `strip` |
| Sexe en minuscules | `upcase` |
| Date `JJ/MM/AAAA` | si le texte contient `/`, il est lu en `JJ/MM/AAAA` ; sinon en `AAAA-MM-JJ` |
| Virgule décimale | `,` remplacée par `.` |

**Rejets.** Les règles sont appliquées dans cet ordre, et la **première** en échec donne le motif :
| Étape | Table | Motif |
|---|---|---|
| 1. Ligne | insured | `MISSING_BIRTH_DATE`, `INVALID_DATE`, `MISSING_SEX`, `INVALID_SEX` (autre que F/M après `upcase`) |
| 1. Ligne | policies | `INVALID_DATE` (issue_date ou end_date), `NON_POSITIVE_SUM_ASSURED` (manquant ou ≤ 0), `MISSING_AMOUNT` (annual_premium) |
| 1. Ligne | premiums | `INVALID_DATE` (due_date), `MISSING_AMOUNT` |
| 1. Ligne | claims | `INVALID_DATE` (death_date), `MISSING_AMOUNT` |
| 2. Doublons | toutes | `DUPLICATE` : à clé égale, on garde la 1re ligne |
| 3. Référentiel | policies → insured ; premiums, claims → policies | `ORPHAN_INSURED` / `ORPHAN_POLICY` : la clé n'existe pas dans le fichier brut du parent |
| 3. Référentiel | idem | `REJECTED_PARENT` : le parent existe mais il a été rejeté (**cascade**) |
| 4. Couverture | claims | `DEATH_OUTSIDE_COVERAGE` : `death_date` hors de [`issue_date`, `end_date`] |

Un rejet en cascade se propage : un assuré rejeté entraîne ses contrats, et les primes et sinistres de ces contrats.
Le nombre de rejets est donc **supérieur** au nombre de défauts du manifeste, et c'est voulu.

**Sorties** :
- `rejets.csv` : `table, row_id, reason`, avec `row_id` sans espaces.
- `controle_volumes.csv` : `nb_lus = nb_rejetes + nb_retenus` pour chaque table (`ecart = 0`).

## 02 – Inventaire au 31/12/2025
- Jointures : contrats ⋈ assurés (interne) ⟕ date de décès du sinistre valide (gauche).
- **En cours** si `issue_date ≤ arrêté ≤ end_date`, pas de résiliation au plus tard à l'arrêté, pas de décès (sinistre valide) au plus tard à l'arrêté. **Le champ `status` n'est jamais utilisé.**
- **Âge** en années révolues : `année(d) − année(naissance) − 1` si l'anniversaire de l'année n'est pas encore passé à la date `d`, c'est-à-dire si le mois est antérieur, ou si le mois est le même et le jour antérieur.
- **Tranches d'âge** : `18-29`, `30-39`, `40-49`, `50-59`, `60-69`, `70+`.
- `inventaire_detail.csv` : une ligne par contrat en cours. ⚠️ Les **dates sont des nombres SAS** (jours depuis le 01/01/1960).
- `inventaire_synthese.csv` : par produit × sexe × tranche → `nb_contrats`, `capitaux_sous_risque`, `primes_annuelles`, `age_moyen`.

## 03 – Primes, sinistres, S/P
- `primes_emises` : somme des `amount`, par **année d'échéance** et par produit.
- `primes_encaissees` : la même somme, limitée aux primes `PAID`.
- `sinistres` et `nb_sinistres` : par **année du décès** (survenance).
- Jointure complète (*full join*) primes ⟗ sinistres sur (produit, année) ; les valeurs absentes valent 0.
- `sp = sinistres / primes_emises` (manquant si les primes valent 0).
- `sp_cumule` = sinistres cumulés / primes cumulées depuis la première année du produit (`RETAIN`).
- `sp_rapport.csv` : pivot avec une ligne par produit et des colonnes `sp_2010` … `sp_2025`.

## 04 – Exposition et A/E
- Sortie = la plus tôt entre la résiliation et le décès (sinistre valide). Fin d'observation = la plus tôt entre `end_date`, l'arrêté et la sortie.
- Pour chaque année civile Y : un segment allant de `max(issue_date, 01/01/Y)` à `min(fin d'observation, 31/12/Y)`, gardé s'il n'est pas vide.
- `exposition = (fin − début + 1) / 365,25` ; âge au **début** du segment ; `deces = 1` si le décès tombe dans le segment.
- `deces_attendus = exposition × qx(sexe, âge)`, avec la table INSEE DEC6 2023-2025.
- `exposition_ae.csv` : par année × sexe × tranche. `ae_synthese.csv` : par année, plus une ligne `TOTAL`.
- Lecture attendue : **A/E < 1**, de l'ordre de 0,7. La population assurée meurt moins que la population générale : c'est l'effet de sélection.

Ces conventions sont **simples** (exposition centrale × qx, âge figé sur le segment). Un actuaire les discuterait : c'est voulu pour un code legacy, et ce qui compte ici, c'est que Spark les reproduise **à l'identique**.

## Exécuter sur SAS OnDemand for Academics (ODA)

### 1. Créer le compte (une seule fois)
1. Crée un **SAS Profile** sur [sas.com](https://www.sas.com) (bouton « Sign in » puis « Create profile »).
2. Va sur [welcome.oda.sas.com](https://welcome.oda.sas.com), connecte-toi, accepte les conditions et choisis la région **Europe**.
3. Un e-mail confirme l'inscription. Sur [welcome.oda.sas.com](https://welcome.oda.sas.com), clique sur **SAS Studio**.

### 2. Préparer le zip des données (PowerShell, à la racine du repo)
```powershell
Compress-Archive -Force -DestinationPath data\raw.zip -Path data\raw\insured.csv, data\raw\policies.csv, data\raw\premiums.csv, data\raw\claims.csv, data\raw\mortality_table.csv
```
Pourquoi un zip : certains comptes ODA limitent l'upload à ~10 Mo par fichier, et `premiums.csv` fait ~25 Mo. SAS lit le zip directement, sans le décompresser.

### 3. Déposer les fichiers dans SAS Studio
1. Dans le panneau de gauche **Server Files and Folders**, fais un clic droit sur **Files (Home)**, puis *New → Folder* : `tmp_lakehouse`.
2. Dans `tmp_lakehouse`, crée un sous-dossier `programs`.
3. Clic droit sur `tmp_lakehouse`, puis *Upload files* : `data\raw.zip`.
4. Clic droit sur `programs`, puis *Upload files* : les 6 fichiers de `sas_legacy\programs\`.

### 4. Exécuter
1. Double-clique sur `programs/run_all.sas`, puis clique sur **Run** (icône « personnage qui court », ou F3).
2. Attends 1 à 3 minutes. L'onglet **Results** affiche 4 tableaux. Le premier (« Lignes ERROR / WARNING ») doit être **vide**.
3. S'il ne l'est pas, copie ces lignes et donne-les à Claude.

### 5. Récupérer les résultats
1. Rafraîchis le dossier `tmp_lakehouse`. Le fichier `sas_results.zip` y est apparu : clic droit, puis *Download File*.
2. Extrais-le dans le dossier `sas_legacy\` du repo. Tu obtiens `sas_legacy\outputs\*.csv` et `sas_legacy\logs\run_all.log`.
