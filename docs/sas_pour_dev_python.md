# SAS pour un développeur Python

Objectif : savoir **lire** un programme SAS et le traduire en PySpark. Pas besoin de savoir en écrire.

## 1. Le modèle mental
SAS a été créé dans les années 70 et reste très utilisé par les actuaires en banque et en assurance.
Un programme SAS est une suite de **blocs** qui se terminent par `run;` ou `quit;`. Il en existe deux sortes :

| Bloc | Rôle | Équivalent |
|---|---|---|
| `DATA ...; ... run;` | Crée une table en lisant une autre **ligne par ligne** | une chaîne `withColumn` / `filter` |
| `PROC xxx ...; run;` | Appelle une procédure toute faite (trier, agréger, SQL…) | une méthode ou une fonction Spark |

Une **table** SAS (*dataset*) correspond à un DataFrame. Une **librairie** (`libname`) est un dossier de tables : `work.x` est temporaire, et `tmp.x` est permanente, comme une table Delta sauvegardée.

## 2. Dictionnaire de traduction
| SAS | PySpark | Remarque |
|---|---|---|
| `data b; set a; run;` | `b = a` | copie de table |
| `if age >= 18;` | `.filter(F.col("age") >= 18)` | un `if` sans `then` filtre les lignes |
| `x = y * 2;` | `.withColumn("x", F.col("y") * 2)` | |
| `keep a b;` / `drop c;` | `.select("a", "b")` / `.drop("c")` | |
| `length nom $20;` | type `string` | `$` = texte, sans `$` = nombre |
| `.` (un point) | `null` | valeur manquante numérique |
| `if ... then ...; else ...;` | `F.when(...).otherwise(...)` | |
| `set a b;` | `a.unionByName(b)` | empile les tables |
| `merge a(in=x) b(in=y); by id; if x and y;` | `a.join(b, "id", "inner")` | les 2 tables doivent être **triées** par `id` |
| `... if x;` (après le merge) | `a.join(b, "id", "left")` | `in=` indique de quelle table vient la ligne |
| `proc sort; by id; run;` | `.orderBy("id")` | |
| `proc sort nodupkey; by id; run;` | `row_number()` sur `partitionBy("id").orderBy(ordre du fichier)`, garder 1 | `.dropDuplicates(["id"])` garde une ligne **au hasard** et ne liste pas les rejets |
| `proc sql; ... quit;` | `spark.sql("...")` | SQL presque standard |
| `calculated x` (dans PROC SQL) | réutiliser une colonne du même SELECT | spécifique à SAS |
| `retain total;` + `first.groupe` | `F.sum(...).over(Window...)` | somme cumulée |
| `do i = 1 to n; ... output; end;` | `F.explode(F.sequence(1, n))` | une ligne devient plusieurs |
| `proc transpose; by p; id annee; var sp;` | `.groupBy("p").pivot("annee")` | lignes → colonnes |
| `proc format; value ...` + `put(x, fmt.)` | `F.when(...)` en chaîne | table de correspondance |
| `%let x = 10;` puis `&x` | une constante Python | variable de **macro** = remplacement de texte |
| `%macro f(a); ... %mend;` puis `%f(1)` | une fonction Python | génère du code SAS |

## 3. Exemple complet
```sas
data inventaire;                        /* crée la table "inventaire"     */
  set policies;                         /* à partir de "policies"         */
  if status = "IN_FORCE";               /* filter                         */
  capital_k = sum_assured / 1000;       /* withColumn                     */
  keep policy_id capital_k;             /* select                         */
run;
```
```python
inventaire = (
    policies.filter(F.col("status") == "IN_FORCE")
    .withColumn("capital_k", F.col("sum_assured") / 1000)
    .select("policy_id", "capital_k")
)
```

## 4. Les dates SAS
Une date SAS est un **nombre de jours depuis le 01/01/1960**. 0 correspond au 01/01/1960, et 24 106 au 31/12/2025.
Le *format* (`yymmdd10.`) ne change que l'affichage, pas la valeur.
- Lire un texte en date : `input("2025-12-31", yymmdd10.)` ↔ `F.to_date(...)`
- Date fixe : `'31DEC2025'd` ↔ `F.lit(date(2025, 12, 31))`
- Construire une date : `mdy(12, 31, 2025)` ↔ `F.make_date(2025, 12, 31)`
- En Python : `date(1960, 1, 1) + timedelta(days=n)`. C'est l'un des pièges de la phase 4 : `inventaire_detail.csv` contient volontairement des dates brutes.

## 5. Lire un log SAS
Après chaque exécution, SAS écrit un **log**. Trois niveaux de messages :
- `NOTE:` → information. Exemple : « The data set WORK.X has 10000 observations ». **C'est utile pour vérifier les volumes.**
- `WARNING:` → SAS a continué, mais quelque chose est suspect. À lire.
- `ERROR:` → le bloc a échoué. Les tables suivantes sont souvent vides ou fausses.

Dans notre projet, `run_all.sas` affiche toutes les lignes `ERROR` et `WARNING` dans l'onglet **Results**. Si ce tableau est vide, tout s'est bien passé.

## 6. Où voir chaque notion dans nos programmes
| Notion | Programme |
|---|---|
| Lecture CSV, `INPUT`, `??`, deux tables en sortie | `01_import_qualite.sas` |
| `PROC SORT NODUPKEY DUPOUT=`, `MERGE ... IN=`, macros | `01_import_qualite.sas` |
| `PROC FORMAT`, `put(age, agebd.)`, `PROC SQL GROUP BY` | `02_inventaire.sas` |
| `RETAIN`, `FIRST.`, `PROC TRANSPOSE`, `FULL JOIN` | `03_primes_sinistres.sas` |
| `DO ... OUTPUT`, `mdy()`, merge sur deux clés | `04_exposition_ae.sas` |
| `%include`, `PROC PRINTTO`, `ODS PACKAGE` | `run_all.sas` |
