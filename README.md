# banking-lakehouse

Pipeline lakehouse en architecture **medallion** (Bronze → Silver → Gold) sur **Databricks Free Edition**,
appliqué à des données bancaires **synthétiques** : clients, comptes et un an de transactions (2025).
Les colonnes s'inspirent du dataset bancaire Berka.

## Objectif

Repérer les clients qui risquent de quitter la banque à partir de leur activité. Le pipeline
calcule pour chaque client la variation de sa fréquence et de ses montants de transactions, et
son nombre de jours d'inactivité.

Le générateur marque en secret une partie des clients comme « décrocheurs » : leur activité baisse
à partir de juillet, août ou septembre. Cette liste est écrite dans `_hidden_droppers.csv`, qui
sert **uniquement à l'évaluation** : le pipeline ne lit jamais ce fichier.

## Architecture

```mermaid
flowchart LR
    G[Générateur<br/>pandas] -->|CSV| V[(Volume<br/>workspace.default.raw)]
    V --> B[Bronze<br/>données brutes]
    B --> S[Silver<br/>nettoyées + rejets]
    S --> O[Gold<br/>agrégats + indicateurs]
    V -. _hidden_droppers.csv<br/>évaluation seulement .-> E[Évaluation<br/>à venir]
```

| Couche | Rôle |
| --- | --- |
| **Bronze** | Copie brute des CSV en tables Delta, avec le fichier d'origine (`source_file`) et l'heure de chargement (`loaded_at`). |
| **Silver** | Suppression des doublons, typage, unification des deux formats de date, normalisation du segment. Les transactions invalides partent dans une table de rejets avec leur motif. |
| **Gold** | Activité par client et par mois, grille complète client × mois, puis indicateurs par client. |

## Données générées

- 5 000 clients
- 7 521 comptes
- 533 200 transactions

Le générateur injecte volontairement des défauts que Silver doit corriger ou rejeter :
dates au format `jj/mm/aaaa`, montants nuls, comptes inexistants, doublons, et une variante
d'écriture du segment (`PME` / `pme`).

## Tables

Toutes les tables sont des tables Delta dans `workspace.default`.

| Table | Lignes | Contenu |
| --- | ---: | --- |
| `bronze_clients` | 5 000 | Clients bruts |
| `bronze_comptes` | 7 521 | Comptes bruts |
| `bronze_transactions` | 535 866 | Transactions brutes : 533 200 + 2 666 doublons |
| `silver_clients` | 5 000 | Clients, segment en minuscules |
| `silver_comptes` | 7 521 | Comptes |
| `silver_transactions` | 530 536 | Transactions valides, dates et montants typés |
| `silver_rejects` | 2 664 | Transactions rejetées : 1 600 `montant_nul`, 1 064 `compte_inconnu` |
| `gold_client_month` | 53 575 | Activité par client et par mois (nombre, total en MAD, dernière transaction) |
| `gold_client_month_full` | 60 000 | Grille complète 5 000 clients × 12 mois, mois sans activité à 0 |
| `gold_features` | 5 000 | Indicateurs par client à fin septembre 2025 |

Contrôle Silver : 530 536 transactions valides + 2 664 rejets = 533 200, soit toutes les
transactions après suppression des doublons.

### Indicateurs de `gold_features`

Les 3 mois de juillet à septembre 2025 sont comparés aux 3 mois précédents :

- `var_freq` : variation du nombre de transactions ;
- `var_montant` : variation du montant total ;
- `jours_inactif` : jours entre la dernière transaction (jusqu'à fin septembre) et le 1er octobre 2025.

Avec les seuils fixés pour l'instant, sur les 5 000 clients :

- 436 clients sont en chute de fréquence (`var_freq` ≤ -50 %) ;
- 552 clients sont inactifs depuis plus de 30 jours (`jours_inactif` > 30).

## Évaluation

La comparaison avec `_hidden_droppers.csv` (précision et rappel) est **à venir**.

## Lancer le projet

1. Créer un compte **Databricks Free Edition**.
2. Importer les notebooks dans l'espace de travail : *Workspace → Import*, ou *Create → Git folder*
   avec l'URL de ce dépôt.
3. Les exécuter dans l'ordre, sur le calcul serverless :
   1. `data_generator/generate_data.py` : crée le Volume `workspace.default.raw` et y écrit les CSV ;
   2. `notebooks/01_bronze.py` ;
   3. `notebooks/02_silver.py` ;
   4. `notebooks/03_gold.py`.

Les notebooks utilisent le catalogue `workspace` et le schéma `default`, présents par défaut dans
Databricks Free Edition. Aucun CSV n'est versionné : le générateur les recrée à chaque exécution.

## Structure du dépôt

```
data_generator/   Générateur de données synthétiques (notebook Databricks)
notebooks/        Pipeline : 01_bronze, 02_silver, 03_gold (notebooks Databricks au format .py)
tests/            Tests (à venir)
```

## Limites connues

- **Données synthétiques :** les comportements viennent du générateur, pas de vrais clients.
  Les résultats ne disent rien d'une vraie banque.
- **`categorie` et `sens` sont tirés indépendamment :** une transaction « salaire » peut donc être
  un débit.
- **Règles de risque fixées à la main :** les seuils (-50 % de fréquence, 30 jours d'inactivité) ont
  été choisis manuellement, sans être appris ni validés sur les données.
