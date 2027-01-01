# FraudGuard : détection de fraude bancaire en temps réel

Projet de fin de module (BPMN et Big Data, Ingénierie des Données), FSTM 2026/2027.
**Statut :** version initiale, implémentation en cours.

## 1. Contexte et membres

Une banque mobile veut détecter les fraudes au moment où elles se produisent (prise de contrôle d'un compte, transfert de tout l'argent, puis retrait). L'équipe conformité suit les montants bloqués et l'historique de risque des comptes.

| Membre | Rôle principal | GitHub |
|---|---|---|
| À compléter | Infrastructure Docker, HDFS | |
| À compléter | Kafka, Spark Streaming | |
| À compléter | Spark MLlib, évaluation | |
| À compléter | Entrepôt, Talend, Power BI | |
| Mohamed Ed-dami | Infrastructure Docker, HDFS | [ED-DAMI](https://github.com/ED-DAMI) |
| Israe Yaaya | Kafka, Spark Streaming | [Uranus-rae](https://github.com/Uranus-rae) |
| Walid Kajdal | Spark MLlib, évaluation | [walidKajdal](https://github.com/walidKajdal) |
| Asmae Boukdir | Entrepôt, Talend, Power BI | [Asmae106](https://github.com/Asmae106) |
 
 Chaque membre doit pouvoir expliquer tout le projet.

## 2. Architecture

```mermaid
flowchart LR
    CSV[PaySim CSV] --> P[Producteur Python]
    P --> K[Kafka : transactions]
    K --> S[Spark Streaming<br/>règles + MLlib]
    CSV --> H[(HDFS)]
    H --> ML[Spark batch<br/>entraînement]
    ML --> S
    S --> M[(MongoDB : alertes)]
    S --> H
    M --> T[Talend]
    H --> T
    T --> PG[(PostgreSQL)]
    PG --> BI[Power BI]
```

PostgreSQL (Docker) remplace MySQL (XAMPP). *Validation de l'enseignante : en attente.*

## 3. Données

[PaySim, Synthetic Financial Datasets For Fraud Detection](https://www.kaggle.com/datasets/ealaxi/paysim1) : environ 6,3 millions de transactions synthétiques sur 744 heures (colonne `step`), CSV d'environ 470 Mo.

`isFraud` sert à évaluer les résultats. Son usage comme étiquette d'entraînement est à confirmer avec l'enseignante.

Le CSV n'est pas versionné (`data/` est ignoré par Git). Pour le télécharger dans `data/paysim.csv` avec [uv](https://docs.astral.sh/uv/) :

```bash
uv run dowload.py
```
## 4. Structure du dépôt

```text
fraudguard/
├── docker-compose.yml
├── README.md
├── big-data/
│   ├── producer/
│   ├── batch/
│   ├── streaming/
│   └── results/
└── data-engineering/
    ├── sql/
    ├── talend/
    ├── powerbi/
    └── docs/
```

## 5. Lancement

Prérequis : Docker, Docker Compose, Git, Talend Open Studio, Power BI Desktop.

```bash
git clone https://github.com/ED-DAMI/FraudGruard.git
cd FraudGruard
docker compose up -d
```

À ce stade, `docker-compose.yml` est vide : PostgreSQL, Kafka, HDFS, Spark et MongoDB restent à ajouter.

Étapes prévues : chargement dans HDFS, conversion Parquet, entraînement, streaming, producteur, jobs Talend, actualisation Power BI.

## 6. Détection

| Règle | Principe (seuils à fixer après exploration) |
|---|---|
| Compte vidé | Le montant correspond à la totalité du solde de l'émetteur |
| Rafale | Plusieurs transactions d'un compte dans une fenêtre, avec watermark |
| Montant anormal | Montant supérieur à un seuil par type |

Modèle : classification Spark MLlib, entraînement sur le début de la période, test sur la fin.

## 7. Entrepôt de données

**Grain :** une ligne = une transaction, pour analyser chaque alerte et chaque fraude au niveau le plus fin.

```mermaid
erDiagram
    DIM_COMPTE ||--o{ FAIT_TRANSACTION : emetteur
    DIM_COMPTE ||--o{ FAIT_TRANSACTION : destinataire
    DIM_TYPE ||--o{ FAIT_TRANSACTION : type
    DIM_TEMPS ||--o{ FAIT_TRANSACTION : heure
    FAIT_TRANSACTION {
        string id_transaction UK
        int sk_emetteur FK
        int sk_destinataire FK
        int sk_type FK
        int sk_temps FK
        decimal montant
        decimal score_risque
        boolean regle_compte_vide
        boolean regle_rafale
        boolean regle_montant
        boolean is_fraud
    }
    DIM_COMPTE {
        int sk_compte PK
        string id_compte
        string categorie_risque
        datetime date_debut
        datetime date_fin
        boolean est_courant
    }
```

- **SCD type 2 :** `categorie_risque` passe par normal, surveillé, bloqué, selon les règles et le score (jamais selon `is_fraud`).
- **Dimension à rôles :** `DIM_COMPTE` joue émetteur et destinataire.
- **Incrémental :** `id_transaction`, généré de façon déterministe, évite les doublons.
- Les rejets et un journal d'exécution sont conservés.

## 8. Résultats

| Approche | Précision | Rappel | Matrice de confusion |
|---|---|---|---|
| Règles seules | À mesurer | À mesurer | À mesurer |
| Modèle | À mesurer | À mesurer | À mesurer |
| Règles + modèle | À mesurer | À mesurer | À mesurer |

À ajouter : fraudes par type, déséquilibre des classes, latence des alertes, historique SCD2 d'un compte bloqué, captures.

## 9. Tableau de bord Power BI

Rôles **analyste** et **direction** (sécurité au niveau des lignes).
Indicateurs : montant bloqué, nombre et taux de fraudes, fraudes par type, alertes par règle, taux de fausses alertes, comptes par catégorie de risque.

*Captures à ajouter.*

## 10. Livrables

- [ ] Docker Compose complet
- [ ] README finalisé
- [ ] Dictionnaire de données
- [ ] Jobs Talend exportés
- [ ] Fichier `.pbix`
- [ ] Vidéo de démonstration (3 minutes maximum)
