# Pipeline Big Data avec Apache Airflow

## Table des matières
- [Introduction](#introduction)
- [Objectifs pédagogiques](#objectifs-pédagogiques)
- [Architecture du pipeline](#architecture-du-pipeline)
- [Prérequis](#prérequis)
- [Installation](#installation)
- [Structure du projet](#structure-du-projet)
- [Exécution du pipeline](#exécution-du-pipeline)
- [Résultats attendus](#résultats-attendus)
- [Dépannage](#dépannage)

## Introduction

Ce projet implémente un pipeline Big Data complet orchestré par Apache Airflow. Il simule le flux de données depuis l'ingestion jusqu'à l'analyse, en passant par le Data Lake et le Data Lakehouse.

## Objectifs pédagogiques

À la fin de cet atelier, vous serez capable de :
- Comprendre un pipeline Big Data end-to-end
- Identifier les rôles du Data Lake et du Data Lakehouse
- Implémenter un DAG Airflow représentant un pipeline réel
- Orchestrer les différentes étapes du pipeline
- Superviser l'exécution via l'interface Airflow

## Architecture du pipeline

### Pipeline logique

```
Sources → Ingestion → Data Lake → Traitement → Lakehouse → Analytics
```

### Explication des zones

| Zone | Rôle | Répertoire |
|------|------|-----------|
| **Data Lake** | Stockage des données brutes | `data/raw/` |
| **Processing** | Zone de transformation | `data/processed/` |
| **Data Lakehouse** | Données fiables pour l'analyse | `data/curated/` |

### Composants techniques

- **Apache Airflow 2.8.1** - Orchestration
- **PostgreSQL 13** - Métadonnées Airflow
- **Python** - Logique de traitement
- **Docker** - Conteneurisation

## Prérequis

Avant de commencer, assurez-vous d'avoir installé :

- [Docker](https://www.docker.com/get-started) (version 20.10+)
- [Docker Compose](https://docs.docker.com/compose/install/) (version 1.29+)
- Un navigateur web moderne
- Un éditeur de texte (VS Code, Sublime Text, etc.)

### Vérification de l'installation

```bash
docker --version
docker-compose --version
```

## Installation

### Étape 1 : Cloner ou créer le projet

```bash
# Créer la structure du projet
mkdir airflow-bigdata-pipeline
cd airflow-bigdata-pipeline

# Créer les dossiers nécessaires
mkdir -p dags data/raw data/processed data/curated
```

### Étape 2 : Créer le fichier docker-compose.yml

Créez le fichier `docker-compose.yml` à la racine du projet avec le contenu fourni dans les artifacts.

### Étape 3 : Créer le DAG

Créez le fichier `dags/bigdata_pipeline.py` avec le code du pipeline.

### Étape 4 : Initialiser Airflow

**Ces commandes sont à exécuter une seule fois**

```bash
# Initialiser la base de données
docker-compose run airflow-webserver airflow db init

# Créer l'utilisateur administrateur
docker-compose run airflow-webserver airflow users create \
  --username airflow \
  --password airflow \
  --firstname Airflow \
  --lastname Admin \
  --role Admin \
  --email admin@airflow.local
```

![Terminal montrant l'initialisation de la base de données](screenshots/airflowinit.png)

### Étape 5 : Démarrer les services

```bash
# Démarrer tous les services
docker-compose up -d

# Vérifier que les services sont actifs
docker-compose ps
```

![Screenshot: Résultat de docker-compose ps](screenshots/dockerps.png)

## Structure du projet

```
airflow-bigdata-pipeline/
│
├── docker-compose.yml          # Configuration Docker
├── dags/
│   └── bigdata_pipeline.py     # Définition du DAG
└── data/
    ├── raw/                    # Data Lake (données brutes)
    ├── processed/              # Zone intermédiaire
    └── curated/                # Data Lakehouse (données finales)
```

## Exécution du pipeline

### 1. Accéder à l'interface Airflow

Ouvrez votre navigateur et accédez à : **http://localhost:8080**

**Identifiants de connexion :**
- Nom d'utilisateur : `airflow`
- Mot de passe : `airflow`

![Page de login Airflow](screenshots/airflowlogin.png)

### 2. Page d'accueil

Après connexion, vous verrez la liste des DAGs disponibles.


![Liste des DAGs avec bigdata_pipeline_complete](screenshots/airflowdashboard1.png)

### 3. Activer le DAG

- Localisez le DAG `bigdata_pipeline_complete`
- Cliquez sur le **toggle switch** à gauche du nom pour l'activer (il devient bleu/vert)

![DAG activé](screenshots/dagOn.png)

### 4. Déclencher manuellement le pipeline

- Cliquez sur le nom du DAG `bigdata_pipeline_complete`
- Cliquez sur le bouton **▶ Trigger DAG** en haut à droite
- Confirmez l'exécution dans la popup

![Bouton Trigger DAG](screenshots/TriggerDAG.png)

### 5. Vue Graph - Visualisation du pipeline

Cliquez sur l'onglet **Graph** pour voir la représentation visuelle du pipeline.


![Vue Graph montrant les 5 tâches connectées](screenshots/vueGraph.png)

**Vous devriez voir les 5 tâches suivantes :**

```
ingest → validate → transform → load_lakehouse → analytics
```

### 6. Suivi de l'exécution

Les tâches changent de couleur selon leur état :

| Couleur | État | Signification |
|---------|------|---------------|
| 🟢 Vert | Success | Tâche terminée avec succès |
| 🔴 Rouge | Failed | Tâche échouée |
| 🔵 Bleu clair | Running | Tâche en cours d'exécution |
| ⚪ Gris | Queued/None | Tâche en attente |


### 7. Consultation des logs

Pour voir les détails d'exécution d'une tâche :

1. Cliquez sur une tâche (ex: `ingest`)
2. Dans la popup, cliquez sur **Log**
3. Lisez les messages d'exécution

![Log de la tâche ingest](screenshots/ingestLog.png)

### 8. Vue Grid - Historique des exécutions

L'onglet **Grid** montre l'historique de toutes les exécutions du DAG.

![Vue Grid montrant les exécutions](screenshots/GridVue.png)

### 9. Vue Gantt - Timeline d'exécution

L'onglet **Gantt** affiche la durée d'exécution de chaque tâche.

![Vue Gantt](screenshots/GanttVue.png)

## Résultats attendus

### Vérification des fichiers créés

Après l'exécution réussie du pipeline, vérifiez la création des fichiers :

```bash
# Vérifier les fichiers
ls -la data/raw/
ls -la data/processed/
ls -la data/curated/

# Afficher le contenu
cat data/raw/sales.csv
cat data/processed/sales_clean.csv
cat data/curated/sales_curated.csv
```

**Contenu attendu des fichiers :**

```csv
client,amount
A,100
B,200
A,150
C,300
```

![alt text](screenshots/fichiersCree.png)

### Schéma du flux de données

```
┌─────────────────────┐
│   Sources           │
└──────────┬──────────┘
           │
           ▼
┌─────────────────────┐
│   Ingestion         │ ← Tâche: ingest
└──────────┬──────────┘
           │
           ▼
┌─────────────────────┐
│   Data Lake (RAW)   │ ← data/raw/sales.csv
└──────────┬──────────┘
           │
           ▼
┌─────────────────────┐
│   Validation        │ ← Tâche: validate
└──────────┬──────────┘
           │
           ▼
┌─────────────────────┐
│   Transformation    │ ← Tâche: transform
└──────────┬──────────┘
           │
           ▼
┌─────────────────────┐
│   Processed         │ ← data/processed/sales_clean.csv
└──────────┬──────────┘
           │
           ▼
┌─────────────────────┐
│   Load Lakehouse    │ ← Tâche: load_lakehouse
└──────────┬──────────┘
           │
           ▼
┌─────────────────────┐
│   Lakehouse (Curated)│ ← data/curated/sales_curated.csv
└──────────┬──────────┘
           │
           ▼
┌─────────────────────┐
│   Analytics         │ ← Tâche: analytics
└─────────────────────┘
```

## Dépannage

### Problème : Les services ne démarrent pas

**Solution :**

```bash
# Arrêter tous les conteneurs
docker-compose down

# Nettoyer les volumes ( supprime les données)
docker-compose down -v

# Réinitialiser
docker-compose run airflow-webserver airflow db init
docker-compose up -d
```

### Problème : Le DAG n'apparaît pas dans l'interface

**Vérifications :**

1. Le fichier `bigdata_pipeline.py` est bien dans le dossier `dags/`
2. Le fichier ne contient pas d'erreurs de syntaxe Python
3. Vérifiez les logs du scheduler :

```bash
docker-compose logs airflow-scheduler
```

4. Attendez 30 secondes à 1 minute pour que le DAG soit détecté

### Problème : Une tâche échoue (rouge)

**Solution depuis l'interface Airflow :**

1. Cliquez sur la tâche en échec
2. Cliquez sur **Log** pour identifier l'erreur
3. Cliquez sur **Clear** pour réinitialiser la tâche
4. Relancez le DAG avec **Trigger DAG**


### Problème : Port 8080 déjà utilisé

**Solution :**

Modifiez le port dans `docker-compose.yml` :

```yaml
ports:
  - "8081:8080"  # Utilisez 8081 au lieu de 8080
```

Puis accédez à : http://localhost:8081

### Vérifier les logs des conteneurs

```bash
# Logs du webserver
docker-compose logs airflow-webserver

# Logs du scheduler
docker-compose logs airflow-scheduler

# Logs de PostgreSQL
docker-compose logs postgres

# Suivre les logs en temps réel
docker-compose logs -f
```

## Commandes utiles

### Gestion des services Docker

```bash
# Démarrer les services
docker-compose up -d

# Arrêter les services
docker-compose down

# Redémarrer les services
docker-compose restart

# Voir l'état des conteneurs
docker-compose ps

# Voir les logs
docker-compose logs -f
```

### Commandes Airflow CLI

```bash
# Lister les DAGs
docker-compose run airflow-webserver airflow dags list

# Tester une tâche spécifique
docker-compose run airflow-webserver airflow tasks test bigdata_pipeline_complete ingest 2024-01-01

# Déclencher un DAG manuellement
docker-compose run airflow-webserver airflow dags trigger bigdata_pipeline_complete
```

## Concepts clés appris

### 1. Pipeline Big Data
Un pipeline Big Data est une série d'étapes orchestrées pour traiter des données depuis leur source jusqu'à leur exploitation finale.

### 2. Data Lake vs Data Lakehouse
- **Data Lake** : Stockage brut de toutes les données
- **Data Lakehouse** : Données structurées, nettoyées et fiables pour l'analyse

### 3. Orchestration avec Airflow
Airflow permet de :
- Définir l'ordre d'exécution des tâches
- Gérer les dépendances entre tâches
- Planifier l'exécution automatique
- Surveiller et diagnostiquer les erreurs
- Relancer des tâches échouées

### 4. DAG (Directed Acyclic Graph)
Un DAG est un graphe orienté sans cycle qui représente les dépendances entre tâches.

## Ressources supplémentaires

- [Documentation officielle Apache Airflow](https://airflow.apache.org/docs/)
- [Tutoriels Airflow](https://airflow.apache.org/docs/apache-airflow/stable/tutorial.html)
- [Best practices Airflow](https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html)

---

**Auteur** : IDRISSI Yassine
**Date** : Décembre 2024  
**Institution** : ENSET - Univ. HASSAN II