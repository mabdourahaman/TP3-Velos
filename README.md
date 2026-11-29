\# TP3 – Prévoir la demande de vélos avec Spark MLlib et Iceberg

\## Présentation

Ce projet consiste à construire un pipeline de traitement de données et de Machine Learning permettant de prévoir la demande horaire de vélos à partir du dataset Bike Sharing.

Le projet utilise une architecture Lakehouse organisée en trois couches :

\- \*\*Bronze\*\* : stockage des données sources.
\- \*\*Silver\*\* : données nettoyées et préparées avec Apache Iceberg.
\- \*\*Gold\*\* : métriques d'évaluation et prédictions des modèles.

\## Technologies utilisées

\- Apache Spark 3.5.1
\- Spark MLlib
\- Apache Iceberg 1.6.1
\- MinIO
\- MySQL
\- Docker
\- Python

\## Modèles étudiés

Trois algorithmes de régression sont comparés :

1\. Régression linéaire
2\. Arbre de décision
3\. Forêt aléatoire

Une méthode de référence (baseline) est également utilisée pour comparer les performances.

\## Organisation du projet

\- `jobs/` : scripts de vérification, préparation, entraînement, comptage de silver, verification des versions.
\- `conf/` : configuration exemple.
\- `rapport/` : rapport final et captures d'écran.
\- `lancer.ps1` : script de lancement des traitements.
\- `compose.yaml` : configuration de l'environnement Docker.

\## Exécution
1\. Démarrer les conteneurs Docker.
2\. Configurer MinIO et MySQL.
3\. Préparer `conf/tp.json` à partir de `conf/tp.example.json`.
4\. Exécuter les scripts depuis PowerShell.

Exemple :

```powershell
.\\lancer.ps1 -Job check.py
.\\lancer.ps1 -Job prepare.py
.\\lancer.ps1 -Job train.py
```