# 🎫 Real-Time Ticket Streaming Pipeline

## 📖 Présentation

Ce projet implémente un pipeline **ETL en temps réel** permettant de générer, transporter, traiter et stocker des tickets clients.

Les tickets sont générés de manière continue par un producteur Python, envoyés dans un cluster **Redpanda** (compatible Apache Kafka), consommés par **Apache Spark Structured Streaming**, enrichis puis sauvegardés sous forme de fichiers **JSON**.



## Architecture du projet

```text
.
├── docker-compose.yaml
│
├── producer
│   ├── Dockerfile
│   ├── requirements.txt
│   └── tickets_generator.py
│
├── consumer
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── streaming_pipeline.py
│   └── output
│       ├── tickets/
│       └── checkpoints/
│
└── README.md
```

## Schéma des flux
```mermaid
flowchart LR
    A["Producer Python<br/>Génère des tickets"] 
    B["Redpanda<br/>Topic: client_tickets"]
    C["Spark Streaming<br/>Consomme et enrichit"]
    D["Fichiers JSON<br/>consumer/output/tickets"]

    A -->|"Envoie les tickets JSON"| B
    B -->|"Flux Kafka continu"| C
    C -->|"Sauvegarde en JSON"| D
```

### Fonctionnement du pipeline

Le pipeline fonctionne de manière continue selon les étapes suivantes :

1. Le **Producer** génère des tickets clients aléatoires.
2. Chaque ticket est converti en JSON.
3. Les tickets sont publiés dans le topic **client_tickets** du cluster Redpanda.
4. Spark Structured Streaming écoute continuellement ce topic.
5. Les tickets sont désérialisés.
6. Une équipe de traitement est attribuée selon le type de demande.
7. Les tickets enrichis sont sauvegardés dans des fichiers JSON.
8. Les checkpoints Spark sont enregistrés afin de permettre une reprise du traitement.


###  Exemple de ticket

```json
{
    "ticket_id": "3dbf96f4-a8d5-4d6d-a8b8-18d4a90ec730",
    "client_id": 2145,
    "created_at": "2026-07-05T09:14:32",
    "request": "My internet connection is unstable.",
    "request_type": "technical",
    "priority_level": "high",
    "team": "Tech Support"
}
```

### Transformation

Spark réalise :

- lecture continue du topic Kafka
- désérialisation JSON 
- enrichissement des données 
- ajout d'une colonne **team**.

Affectation des tickets :

| request_type | team |
|--------------|------|
| billing | Finance Team |
| technical | Tech Support |
| delivery | Logistics |
| refund | Customer Care |
| account | General Support |



## Résultats

Après quelques secondes de fonctionnement, les fichiers apparaissent dans :

```
consumer/output/tickets/
```

Exemple :

```
consumer/output/
├── tickets
│   ├── part-00000-....
│   ├── part-00001-....
│   └── ...
│
└── checkpoints
```


## Exécution du projet

Construire les images :

```bash
docker compose build
```

Démarrer tous les services :

```bash
docker compose up
```

ou

```bash
docker compose up --build
```

Arrêter le pipeline :

```bash
docker compose down
```

Suppression des volumes :

```bash
docker compose down -v
```


## Technologies utilisées

| Technologie | Rôle |
|-------------|------|
| Python 3 | Développement du Producer et du Consumer |
| Docker | Conteneurisation |
| Docker Compose | Orchestration des services |
| Redpanda | Broker de messages compatible Kafka |
| Apache Spark 3.5 | Traitement des flux de données |
| Spark Structured Streaming | Consommation temps réel |
| Faker | Génération de données aléatoires |
| kafka-python | Producteur Kafka |
| JSON | Format de stockage |

