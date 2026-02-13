# TP5 - Scripts pour les étudiants

> 📓 **Rapport du TP** : Les réponses aux questions, résultats et captures d'écran sont dans le fichier `reponses_tp5.ipynb`.

## 📁 Structure du projet

```
tp5-schema-streaming/
├── docker/
│   └── docker-compose.yml          # Infrastructure Kafka + Schema Registry
├── schemas/
│   ├── order_v1.avsc              # Schéma Avro version 1
│   └── order_v2.avsc              # Schéma Avro version 2
├── producers/
│   ├── producer_json.py           # Producteur JSON (messages variés)
│   └── producer_avro.py           # Producteur Avro
├── consumers/
│   ├── consumer_json_basic.py     # Consommateur JSON simple (ÉTAPE 1)
│   ├── consumer_with_validation.py # Avec validation métier (ÉTAPE 2)
│   └── consumer_avro.py           # Consommateur Avro (ÉTAPE 3-4)
├── models/
│   ├── order.py                   # Classe Order
│   └── validators.py              # Validateurs métier
├── utils/
│   ├── create_topics.py           # Script de création des topics
│   └── test_compatibility.py     # Tests de compatibilité Avro
├── requirements.txt
└── README.md                       # Ce fichier
```

## Installation et démarrage

### 1. Prérequis

- Python 3.8+
- Docker et Docker Compose
- pip

### 2. Installation des dépendances Python

```bash
pip install -r requirements.txt
```

### 3. Démarrer l'infrastructure Kafka

```bash
cd docker
docker-compose up -d
```

Vérifiez que tous les services sont démarrés :

```bash
docker-compose ps
```

Vous devriez voir :

- `zookeeper` (port 2181)
- `kafka` (port 9092)
- `schema-registry` (port 8081)
- `kafka-ui` (port 8080)

### 4. Accéder aux interfaces

- **Kafka UI** : http://localhost:8080
- **Schema Registry API** : http://localhost:8081

### 5. Créer les topics Kafka

```bash
python utils/create_topics.py
```

Topics créés :

- `orders-json` (messages JSON)
- `orders-avro` (messages Avro)
- `orders-valid` (messages validés)
- `invalid-orders` (messages en quarantaine)

## 📝 Déroulement du TP

### ÉTAPE 1 : Ingestion JSON et parsing robuste

#### Objectif

Parser des messages JSON hétérogènes et gérer les erreurs.

#### Actions

1. **Lancer le producteur JSON** (dans un terminal) :

```bash
python producers/producer_json.py
```

2. **Lancer le consommateur basique** (dans un autre terminal) :

```bash
python consumers/consumer_json_basic.py
```

3. **Observer les résultats** :
   - Messages valides → topic `orders-valid`
   - Messages invalides → topic `invalid-orders`
   - Statistiques affichées tous les 100 messages

4. **Consulter les topics** :

```bash
# Messages valides
kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic orders-valid --from-beginning

# Messages invalides (quarantaine)
kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic invalid-orders --from-beginning
```

#### Questions à répondre

- Q1, Q2, Q3 (voir document TP)

---

### ÉTAPE 2 : Validation métier

#### Objectif

Ajouter des règles de validation au-delà du schéma technique.

#### Actions

1. **Arrêter le consommateur basique** (Ctrl+C)

2. **Lancer le consommateur avec validation** :

```bash
python consumers/consumer_with_validation.py
```

3. **Observer** :
   - Détection des montants invalides (négatifs, trop élevés)
   - Détection des timestamps incohérents
   - Détection des doublons

#### Questions à répondre

- Q4, Q5 (voir document TP)

---

### ÉTAPE 3 : Avro et Schema Registry

#### Objectif

Utiliser un schéma formel avec Avro.

#### Actions

1. **Vérifier que le Schema Registry fonctionne** :

```bash
curl http://localhost:8081/subjects
```

2. **Lancer le producteur Avro** :

```bash
python producers/producer_avro.py
```

Le schéma sera automatiquement enregistré dans le Schema Registry.

3. **Lancer le consommateur Avro** :

```bash
python consumers/consumer_avro.py
```

4. **Vérifier le schéma dans le Registry** :

```bash
curl http://localhost:8081/subjects
curl http://localhost:8081/subjects/orders-avro-value/versions/1
```

Ou via l'interface web : http://localhost:8080 → Schema Registry

#### Questions à répondre

- Q6, Q7 (voir document TP)

---

### ÉTAPE 4 : Évolution de schéma (V1 → V2)

#### Objectif

Ajouter un champ `currency` sans casser les consommateurs existants.

#### Actions

1. **Tester la compatibilité du schéma V2** :

```bash
python utils/test_compatibility.py
```

Le script vérifie que V2 est BACKWARD compatible avec V1.

2. **Enregistrer le schéma V2** :
   Le producteur Avro détectera automatiquement le nouveau schéma.

3. **Test de compatibilité** :
   - **Scénario A** : Producteur V2 → Consommateur V1
     - Le consommateur V1 ignore le champ `currency`
   - **Scénario B** : Producteur V1 → Consommateur V2
     - Le champ `currency` sera `null` (valeur par défaut)

#### Questions à répondre

- Q8, Q9, Q10 (voir document TP)

---

### ÉTAPE 5 : Gouvernance et synthèse

#### Questions à répondre

- Q11, Q12, Q13 (voir document TP)

#### Réflexions

- Politique de gestion des schémas dans votre organisation
- Processus de revue et validation
- Outils de monitoring et alerting

---

## 🛠️ Commandes utiles

### Kafka

```bash
# Lister les topics
kafka-topics.sh --bootstrap-server localhost:9092 --list

# Détails d'un topic
kafka-topics.sh --bootstrap-server localhost:9092 \
  --describe --topic orders-json

# Consommer un topic depuis le début
kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic orders-json --from-beginning

# Supprimer un topic
kafka-topics.sh --bootstrap-server localhost:9092 \
  --delete --topic orders-json
```

### Schema Registry

```bash
# Lister tous les sujets
curl http://localhost:8081/subjects

# Obtenir toutes les versions d'un sujet
curl http://localhost:8081/subjects/orders-avro-value/versions

# Obtenir un schéma spécifique
curl http://localhost:8081/subjects/orders-avro-value/versions/1

# Vérifier la compatibilité
curl -X POST http://localhost:8081/compatibility/subjects/orders-avro-value/versions/latest \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  -d '{"schema": "{\"type\":\"record\",\"name\":\"Order\",\"fields\":[...]}"}'

# Définir le mode de compatibilité
curl -X PUT http://localhost:8081/config/orders-avro-value \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  -d '{"compatibility": "BACKWARD"}'
```

### Docker

```bash
# Démarrer les services
docker-compose up -d

# Arrêter les services
docker-compose down

# Voir les logs
docker-compose logs -f kafka
docker-compose logs -f schema-registry

# Nettoyer complètement (ATTENTION : supprime toutes les données)
docker-compose down -v
```

## 🐛 Dépannage

### Problème : Kafka ne démarre pas

```bash
# Vérifier les logs
docker-compose logs kafka

# Redémarrer proprement
docker-compose down
docker-compose up -d
```

### Problème : Schema Registry inaccessible

```bash
# Vérifier que Kafka est démarré
docker-compose ps

# Vérifier les logs
docker-compose logs schema-registry
```

### Problème : Messages ne sont pas consommés

```bash
# Vérifier que le topic existe
kafka-topics.sh --bootstrap-server localhost:9092 --list

# Vérifier le consumer group
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --describe --group order-processor-group
```

### Problème : Erreur de compatibilité Avro

```bash
# Vérifier la configuration de compatibilité
curl http://localhost:8081/config/orders-avro-value

# Changer le mode (si nécessaire pour les tests)
curl -X PUT http://localhost:8081/config/orders-avro-value \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  -d '{"compatibility": "NONE"}'
```

## 📊 Métriques à observer

- **Throughput** : messages/seconde
- **Taux d'erreur** : % de messages invalides
- **Latence** : temps de traitement par message
- **Taux de réussite du parsing** : valid vs invalid

## 📚 Ressources

- [Documentation Kafka](https://kafka.apache.org/documentation/)
- [Confluent Schema Registry](https://docs.confluent.io/platform/current/schema-registry/index.html)
- [Apache Avro](https://avro.apache.org/docs/current/)
- [Kafka Python](https://kafka-python.readthedocs.io/)

## ✅ Checklist de livraison

- [ ] Code Python fonctionnel (tous les scripts)
- [ ] Schémas Avro V1 et V2 enregistrés
- [ ] Captures d'écran (Kafka UI, Schema Registry)
- [ ] Réponses aux 13 questions
- [ ] Rapport de métriques (throughput, erreurs)
- [ ] Documentation des tests de compatibilité

## 🎯 Critères d'évaluation

1. **Fonctionnalité** (40%) : Pipeline complet et opérationnel
2. **Robustesse** (20%) : Gestion des erreurs et validation
3. **Compréhension** (25%) : Qualité des réponses aux questions
4. **Code** (15%) : Lisibilité, documentation, bonnes pratiques
