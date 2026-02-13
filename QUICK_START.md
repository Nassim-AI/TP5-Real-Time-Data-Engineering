# 🚀 Guide de démarrage rapide - TP5

## Installation (5 minutes)

### 1. Extraire l'archive
```bash
tar -xzf tp5_scripts.tar.gz
cd tp5_scripts
```

### 2. Installer les dépendances Python
```bash
pip install -r requirements.txt
```

### 3. Démarrer Kafka + Schema Registry
```bash
cd docker
docker-compose up -d
```

Attendez 30 secondes que tous les services démarrent.

### 4. Créer les topics Kafka
```bash
cd ..
python utils/create_topics.py
```

## ✅ Vérification de l'installation

### Tester Kafka
```bash
# Lister les topics
docker exec tp5-kafka kafka-topics --bootstrap-server localhost:9092 --list
```

Vous devriez voir : `orders-json`, `orders-avro`, `orders-valid`, `invalid-orders`

### Tester Schema Registry
```bash
curl http://localhost:8081/subjects
```

### Accéder à Kafka UI
Ouvrez votre navigateur : http://localhost:8080

---

## 📝 Déroulement du TP

### ÉTAPE 1 : Parsing JSON robuste (15-20 min)

#### Terminal 1 : Lancer le producteur JSON
```bash
python producers/producer_json.py
```

#### Terminal 2 : Lancer le consommateur basique
```bash
python consumers/consumer_json_basic.py
```

#### Observer les résultats
- Messages valides → `orders-valid`
- Messages invalides → `invalid-orders`

#### Consulter les messages invalides
```bash
docker exec tp5-kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic invalid-orders \
  --from-beginning
```

#### ✏️ Répondre aux questions Q1, Q2, Q3

---

### ÉTAPE 2 : Validation métier (15-20 min)

#### Arrêter le consommateur de l'étape 1 (Ctrl+C)

#### Lancer le consommateur avec validation
```bash
python consumers/consumer_with_validation.py
```

#### Observer
- Détection des montants invalides
- Détection des timestamps incohérents
- Détection des doublons

#### ✏️ Répondre aux questions Q4, Q5

---

### ÉTAPE 3 : Avro + Schema Registry (20-25 min)

#### Terminal 1 : Lancer le producteur Avro V1
```bash
python producers/producer_avro.py --schema v1
```

#### Terminal 2 : Lancer le consommateur Avro
```bash
python consumers/consumer_avro.py
```

#### Vérifier le schéma dans le Registry
```bash
# Via curl
curl http://localhost:8081/subjects

# Via l'interface web
# Ouvrir : http://localhost:8080 → Schema Registry
```

#### ✏️ Répondre aux questions Q6, Q7

---

### ÉTAPE 4 : Évolution de schéma V1 → V2 (20-25 min)

#### Tester la compatibilité
```bash
python utils/test_compatibility.py
```

Le script vérifie que V2 est BACKWARD compatible avec V1.

#### Test Scénario A : Producteur V2 → Consommateur V1

**Terminal 1 :** Producteur V2
```bash
python producers/producer_avro.py --schema v2
```

**Terminal 2 :** Consommateur (déjà lancé, supporte V1 et V2)
```bash
python consumers/consumer_avro.py
```

**Observation attendue :**
- Le consommateur reçoit les messages V2
- Le champ `currency` est visible
- Aucune erreur

#### Test Scénario B : Mélange V1 et V2

**Terminal 1 :** Producteur V1
```bash
python producers/producer_avro.py --schema v1
```

**Terminal 3 :** Producteur V2 (en parallèle)
```bash
python producers/producer_avro.py --schema v2 --delay 1.5
```

**Terminal 2 :** Consommateur unique
```bash
python consumers/consumer_avro.py
```

**Observation attendue :**
- Le consommateur traite les deux versions
- Messages V1 : `currency=None`
- Messages V2 : `currency=EUR/USD/GBP`

#### ✏️ Répondre aux questions Q8, Q9, Q10

---

### ÉTAPE 5 : Gouvernance et synthèse (15 min)

#### ✏️ Répondre aux questions Q11, Q12, Q13

#### Prendre des captures d'écran
1. Kafka UI avec les topics
2. Schema Registry avec les versions
3. Statistiques du consommateur

---

## 🛠️ Commandes utiles

### Réinitialiser tout
```bash
# Arrêter les consommateurs (Ctrl+C dans chaque terminal)

# Supprimer les topics
python utils/create_topics.py delete

# Recréer les topics
python utils/create_topics.py
```

### Voir les logs Kafka
```bash
docker-compose logs -f kafka
```

### Redémarrer proprement
```bash
docker-compose down
docker-compose up -d
sleep 30  # Attendre le démarrage
python utils/create_topics.py
```

---

## 📊 Livrables attendus

- [ ] Code fonctionnel (tous les scripts exécutés avec succès)
- [ ] Captures d'écran (Kafka UI, Schema Registry)
- [ ] Réponses aux 13 questions (dans un document séparé)
- [ ] Statistiques de traitement (copier les logs)

---

## ❓ Problèmes courants

### Erreur : "Connection refused" sur port 9092
```bash
# Vérifier que Kafka est démarré
docker-compose ps

# Redémarrer si nécessaire
docker-compose restart kafka
```

### Erreur : Schema Registry inaccessible
```bash
# Vérifier
docker-compose logs schema-registry

# Redémarrer
docker-compose restart schema-registry
```

### Erreur : Topic n'existe pas
```bash
python utils/create_topics.py
```

### Consumer ne reçoit rien
```bash
# Vérifier le consumer group
docker exec tp5-kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --list

# Reset le consumer group si besoin
docker exec tp5-kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --group avro-consumer-group \
  --reset-offsets --to-earliest \
  --topic orders-avro \
  --execute
```

---

## 🎯 Critères d'évaluation

1. **Fonctionnalité** (40%) : Tous les scripts fonctionnent
2. **Robustesse** (20%) : Gestion correcte des erreurs
3. **Compréhension** (25%) : Qualité des réponses
4. **Documentation** (15%) : Captures d'écran et logs

---

Bon courage ! 🚀

Pour toute question : consultez le document PDF principal ou les commentaires dans le code.
