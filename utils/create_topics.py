#!/usr/bin/env python3
"""
Script pour créer les topics Kafka nécessaires au TP5
"""

from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError
import logging

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


def create_topics():
    """Crée tous les topics nécessaires pour le TP"""
    
    # Configuration
    admin_client = KafkaAdminClient(
        bootstrap_servers="localhost:9092",
        client_id='tp5-topic-creator'
    )
    
    # Définition des topics
    topics = [
        NewTopic(
            name="orders-json",
            num_partitions=3,
            replication_factor=1
        ),
        NewTopic(
            name="orders-avro",
            num_partitions=3,
            replication_factor=1
        ),
        NewTopic(
            name="orders-valid",
            num_partitions=3,
            replication_factor=1
        ),
        NewTopic(
            name="invalid-orders",
            num_partitions=1,
            replication_factor=1
        ),
    ]
    
    # Création des topics
    try:
        result = admin_client.create_topics(new_topics=topics, validate_only=False)
        
        for topic, future in result.items():
            try:
                future.result()  # Attendre la création
                logger.info(f"✓ Topic '{topic}' créé avec succès")
            except TopicAlreadyExistsError:
                logger.warning(f"⚠ Topic '{topic}' existe déjà")
            except Exception as e:
                logger.error(f"✗ Erreur lors de la création de '{topic}': {e}")
        
        logger.info("\n=== Résumé des topics ===")
        list_topics(admin_client)
        
    except Exception as e:
        logger.error(f"Erreur générale: {e}")
    finally:
        admin_client.close()


def list_topics(admin_client):
    """Liste tous les topics existants"""
    metadata = admin_client.list_topics()
    logger.info(f"Nombre total de topics: {len(metadata)}")
    for topic in sorted(metadata):
        if not topic.startswith('_'):  # Ignorer les topics internes
            logger.info(f"  - {topic}")


def delete_topics():
    """Supprime tous les topics du TP (utile pour reset)"""
    admin_client = KafkaAdminClient(
        bootstrap_servers="localhost:9092",
        client_id='tp5-topic-deleter'
    )
    
    topics_to_delete = [
        "orders-json",
        "orders-avro",
        "orders-valid",
        "invalid-orders"
    ]
    
    try:
        admin_client.delete_topics(topics_to_delete)
        logger.info("✓ Topics supprimés avec succès")
    except Exception as e:
        logger.error(f"Erreur lors de la suppression: {e}")
    finally:
        admin_client.close()


if __name__ == "__main__":
    import sys
    
    if len(sys.argv) > 1 and sys.argv[1] == "delete":
        logger.warning("⚠️  SUPPRESSION DES TOPICS ⚠️")
        response = input("Êtes-vous sûr ? (oui/non): ")
        if response.lower() == "oui":
            delete_topics()
        else:
            logger.info("Annulé")
    else:
        logger.info("=== Création des topics Kafka ===")
        create_topics()
        logger.info("\n✅ Terminé !")
