#!/usr/bin/env python3
"""
Producteur Kafka - Messages JSON avec variété (valides et invalides)
Utilisé pour l'ÉTAPE 1 et ÉTAPE 2 du TP
"""

from kafka import KafkaProducer
import json
import time
import random
from datetime import datetime, timedelta
import logging

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class OrderJsonProducer:
    """Producteur de messages JSON variés pour tester la robustesse du pipeline"""
    
    def __init__(self, bootstrap_servers='localhost:9092', topic='orders-json'):
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            acks='all',
            retries=3
        )
        self.topic = topic
        self.counter = 1
        
        # Templates de messages VALIDES
        self.valid_templates = [
            lambda: {
                "orderId": f"o{self.counter}",
                "userId": f"u{random.randint(1, 10)}",
                "amount": round(random.uniform(10, 500), 2),
                "eventTime": datetime.now().isoformat() + "Z"
            },
            lambda: {
                "orderId": f"o{self.counter}",
                "userId": f"u{random.randint(1, 10)}",
                "amount": round(random.uniform(10, 500), 2),
                "eventTime": datetime.now().isoformat() + "Z",
                "currency": random.choice(["EUR", "USD", "GBP"])
            },
        ]
        
        # Templates de messages INVALIDES (pour tester la gestion d'erreurs)
        self.invalid_templates = [
            # amount manquant
            lambda: {
                "orderId": f"o{self.counter}",
                "userId": f"u{random.randint(1, 10)}",
                "eventTime": datetime.now().isoformat() + "Z"
            },
            # amount de mauvais type (string au lieu de float)
            lambda: {
                "orderId": f"o{self.counter}",
                "userId": f"u{random.randint(1, 10)}",
                "amount": "invalid_amount",
                "eventTime": datetime.now().isoformat() + "Z"
            },
            # eventTime manquant
            lambda: {
                "orderId": f"o{self.counter}",
                "userId": f"u{random.randint(1, 10)}",
                "amount": round(random.uniform(10, 500), 2)
            },
            # userId vide
            lambda: {
                "orderId": f"o{self.counter}",
                "userId": "",
                "amount": round(random.uniform(10, 500), 2),
                "eventTime": datetime.now().isoformat() + "Z"
            },
            # amount négatif (violation règle métier)
            lambda: {
                "orderId": f"o{self.counter}",
                "userId": f"u{random.randint(1, 10)}",
                "amount": -10.00,
                "eventTime": datetime.now().isoformat() + "Z"
            },
            # amount trop élevé (violation règle métier)
            lambda: {
                "orderId": f"o{self.counter}",
                "userId": f"u{random.randint(1, 10)}",
                "amount": 150000.00,
                "eventTime": datetime.now().isoformat() + "Z"
            },
            # eventTime dans le futur aberrant
            lambda: {
                "orderId": f"o{self.counter}",
                "userId": f"u{random.randint(1, 10)}",
                "amount": round(random.uniform(10, 500), 2),
                "eventTime": (datetime.now() + timedelta(days=365)).isoformat() + "Z"
            },
        ]
    
    def generate_message(self, force_invalid=False):
        """Génère un message (70% valide, 30% invalide par défaut)"""
        if force_invalid or random.random() > 0.7:
            # Message invalide
            template = random.choice(self.invalid_templates)
            msg_type = "INVALID"
        else:
            # Message valide
            template = random.choice(self.valid_templates)
            msg_type = "VALID"
        
        message = template()
        return message, msg_type
    
    def send_message(self, message):
        """Envoie un message sur Kafka"""
        try:
            future = self.producer.send(self.topic, value=message)
            future.get(timeout=10)  # Attendre la confirmation
            return True
        except Exception as e:
            logger.error(f"Erreur d'envoi: {e}")
            return False
    
    def run(self, num_messages=None, delay=0.5):
        """
        Lance la production de messages
        
        Args:
            num_messages: Nombre de messages à produire (None = infini)
            delay: Délai entre chaque message en secondes
        """
        logger.info(f"Démarrage du producteur JSON sur topic '{self.topic}'")
        logger.info("Appuyez sur Ctrl+C pour arrêter\n")
        
        try:
            sent_count = 0
            while num_messages is None or sent_count < num_messages:
                message, msg_type = self.generate_message()
                
                if self.send_message(message):
                    logger.info(f"[{msg_type}] Envoyé: {json.dumps(message)[:100]}")
                    sent_count += 1
                
                self.counter += 1
                time.sleep(delay)
        
        except KeyboardInterrupt:
            logger.info("\n\nArrêt du producteur demandé")
        finally:
            logger.info(f"Total envoyé: {sent_count} messages")
            self.producer.close()
            logger.info("Producteur fermé proprement")


def main():
    """Point d'entrée principal"""
    import argparse
    
    parser = argparse.ArgumentParser(description='Producteur JSON pour TP5')
    parser.add_argument('--topic', default='orders-json', help='Topic Kafka')
    parser.add_argument('--server', default='localhost:9092', help='Kafka bootstrap server')
    parser.add_argument('--delay', type=float, default=0.5, help='Délai entre messages (secondes)')
    parser.add_argument('--count', type=int, default=None, help='Nombre de messages (None = infini)')
    
    args = parser.parse_args()
    
    producer = OrderJsonProducer(
        bootstrap_servers=args.server,
        topic=args.topic
    )
    
    producer.run(num_messages=args.count, delay=args.delay)


if __name__ == "__main__":
    main()
