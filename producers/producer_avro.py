#!/usr/bin/env python3
"""
Producteur Kafka - Messages Avro avec Schema Registry
Utilisé pour l'ÉTAPE 3 et ÉTAPE 4 du TP
"""

from confluent_kafka import avro
from confluent_kafka.avro import AvroProducer
import time
import random
import logging
from pathlib import Path

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class OrderAvroProducer:
    """Producteur de messages Avro avec Schema Registry"""
    
    def __init__(self, 
                 bootstrap_servers='localhost:9092',
                 schema_registry_url='http://localhost:8081',
                 topic='orders-avro',
                 schema_version='v1'):
        
        self.topic = topic
        self.counter = 1
        
        # Charger le schéma Avro
        schema_file = f'order_{schema_version}.avsc'
        schema_path = Path(__file__).parent.parent / 'schemas' / schema_file
        
        logger.info(f"Chargement du schéma: {schema_path}")
        self.value_schema = avro.load(str(schema_path))
        
        # Créer le producteur Avro
        self.producer = AvroProducer({
            'bootstrap.servers': bootstrap_servers,
            'schema.registry.url': schema_registry_url
        }, default_value_schema=self.value_schema)
        
        self.schema_version = schema_version
        logger.info(f"Producteur Avro initialisé (schéma {schema_version})")
    
    def delivery_report(self, err, msg):
        """Callback appelé après l'envoi d'un message"""
        if err is not None:
            logger.error(f'❌ Échec: {err}')
        else:
            logger.debug(f'✓ Livré: {msg.topic()} [{msg.partition()}] @ offset {msg.offset()}')
    
    def generate_order(self):
        """Génère une commande selon le schéma"""
        order = {
            "orderId": f"o{self.counter}",
            "userId": f"u{random.randint(1, 10)}",
            "amount": round(random.uniform(10, 500), 2),
            "eventTime": int(time.time() * 1000)
        }
        
        # Si schéma V2, ajouter le champ currency
        if self.schema_version == 'v2':
            # 80% avec currency, 20% avec null (pour tester compatibilité)
            if random.random() < 0.8:
                order["currency"] = random.choice(["EUR", "USD", "GBP", "CHF"])
            else:
                order["currency"] = None
        
        return order
    
    def send_message(self, order):
        """Envoie un message Avro"""
        try:
            self.producer.produce(
                topic=self.topic,
                value=order,
                callback=self.delivery_report
            )
            self.producer.poll(0)  # Trigger callbacks
            return True
        except Exception as e:
            logger.error(f"Erreur d'envoi: {e}")
            return False
    
    def run(self, num_messages=None, delay=1.0):
        """
        Lance la production de messages Avro
        
        Args:
            num_messages: Nombre de messages à produire (None = infini)
            delay: Délai entre chaque message en secondes
        """
        logger.info(f"Démarrage du producteur Avro sur topic '{self.topic}'")
        logger.info(f"Schéma: {self.schema_version}")
        logger.info("Appuyez sur Ctrl+C pour arrêter\n")
        
        try:
            sent_count = 0
            while num_messages is None or sent_count < num_messages:
                order = self.generate_order()
                
                if self.send_message(order):
                    # Affichage avec ou sans currency
                    if self.schema_version == 'v2':
                        currency_str = f", currency={order.get('currency', 'null')}"
                    else:
                        currency_str = ""
                    
                    logger.info(
                        f"Envoyé: orderId={order['orderId']}, "
                        f"userId={order['userId']}, "
                        f"amount={order['amount']}{currency_str}"
                    )
                    sent_count += 1
                
                self.counter += 1
                time.sleep(delay)
                
                # Flush tous les 10 messages
                if sent_count % 10 == 0:
                    self.producer.flush()
        
        except KeyboardInterrupt:
            logger.info("\n\nArrêt du producteur demandé")
        finally:
            logger.info(f"Flush des messages en attente...")
            self.producer.flush()
            logger.info(f"Total envoyé: {sent_count} messages")
            logger.info("Producteur fermé proprement")


def main():
    """Point d'entrée principal"""
    import argparse
    
    parser = argparse.ArgumentParser(description='Producteur Avro pour TP5')
    parser.add_argument('--topic', default='orders-avro', help='Topic Kafka')
    parser.add_argument('--server', default='localhost:9092', help='Kafka bootstrap server')
    parser.add_argument('--registry', default='http://localhost:8081', help='Schema Registry URL')
    parser.add_argument('--schema', choices=['v1', 'v2'], default='v1', help='Version du schéma')
    parser.add_argument('--delay', type=float, default=1.0, help='Délai entre messages (secondes)')
    parser.add_argument('--count', type=int, default=None, help='Nombre de messages (None = infini)')
    
    args = parser.parse_args()
    
    producer = OrderAvroProducer(
        bootstrap_servers=args.server,
        schema_registry_url=args.registry,
        topic=args.topic,
        schema_version=args.schema
    )
    
    producer.run(num_messages=args.count, delay=args.delay)


if __name__ == "__main__":
    main()
