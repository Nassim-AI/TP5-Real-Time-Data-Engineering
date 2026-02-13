#!/usr/bin/env python3
"""
Consommateur Kafka Avro - Avec Schema Registry
ÉTAPE 3-4 du TP : Consommation Avro avec gestion de l'évolution de schéma
"""

from confluent_kafka import avro
from confluent_kafka.avro import AvroConsumer
import logging
import time

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class OrderAvroConsumer:
    """
    Consommateur Avro avec Schema Registry.
    Supporte l'évolution de schéma (V1 et V2).
    """
    
    def __init__(self,
                 bootstrap_servers='localhost:9092',
                 schema_registry_url='http://localhost:8081',
                 topic='orders-avro',
                 group_id='avro-consumer-group'):
        
        # Configuration du consommateur Avro
        self.consumer = AvroConsumer({
            'bootstrap.servers': bootstrap_servers,
            'group.id': group_id,
            'schema.registry.url': schema_registry_url,
            'auto.offset.reset': 'earliest'
        })
        
        self.consumer.subscribe([topic])
        self.topic = topic
        
        self.message_count = 0
        self.v1_count = 0  # Messages sans currency
        self.v2_count = 0  # Messages avec currency
        
        logger.info(f"Consommateur Avro initialisé:")
        logger.info(f"  Topic: {topic}")
        logger.info(f"  Schema Registry: {schema_registry_url}")
        logger.info(f"  Group ID: {group_id}")
    
    def process_order(self, order):
        """
        Traite une commande Avro désérialisée.
        Le schéma est automatiquement géré par le Schema Registry.
        """
        self.message_count += 1
        
        # Vérifier si c'est un message V1 ou V2
        has_currency = 'currency' in order and order['currency'] is not None
        
        if has_currency:
            self.v2_count += 1
            version = "V2"
            currency_info = f", currency={order['currency']}"
        else:
            self.v1_count += 1
            version = "V1"
            currency_info = ""
        
        # Afficher le message
        logger.info(
            f"[{version}] Reçu: orderId={order['orderId']}, "
            f"userId={order['userId']}, "
            f"amount={order['amount']}{currency_info}"
        )
        
        return order
    
    def run(self, timeout=1.0):
        """
        Lance le consommateur en mode streaming.
        
        Args:
            timeout: Timeout de polling en secondes
        """
        logger.info("\nDémarrage de la consommation Avro...")
        logger.info("Le consommateur supportera automatiquement V1 et V2")
        logger.info("Appuyez sur Ctrl+C pour arrêter\n")
        
        try:
            while True:
                msg = self.consumer.poll(timeout)
                
                if msg is None:
                    continue
                
                if msg.error():
                    logger.error(f"Erreur consumer: {msg.error()}")
                    continue
                
                # Le message est automatiquement désérialisé par Avro
                # La compatibilité de schéma est gérée par le Schema Registry
                order = msg.value()
                
                if order:
                    self.process_order(order)
                
                # Stats tous les 50 messages
                if self.message_count > 0 and self.message_count % 50 == 0:
                    self._print_stats()
        
        except KeyboardInterrupt:
            logger.info("\n\nArrêt du traitement demandé")
        finally:
            self._print_final_stats()
            self.consumer.close()
            logger.info("Consommateur fermé proprement")
    
    def _print_stats(self):
        """Affiche les statistiques intermédiaires"""
        logger.info(f"\n{'='*60}")
        logger.info(f"📊 STATISTIQUES (total: {self.message_count} messages)")
        logger.info(f"   V1 (sans currency):  {self.v1_count:5d} ({self.v1_count/self.message_count*100:5.1f}%)")
        logger.info(f"   V2 (avec currency):  {self.v2_count:5d} ({self.v2_count/self.message_count*100:5.1f}%)")
        logger.info(f"{'='*60}\n")
    
    def _print_final_stats(self):
        """Affiche les statistiques finales"""
        logger.info(f"\n{'='*60}")
        logger.info(f"📊 STATISTIQUES FINALES")
        logger.info(f"{'='*60}")
        logger.info(f"Total messages:      {self.message_count:5d}")
        
        if self.message_count > 0:
            logger.info(f"  V1 (sans currency): {self.v1_count:5d} ({self.v1_count/self.message_count*100:5.1f}%)")
            logger.info(f"  V2 (avec currency): {self.v2_count:5d} ({self.v2_count/self.message_count*100:5.1f}%)")
        
        logger.info(f"{'='*60}")
        
        # Message sur la compatibilité
        if self.v1_count > 0 and self.v2_count > 0:
            logger.info("\n✅ Succès: Le consommateur a traité des messages V1 et V2")
            logger.info("   La compatibilité BACKWARD fonctionne correctement!")


def test_compatibility_scenarios():
    """
    Fonction pour tester manuellement les scénarios de compatibilité.
    À utiliser avec les producteurs V1 et V2 en parallèle.
    """
    logger.info("\n" + "="*60)
    logger.info("TEST DE COMPATIBILITÉ")
    logger.info("="*60)
    logger.info("\nScénarios à tester:")
    logger.info("1. Producteur V1 → Consommateur V1 (baseline)")
    logger.info("2. Producteur V2 → Consommateur V1 (BACKWARD compat)")
    logger.info("3. Producteur V1 → Consommateur V2 (champ null)")
    logger.info("4. Producteur V2 → Consommateur V2 (full featured)")
    logger.info("\nLancez les producteurs appropriés et observez les logs!")
    logger.info("="*60 + "\n")


def main():
    """Point d'entrée principal"""
    import argparse
    
    parser = argparse.ArgumentParser(description='Consommateur Avro - TP5 Étape 3-4')
    parser.add_argument('--server', default='localhost:9092', help='Kafka bootstrap server')
    parser.add_argument('--registry', default='http://localhost:8081', help='Schema Registry URL')
    parser.add_argument('--topic', default='orders-avro', help='Topic Kafka')
    parser.add_argument('--group', default='avro-consumer-group', help='Consumer group ID')
    parser.add_argument('--test', action='store_true', help='Afficher les scénarios de test')
    
    args = parser.parse_args()
    
    if args.test:
        test_compatibility_scenarios()
    
    consumer = OrderAvroConsumer(
        bootstrap_servers=args.server,
        schema_registry_url=args.registry,
        topic=args.topic,
        group_id=args.group
    )
    
    consumer.run()


if __name__ == "__main__":
    main()
