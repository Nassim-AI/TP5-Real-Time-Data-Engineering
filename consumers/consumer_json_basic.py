#!/usr/bin/env python3
"""
Consommateur Kafka JSON - Version basique avec parsing robuste
ÉTAPE 1 du TP : Ingestion JSON et parsing robuste
"""

from kafka import KafkaConsumer, KafkaProducer
import json
import logging
import sys
from pathlib import Path

# Ajouter le répertoire parent au PYTHONPATH
sys.path.insert(0, str(Path(__file__).parent.parent))

from models.order import Order
from models.validators import OrderParser
from datetime import datetime

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class OrderJsonConsumer:
    """
    Consommateur JSON basique avec parsing robuste.
    Envoie les messages valides et invalides vers des topics séparés.
    """
    
    def __init__(self,
                 bootstrap_servers='localhost:9092',
                 input_topic='orders-json',
                 valid_topic='orders-valid',
                 invalid_topic='invalid-orders',
                 group_id='json-consumer-group'):
        
        # Consumer Kafka
        self.consumer = KafkaConsumer(
            input_topic,
            bootstrap_servers=bootstrap_servers,
            auto_offset_reset='earliest',
            enable_auto_commit=True,
            group_id=group_id,
            value_deserializer=lambda x: x.decode('utf-8')
        )
        
        # Producer pour les outputs
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        
        self.input_topic = input_topic
        self.valid_topic = valid_topic
        self.invalid_topic = invalid_topic
        
        # Parser
        self.parser = OrderParser()
        
        logger.info(f"Consommateur initialisé:")
        logger.info(f"  Input: {input_topic}")
        logger.info(f"  Valid output: {valid_topic}")
        logger.info(f"  Invalid output: {invalid_topic}")
    
    def process_message(self, raw_value):
        """
        Traite un message JSON.
        Retourne (order, is_valid, error_message)
        """
        try:
            # Parser le JSON
            data = json.loads(raw_value)
            
            # Valider et créer l'objet Order
            order = self.parser.parse(data)
            
            if order is not None:
                return order, True, None
            else:
                return None, False, "Parsing failed"
        
        except json.JSONDecodeError as e:
            return None, False, f"JSON invalide: {e}"
        except Exception as e:
            return None, False, f"Erreur inattendue: {e}"
    
    def run(self):
        """Lance le consommateur en mode streaming"""
        logger.info("Démarrage du traitement streaming...")
        logger.info("Appuyez sur Ctrl+C pour arrêter\n")
        
        try:
            for message in self.consumer:
                raw_value = message.value
                
                # Traiter le message
                order, is_valid, error = self.process_message(raw_value)
                
                if is_valid and order:
                    # Message VALIDE → topic valid
                    self.producer.send(
                        self.valid_topic,
                        value=order.to_dict()
                    )
                    logger.info(f"✓ VALID: {order}")
                
                else:
                    # Message INVALIDE → topic quarantaine
                    invalid_msg = {
                        'raw_message': raw_value,
                        'error': error,
                        'timestamp': int(datetime.now().timestamp() * 1000),
                        'source_topic': self.input_topic
                    }
                    self.producer.send(
                        self.invalid_topic,
                        value=invalid_msg
                    )
                    logger.warning(f"✗ INVALID: {error} - {raw_value[:100]}")
                
                # Afficher stats tous les 100 messages
                total = self.parser.valid_count + self.parser.invalid_count
                if total > 0 and total % 100 == 0:
                    logger.info(f"\n📊 STATS: {self.parser.get_stats()}\n")
        
        except KeyboardInterrupt:
            logger.info("\n\nArrêt du traitement demandé")
        finally:
            logger.info(f"\n📊 Statistiques finales:")
            logger.info(f"   {self.parser.get_stats()}")
            self.consumer.close()
            self.producer.close()
            logger.info("Consommateur fermé proprement")


def main():
    """Point d'entrée principal"""
    import argparse
    
    parser = argparse.ArgumentParser(description='Consommateur JSON basique - TP5 Étape 1')
    parser.add_argument('--server', default='localhost:9092', help='Kafka bootstrap server')
    parser.add_argument('--input', default='orders-json', help='Topic d\'entrée')
    parser.add_argument('--valid', default='orders-valid', help='Topic pour messages valides')
    parser.add_argument('--invalid', default='invalid-orders', help='Topic pour messages invalides')
    parser.add_argument('--group', default='json-consumer-group', help='Consumer group ID')
    
    args = parser.parse_args()
    
    consumer = OrderJsonConsumer(
        bootstrap_servers=args.server,
        input_topic=args.input,
        valid_topic=args.valid,
        invalid_topic=args.invalid,
        group_id=args.group
    )
    
    consumer.run()


if __name__ == "__main__":
    main()
