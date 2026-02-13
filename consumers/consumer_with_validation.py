#!/usr/bin/env python3
"""
Consommateur Kafka JSON - Avec validation métier
ÉTAPE 2 du TP : Validation temps réel (règles métier)
"""

from kafka import KafkaConsumer, KafkaProducer
import json
import logging
import sys
from pathlib import Path
from datetime import datetime

# Ajouter le répertoire parent au PYTHONPATH
sys.path.insert(0, str(Path(__file__).parent.parent))

from models.order import Order
from models.validators import OrderParser, BusinessValidator

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class OrderConsumerWithValidation:
    """
    Consommateur JSON avec validation métier complète.
    Ajoute des règles business au-delà du parsing JSON.
    """
    
    def __init__(self,
                 bootstrap_servers='localhost:9092',
                 input_topic='orders-json',
                 valid_topic='orders-valid',
                 invalid_topic='invalid-orders',
                 group_id='validation-consumer-group'):
        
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
        
        # Parser et validateur
        self.parser = OrderParser()
        self.validator = BusinessValidator(
            max_amount=100000.0,
            max_time_future_seconds=60,
            max_time_past_days=7
        )
        
        logger.info(f"Consommateur avec validation métier initialisé:")
        logger.info(f"  Input: {input_topic}")
        logger.info(f"  Valid output: {valid_topic}")
        logger.info(f"  Invalid output: {invalid_topic}")
        logger.info(f"  Règles métier:")
        logger.info(f"    - Amount max: {self.validator.max_amount}")
        logger.info(f"    - Fenêtre temps passé: {self.validator.max_time_past.days} jours")
        logger.info(f"    - Fenêtre temps futur: {self.validator.max_time_future.seconds}s")
    
    def process_message(self, raw_value):
        """
        Traite un message avec parsing + validation métier.
        Retourne (order, is_valid, error_type, error_message)
        """
        try:
            # ÉTAPE 1: Parser le JSON
            data = json.loads(raw_value)
            order = self.parser.parse(data)
            
            if order is None:
                return None, False, "PARSE_ERROR", "Échec du parsing JSON"
            
            # ÉTAPE 2: Validation métier
            is_valid, error_msg = self.validator.validate(order)
            
            if not is_valid:
                return order, False, "BUSINESS_RULE_VIOLATION", error_msg
            
            # Message complètement valide
            return order, True, None, None
        
        except json.JSONDecodeError as e:
            return None, False, "JSON_ERROR", f"JSON invalide: {e}"
        except Exception as e:
            return None, False, "UNEXPECTED_ERROR", f"Erreur inattendue: {e}"
    
    def send_to_quarantine(self, raw_value, order, error_type, error_msg):
        """Envoie un message invalide en quarantaine avec contexte"""
        invalid_msg = {
            'raw_message': raw_value,
            'error_type': error_type,
            'error_message': error_msg,
            'timestamp': int(datetime.now().timestamp() * 1000),
            'source_topic': self.input_topic
        }
        
        # Si l'order a été parsé, l'inclure pour analyse
        if order:
            invalid_msg['parsed_order'] = order.to_dict()
        
        self.producer.send(self.invalid_topic, value=invalid_msg)
    
    def run(self):
        """Lance le consommateur en mode streaming"""
        logger.info("\nDémarrage du traitement avec validation métier...")
        logger.info("Appuyez sur Ctrl+C pour arrêter\n")
        
        parse_errors = 0
        business_errors = 0
        valid_count = 0
        
        try:
            for message in self.consumer:
                raw_value = message.value
                
                # Traiter le message
                order, is_valid, error_type, error_msg = self.process_message(raw_value)
                
                if is_valid:
                    # Message VALIDE → topic valid
                    self.producer.send(
                        self.valid_topic,
                        value=order.to_dict()
                    )
                    valid_count += 1
                    logger.info(f"✓ VALID: {order}")
                
                else:
                    # Message INVALIDE → quarantaine
                    self.send_to_quarantine(raw_value, order, error_type, error_msg)
                    
                    if error_type == "BUSINESS_RULE_VIOLATION":
                        business_errors += 1
                        logger.warning(f"⚠ BUSINESS ERROR: {error_msg}")
                        if order:
                            logger.warning(f"   Order: {order}")
                    else:
                        parse_errors += 1
                        logger.warning(f"✗ PARSE ERROR: {error_msg}")
                
                # Afficher stats tous les 50 messages
                total = valid_count + parse_errors + business_errors
                if total > 0 and total % 50 == 0:
                    self._print_stats(valid_count, parse_errors, business_errors)
        
        except KeyboardInterrupt:
            logger.info("\n\nArrêt du traitement demandé")
        finally:
            self._print_final_stats(valid_count, parse_errors, business_errors)
            self.consumer.close()
            self.producer.close()
            logger.info("Consommateur fermé proprement")
    
    def _print_stats(self, valid, parse_err, business_err):
        """Affiche les statistiques intermédiaires"""
        total = valid + parse_err + business_err
        logger.info(f"\n{'='*60}")
        logger.info(f"📊 STATISTIQUES (total: {total} messages)")
        logger.info(f"   ✓ Valides:           {valid:5d} ({valid/total*100:5.1f}%)")
        logger.info(f"   ✗ Erreurs parsing:   {parse_err:5d} ({parse_err/total*100:5.1f}%)")
        logger.info(f"   ⚠ Erreurs métier:    {business_err:5d} ({business_err/total*100:5.1f}%)")
        logger.info(f"{'='*60}\n")
    
    def _print_final_stats(self, valid, parse_err, business_err):
        """Affiche les statistiques finales"""
        total = valid + parse_err + business_err
        logger.info(f"\n{'='*60}")
        logger.info(f"📊 STATISTIQUES FINALES")
        logger.info(f"{'='*60}")
        logger.info(f"Total traité:        {total:5d}")
        logger.info(f"  ✓ Valides:         {valid:5d} ({valid/total*100:5.1f}%)")
        logger.info(f"  ✗ Parse errors:    {parse_err:5d} ({parse_err/total*100:5.1f}%)")
        logger.info(f"  ⚠ Business errors: {business_err:5d} ({business_err/total*100:5.1f}%)")
        logger.info(f"{'='*60}")
        
        # Détails des erreurs business
        if business_err > 0:
            logger.info(f"\n⚠️  {business_err} violations de règles métier détectées")
            logger.info("   Consultez le topic 'invalid-orders' pour les détails")


def main():
    """Point d'entrée principal"""
    import argparse
    
    parser = argparse.ArgumentParser(description='Consommateur avec validation métier - TP5 Étape 2')
    parser.add_argument('--server', default='localhost:9092', help='Kafka bootstrap server')
    parser.add_argument('--input', default='orders-json', help='Topic d\'entrée')
    parser.add_argument('--valid', default='orders-valid', help='Topic pour messages valides')
    parser.add_argument('--invalid', default='invalid-orders', help='Topic pour messages invalides')
    parser.add_argument('--group', default='validation-consumer-group', help='Consumer group ID')
    
    args = parser.parse_args()
    
    consumer = OrderConsumerWithValidation(
        bootstrap_servers=args.server,
        input_topic=args.input,
        valid_topic=args.valid,
        invalid_topic=args.invalid,
        group_id=args.group
    )
    
    consumer.run()


if __name__ == "__main__":
    main()
