#!/usr/bin/env python3
"""
Consommateur Kafka avec monitoring et observabilité
ÉTAPE 6 (bonus) du TP : Monitoring et observabilité
"""

import sys
import logging
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from consumers.consumer_with_validation import OrderConsumerWithValidation
from utils.metrics import StreamMetrics

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class MonitoredOrderConsumer(OrderConsumerWithValidation):
    """Consommateur avec monitoring temps réel"""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.metrics = StreamMetrics()
        logger.info("Monitoring activé (métriques toutes les 100 messages)")

    def run(self):
        """Lance le consommateur avec monitoring"""
        logger.info("\nDémarrage avec monitoring...")
        logger.info("Appuyez sur Ctrl+C pour arrêter\n")

        try:
            for message in self.consumer:
                self.metrics.total_processed += 1
                raw_value = message.value

                order, is_valid, error_type, error_msg = self.process_message(raw_value)

                if is_valid:
                    self.metrics.valid_count += 1
                    self.producer.send(self.valid_topic, value=order.to_dict())
                    logger.info(f"✓ VALID: {order}")
                else:
                    self.send_to_quarantine(raw_value, order, error_type, error_msg)

                    if error_type == "BUSINESS_RULE_VIOLATION":
                        self.metrics.invalid_business += 1
                        logger.warning(f"⚠ BUSINESS ERROR: {error_msg}")
                    else:
                        self.metrics.invalid_parse += 1
                        logger.warning(f"✗ PARSE ERROR: {error_msg}")

                # Log métriques toutes les 100 messages
                if self.metrics.total_processed % 100 == 0:
                    logger.info(f"\n📊 METRICS: {self.metrics}\n")

        except KeyboardInterrupt:
            logger.info("\n\nArrêt du traitement demandé")
        finally:
            logger.info(f"\n📊 MÉTRIQUES FINALES:")
            logger.info(f"   {self.metrics}")
            logger.info(f"   Détail: {self.metrics.to_dict()}")
            self.consumer.close()
            self.producer.close()
            logger.info("Consommateur fermé proprement")


def main():
    import argparse

    parser = argparse.ArgumentParser(description='Consommateur avec monitoring - TP5 Étape 6')
    parser.add_argument('--server', default='localhost:9092', help='Kafka bootstrap server')
    parser.add_argument('--input', default='orders-json', help='Topic d\'entrée')
    parser.add_argument('--valid', default='orders-valid', help='Topic pour messages valides')
    parser.add_argument('--invalid', default='invalid-orders', help='Topic pour messages invalides')
    parser.add_argument('--group', default='monitored-consumer-group', help='Consumer group ID')

    args = parser.parse_args()

    consumer = MonitoredOrderConsumer(
        bootstrap_servers=args.server,
        input_topic=args.input,
        valid_topic=args.valid,
        invalid_topic=args.invalid,
        group_id=args.group
    )

    consumer.run()


if __name__ == "__main__":
    main()
