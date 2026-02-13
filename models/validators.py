"""
Validateurs métier pour les commandes
"""

from datetime import datetime, timedelta
from typing import Tuple, Optional
import logging

from models.order import Order

logger = logging.getLogger(__name__)


class OrderParser:
    """Parser robuste pour les événements Order en JSON"""
    
    def __init__(self):
        self.valid_count = 0
        self.invalid_count = 0
    
    def parse(self, data: dict) -> Optional[Order]:
        """
        Parse un dictionnaire JSON en objet Order.
        Retourne None si le message est invalide.
        """
        try:
            # Validation des champs obligatoires
            order_id = data.get('orderId')
            user_id = data.get('userId')
            amount = data.get('amount')
            event_time = data.get('eventTime')
            
            # Vérifications
            if not order_id or not isinstance(order_id, str):
                raise ValueError("orderId manquant ou invalide")
            
            if not user_id or not isinstance(user_id, str):
                raise ValueError("userId manquant ou invalide")
            
            if amount is None:
                raise ValueError("amount manquant")
            
            # Conversion amount en float
            try:
                amount = float(amount)
            except (ValueError, TypeError):
                raise ValueError(f"amount invalide: {amount}")
            
            if amount <= 0:
                raise ValueError(f"amount doit être > 0: {amount}")
            
            # Conversion eventTime
            if event_time is None:
                raise ValueError("eventTime manquant")
            
            # Si eventTime est une string ISO, on la convertit
            if isinstance(event_time, str):
                dt = datetime.fromisoformat(event_time.replace('Z', '+00:00'))
                event_time = int(dt.timestamp() * 1000)
            else:
                event_time = int(event_time)
            
            # Champ optionnel
            currency = data.get('currency')
            
            self.valid_count += 1
            return Order(order_id, user_id, amount, event_time, currency)
            
        except (ValueError, TypeError) as e:
            self.invalid_count += 1
            logger.warning(f"Événement invalide: {e}")
            return None
    
    def get_stats(self):
        """Retourne les statistiques de parsing"""
        total = self.valid_count + self.invalid_count
        if total == 0:
            return "Aucun message traité"
        return f"Valid: {self.valid_count} ({self.valid_count/total*100:.1f}%), Invalid: {self.invalid_count} ({self.invalid_count/total*100:.1f}%)"


class BusinessValidator:
    """Validateur de règles métier"""
    
    def __init__(self, 
                 max_amount=100000.0,
                 max_time_future_seconds=60,
                 max_time_past_days=7):
        self.max_amount = max_amount
        self.max_time_future = timedelta(seconds=max_time_future_seconds)
        self.max_time_past = timedelta(days=max_time_past_days)
        self.seen_orders = {}  # Cache pour détection doublons
        self.business_invalid_count = 0
    
    def validate(self, order: Order) -> Tuple[bool, Optional[str]]:
        """
        Valide un Order selon les règles métier.
        Retourne (is_valid, error_message)
        """
        now = datetime.now()
        order_time = datetime.fromtimestamp(order.event_time / 1000)
        
        # Règle 1: amount dans les bornes acceptables
        if order.amount <= 0:
            self.business_invalid_count += 1
            return False, f"Amount négatif ou nul: {order.amount}"
        
        if order.amount > self.max_amount:
            self.business_invalid_count += 1
            return False, f"Amount trop élevé: {order.amount} > {self.max_amount}"
        
        # Règle 2: eventTime cohérent
        if order_time > now + self.max_time_future:
            self.business_invalid_count += 1
            return False, f"eventTime dans le futur: {order_time}"
        
        if order_time < now - self.max_time_past:
            self.business_invalid_count += 1
            return False, f"eventTime trop ancien: {order_time}"
        
        # Règle 3: userId format valide
        if not order.user_id or len(order.user_id) < 2:
            self.business_invalid_count += 1
            return False, f"userId invalide: {order.user_id}"
        
        # Règle 4: Détection doublons (simplifiée)
        if order.order_id in self.seen_orders:
            last_seen = self.seen_orders[order.order_id]
            if (now.timestamp() - last_seen) < 10:  # 10 secondes
                self.business_invalid_count += 1
                return False, f"Doublon détecté pour orderId: {order.order_id}"
        
        self.seen_orders[order.order_id] = now.timestamp()
        
        # Nettoyage périodique du cache
        if len(self.seen_orders) > 10000:
            self._cleanup_cache(now)
        
        return True, None
    
    def _cleanup_cache(self, now):
        """Nettoie les anciennes entrées du cache"""
        cutoff = now.timestamp() - 60  # Garder 1 minute
        self.seen_orders = {
            k: v for k, v in self.seen_orders.items() 
            if v > cutoff
        }
        logger.info(f"Cache nettoyé, {len(self.seen_orders)} entrées restantes")
