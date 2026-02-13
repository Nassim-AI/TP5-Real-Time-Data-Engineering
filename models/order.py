"""
Modèles de données pour le TP5
"""

from dataclasses import dataclass
from typing import Optional
from datetime import datetime


@dataclass
class Order:
    """Classe représentant une commande e-commerce validée"""
    
    order_id: str
    user_id: str
    amount: float
    event_time: int  # timestamp en millisecondes
    currency: Optional[str] = None
    
    def to_dict(self):
        """Convertit l'objet Order en dictionnaire"""
        return {
            'orderId': self.order_id,
            'userId': self.user_id,
            'amount': self.amount,
            'eventTime': self.event_time,
            'currency': self.currency
        }
    
    @classmethod
    def from_dict(cls, data: dict):
        """Crée un objet Order depuis un dictionnaire"""
        return cls(
            order_id=data.get('orderId'),
            user_id=data.get('userId'),
            amount=data.get('amount'),
            event_time=data.get('eventTime'),
            currency=data.get('currency')
        )
    
    def __str__(self):
        return f"Order(id={self.order_id}, user={self.user_id}, amount={self.amount}, currency={self.currency})"
