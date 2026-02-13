#!/usr/bin/env python3
"""
Métriques de monitoring pour le pipeline streaming - TP5 Étape 6
"""

import time
from dataclasses import dataclass, field
from typing import Dict


@dataclass
class StreamMetrics:
    """Métriques de traitement streaming"""

    total_processed: int = 0
    valid_count: int = 0
    invalid_parse: int = 0
    invalid_business: int = 0
    start_time: float = None

    def __post_init__(self):
        if self.start_time is None:
            self.start_time = time.time()

    def get_throughput(self) -> float:
        """Messages par seconde"""
        elapsed = time.time() - self.start_time
        if elapsed == 0:
            return 0
        return self.total_processed / elapsed

    def get_error_rate(self) -> float:
        """Taux d'erreur en pourcentage"""
        if self.total_processed == 0:
            return 0
        errors = self.invalid_parse + self.invalid_business
        return (errors / self.total_processed) * 100

    def to_dict(self) -> Dict:
        return {
            'total_processed': self.total_processed,
            'valid_count': self.valid_count,
            'invalid_parse': self.invalid_parse,
            'invalid_business': self.invalid_business,
            'throughput_msg_per_sec': round(self.get_throughput(), 2),
            'error_rate_percent': round(self.get_error_rate(), 2),
            'uptime_seconds': round(time.time() - self.start_time, 2)
        }

    def __str__(self):
        d = self.to_dict()
        return (
            f"total={d['total_processed']} | "
            f"valid={d['valid_count']} | "
            f"parse_err={d['invalid_parse']} | "
            f"business_err={d['invalid_business']} | "
            f"throughput={d['throughput_msg_per_sec']} msg/s | "
            f"error_rate={d['error_rate_percent']}% | "
            f"uptime={d['uptime_seconds']}s"
        )
