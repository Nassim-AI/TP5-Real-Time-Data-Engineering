#!/usr/bin/env python3
"""
Script pour tester la compatibilité des schémas Avro
"""

import requests
import json
import logging
from pathlib import Path

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

SCHEMA_REGISTRY_URL = 'http://localhost:8081'
SUBJECT = 'orders-avro-value'


def load_schema(schema_file):
    """Charge un schéma Avro depuis un fichier"""
    schema_path = Path(__file__).parent.parent / 'schemas' / schema_file
    with open(schema_path, 'r') as f:
        return json.load(f)


def register_schema(schema, subject=SUBJECT):
    """Enregistre un schéma dans le Schema Registry"""
    url = f'{SCHEMA_REGISTRY_URL}/subjects/{subject}/versions'
    payload = {
        "schema": json.dumps(schema)
    }
    
    try:
        response = requests.post(
            url,
            headers={'Content-Type': 'application/vnd.schemaregistry.v1+json'},
            data=json.dumps(payload)
        )
        
        if response.status_code == 200:
            schema_id = response.json()['id']
            logger.info(f"✓ Schéma enregistré avec ID: {schema_id}")
            return schema_id
        else:
            logger.error(f"✗ Erreur: {response.text}")
            return None
    except Exception as e:
        logger.error(f"✗ Exception: {e}")
        return None


def test_compatibility(schema, subject=SUBJECT):
    """Teste la compatibilité d'un schéma avec la dernière version"""
    url = f'{SCHEMA_REGISTRY_URL}/compatibility/subjects/{subject}/versions/latest'
    payload = {
        "schema": json.dumps(schema)
    }
    
    try:
        response = requests.post(
            url,
            headers={'Content-Type': 'application/vnd.schemaregistry.v1+json'},
            data=json.dumps(payload)
        )
        
        if response.status_code == 200:
            result = response.json()
            is_compatible = result.get('is_compatible', False)
            
            if is_compatible:
                logger.info("✓ Le schéma est COMPATIBLE avec la version existante")
            else:
                logger.warning("✗ Le schéma n'est PAS COMPATIBLE")
                if 'messages' in result:
                    for msg in result['messages']:
                        logger.warning(f"  - {msg}")
            
            return is_compatible
        else:
            logger.error(f"✗ Erreur de test: {response.text}")
            return False
    except Exception as e:
        logger.error(f"✗ Exception: {e}")
        return False


def get_compatibility_config(subject=SUBJECT):
    """Récupère la configuration de compatibilité"""
    url = f'{SCHEMA_REGISTRY_URL}/config/{subject}'
    
    try:
        response = requests.get(url)
        if response.status_code == 200:
            config = response.json()
            logger.info(f"Configuration de compatibilité: {config['compatibilityLevel']}")
            return config['compatibilityLevel']
        else:
            # Essayer la config globale
            response = requests.get(f'{SCHEMA_REGISTRY_URL}/config')
            if response.status_code == 200:
                config = response.json()
                logger.info(f"Configuration globale: {config['compatibilityLevel']}")
                return config['compatibilityLevel']
    except Exception as e:
        logger.error(f"Erreur lors de la récupération de la config: {e}")
    
    return None


def set_compatibility_config(compatibility_level, subject=SUBJECT):
    """Définit le niveau de compatibilité"""
    url = f'{SCHEMA_REGISTRY_URL}/config/{subject}'
    payload = {"compatibility": compatibility_level}
    
    try:
        response = requests.put(
            url,
            headers={'Content-Type': 'application/vnd.schemaregistry.v1+json'},
            data=json.dumps(payload)
        )
        
        if response.status_code == 200:
            logger.info(f"✓ Compatibilité définie à: {compatibility_level}")
            return True
        else:
            logger.error(f"✗ Erreur: {response.text}")
            return False
    except Exception as e:
        logger.error(f"✗ Exception: {e}")
        return False


def list_versions(subject=SUBJECT):
    """Liste toutes les versions d'un sujet"""
    url = f'{SCHEMA_REGISTRY_URL}/subjects/{subject}/versions'
    
    try:
        response = requests.get(url)
        if response.status_code == 200:
            versions = response.json()
            logger.info(f"Versions disponibles pour '{subject}': {versions}")
            return versions
        else:
            logger.warning(f"Aucune version trouvée pour '{subject}'")
            return []
    except Exception as e:
        logger.error(f"Erreur: {e}")
        return []


def main():
    """Test principal de compatibilité V1 → V2"""
    
    logger.info("=== Test de compatibilité des schémas Avro ===\n")
    
    # 1. Vérifier la connexion au Schema Registry
    try:
        response = requests.get(f'{SCHEMA_REGISTRY_URL}/subjects')
        if response.status_code != 200:
            logger.error("❌ Schema Registry non accessible!")
            logger.error("Vérifiez que le docker-compose est démarré: docker-compose up -d")
            return
        logger.info("✓ Schema Registry accessible\n")
    except Exception as e:
        logger.error(f"❌ Erreur de connexion: {e}")
        return
    
    # 2. Charger les schémas
    logger.info("--- Chargement des schémas ---")
    schema_v1 = load_schema('order_v1.avsc')
    schema_v2 = load_schema('order_v2.avsc')
    logger.info("✓ Schémas V1 et V2 chargés\n")
    
    # 3. Configurer la compatibilité
    logger.info("--- Configuration de la compatibilité ---")
    set_compatibility_config('BACKWARD', subject=SUBJECT)
    get_compatibility_config(subject=SUBJECT)
    print()
    
    # 4. Enregistrer V1 (si pas déjà fait)
    logger.info("--- Enregistrement du schéma V1 ---")
    versions = list_versions(subject=SUBJECT)
    if not versions:
        register_schema(schema_v1, subject=SUBJECT)
    else:
        logger.info(f"Le sujet '{SUBJECT}' existe déjà avec {len(versions)} version(s)")
    print()
    
    # 5. Tester la compatibilité de V2
    logger.info("--- Test de compatibilité V2 ---")
    is_compatible = test_compatibility(schema_v2, subject=SUBJECT)
    print()
    
    # 6. Enregistrer V2 si compatible
    if is_compatible:
        logger.info("--- Enregistrement du schéma V2 ---")
        response = input("Voulez-vous enregistrer le schéma V2 ? (oui/non): ")
        if response.lower() == 'oui':
            register_schema(schema_v2, subject=SUBJECT)
            logger.info("\n✓ Schéma V2 enregistré avec succès!")
            list_versions(subject=SUBJECT)
        else:
            logger.info("Enregistrement annulé")
    else:
        logger.warning("\n⚠️  Le schéma V2 n'est pas compatible - enregistrement non recommandé")
    
    print("\n=== Test terminé ===")


if __name__ == "__main__":
    main()
