from kafka import KafkaConsumer, KafkaProducer
import json
from datetime import datetime

def score_transaction(tx):
    score = 0
    rules = []
    
    amount = tx.get('amount', 0.0)
    category = tx.get('category', '')
    timestamp_str = tx.get('timestamp', '')
    
    if amount > 3000:
        score += 3
        rules.append('R1')
        
    if category == 'elektronika' and amount > 1500:
        score += 2
        rules.append('R2')
        
    if timestamp_str:
        tx_time = datetime.fromisoformat(timestamp_str)
        if tx_time.hour < 6:
            score += 2
            rules.append('R3')

    return score, rules

consumer = KafkaConsumer('transactions', bootstrap_servers='broker:9092',
    auto_offset_reset='earliest', group_id='scoring-group',
    value_deserializer=lambda x: json.loads(x.decode('utf-8')))

alert_producer = KafkaProducer(bootstrap_servers='broker:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8'))

for message in consumer:
    tx = message.value
    
    score, triggered_rules = score_transaction(tx)
    
    if score >= 3:
        alert_payload = tx.copy()
        alert_payload['fraud_score'] = score
        alert_payload['triggered_rules'] = triggered_rules
        
        alert_producer.send('alerts', value=alert_payload)
        
        print(f"[ALERT] ID: {tx.get('tx_id')} | Sklep: {tx.get('store')} | Kwota: {tx.get('amount')} PLN | Score: {score} | Reguły: {triggered_rules}")
        
