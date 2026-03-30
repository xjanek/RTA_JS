from kafka import KafkaConsumer
from collections import Counter, defaultdict
import json

consumer = KafkaConsumer(
    'transactions',
    bootstrap_servers='broker:9092',
    auto_offset_reset='earliest',
    group_id='count-group',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

store_counts = Counter()
total_amount = defaultdict(float)
msg_count = 0


for message in consumer:
    data = message.value
    store = data.get('store', 'Nieznane')
    amount = data.get('amount', 0.0)

    store_counts[store] += 1
    
    total_amount[store] += amount
    
    msg_count += 1

    if msg_count % 10 == 0:
        print(f"{'Lokalizacja':<15} | {'Liczba transakcji':<18} | {'Suma kwot (PLN)':<15}")
        print("-" * 54)
        
        for s in sorted(store_counts.keys()):
            print(f"{s:<15} | {store_counts[s]:<18} | {total_amount[s]:<15.2f}")
        
        print("-" * 54)
