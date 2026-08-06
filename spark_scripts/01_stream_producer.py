import time
import json
import csv
from kafka import KafkaProducer

def json_serializer(data):
    """Serializes Python dictionaries into UTF-8 JSON bytes for Kafka."""
    return json.dumps(data).encode('utf-8')

def start_order_simulation():
    print("🚀 Initializing Kafka Order Producer...")
    
    # Connect to Kafka container inside Docker network
    producer = KafkaProducer(
        bootstrap_servers=['kafka:29092'],
        value_serializer=json_serializer
    )
    
    csv_file_path = "/home/jovyan/data/olist_orders_dataset.csv"
    topic_name = "orders_stream"
    
    print(f"📡 Streaming orders from {csv_file_path} to Kafka topic '{topic_name}'...")
    
    count = 0
    with open(csv_file_path, mode="r", encoding="utf-8") as file:
        reader = csv.DictReader(file)
        
        for row in reader:
            # Publish row as JSON to Kafka topic
            producer.send(topic_name, value=row)
            count += 1
            
            if count % 10 == 0:
                print(f"Sent {count} streaming records to Kafka...")
                producer.flush()
                
            # Simulate real-time delay (e.g., 1 record every 0.2 seconds)
            time.sleep(0.2)

    producer.flush()
    print(f"🎉 Completed streaming {count} order records!")

if __name__ == "__main__":
    start_order_simulation()