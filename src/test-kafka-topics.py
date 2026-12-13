import json

from kafka import KafkaConsumer

consumer = KafkaConsumer(
    'ride_telemetry',
    bootstrap_servers='localhost:9092',
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    group_id='ride_telemetry_consumer_group',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

def main():
    """
    Main function to consume and print messages from the Kafka topic.
    """
    for message in consumer:
        print(f"Received message: {message.value}")
    consumer.close()
    
if __name__ == "__main__":
    main()