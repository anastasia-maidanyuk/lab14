from kafka import KafkaProducer
import json
import requests
import time

def collect_and_send_data():
    """
    Збирає дані про запуски SpaceX з API та надсилає їх у Kafka
    """
    producer = KafkaProducer(
        bootstrap_servers='kafka:9092',
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    
    # SpaceX API endpoint для всіх запусків
    url = 'https://api.spacexdata.com/v4/launches'
    
    try:
        print("Отримання даних з SpaceX API...")
        response = requests.get(url)
        response.raise_for_status()
        
        launches = response.json()
        print(f"Отримано {len(launches)} запусків")
        
        sent_count = 0
        for launch in launches:
            # Надсилаємо кожен запуск у Kafka
            producer.send('spacex-launches-topic', value=launch)
            sent_count += 1
            
            if sent_count % 10 == 0:
                print(f"Надіслано {sent_count} записів...")
        
        producer.flush()
        print(f"Всього надіслано {sent_count} записів у Kafka topic 'spacex-launches-topic'")
        
    except Exception as e:
        print(f"Помилка при отриманні даних: {e}")
        raise
    finally:
        producer.close()

if __name__ == "__main__":
    collect_and_send_data()