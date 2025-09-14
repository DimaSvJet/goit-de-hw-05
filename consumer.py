from kafka import KafkaConsumer, KafkaProducer
from configs import kafka_config
import json

# Створення Kafka Consumer
consumer = KafkaConsumer(
    bootstrap_servers=kafka_config['bootstrap_servers'],
    security_protocol=kafka_config['security_protocol'],
    sasl_mechanism=kafka_config['sasl_mechanism'],
    sasl_plain_username=kafka_config['username'],
    sasl_plain_password=kafka_config['password'],
    value_deserializer=lambda v: json.loads(v.decode('utf-8')),
    key_deserializer=lambda b: b.decode('utf-8') if b else None,
    auto_offset_reset='earliest',  # Зчитування повідомлень з початку
    enable_auto_commit=True,       # Автоматичне підтвердження зчитаних повідомлень
    group_id='my_consumer_group_3'   # Ідентифікатор групи споживачів
)

# Producer для алертів
producer = KafkaProducer(
    bootstrap_servers=kafka_config['bootstrap_servers'],
    security_protocol=kafka_config['security_protocol'],
    sasl_mechanism=kafka_config['sasl_mechanism'],
    sasl_plain_username=kafka_config['username'],
    sasl_plain_password=kafka_config['password'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    key_serializer=lambda k: str(k).encode('utf-8'),
    acks="all"
)


# Назва топіку
topic_name = 'building_sensors'
topic_temperature = 'temperature_alerts'
topic_humidity = 'humidity_alerts'

# Підписка на тему
consumer.subscribe([topic_name])

print(f"Subscribed to topic '{topic_name}'")

# Обробка повідомлень з топіку
try:
    for message in consumer:
        if message.value["temperature"] > 40:
            msg_temperature_alerts = {
                "sensor_id": message.value["sensor_id"],
                "timestamp": message.value["timestamp"],
                "temperature": message.value["temperature"],
            }
            producer.send(topic_temperature, key=message.value["sensor_id"],
                          value=msg_temperature_alerts)

        if message.value["humidity"] > 80 or message.value["humidity"] < 20:
            msg_humidity_alerts = {
                "sensor_id": message.value["sensor_id"],
                "timestamp": message.value["timestamp"],
                "humidity": message.value["humidity"],
            }
            producer.send(topic_humidity, key=message.value["sensor_id"],
                          value=msg_humidity_alerts)


except Exception as e:
    print(f"An error occurred: {e}")
finally:
    producer.flush()
    producer.close()
    consumer.close()
