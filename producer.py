from confluent_kafka import Producer

conf = {
    "bootstrap.servers": "localhost:9092"
}

producer = Producer(conf)

def delivery_report(err, msg):
    if err:
        print(f"Delivery failed: {err}")
    else:
        print(f"Message delivered to {msg.topic()} [{msg.partition()}]")

for i in range(15):
    producer.produce(
        "test-topic",
        value=f"Hello Kafka {i}",
        callback=delivery_report
    )

producer.flush()
