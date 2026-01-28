from confluent_kafka import Consumer, KafkaException
import signal

running = True


def shutdown(shutdown_signal, shutdown_frame):
    global running
    print("\nShutting down gracefully...")
    running = False

#  Ctrl + C management: signals calling the shutdown function
signal.signal(signal.SIGINT, shutdown)
signal.signal(signal.SIGTERM, shutdown)

configuration = {
    "bootstrap.servers": "localhost:9092",
    "group.id": "example-group",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False  # commit only after digesting the message
}

consumer = Consumer(configuration)
consumer.subscribe(["test-topic"])

try:
    while running:
        msg = consumer.poll(1.0)  # polling waits max 1s

        if msg is None:
            continue

        if msg.error():
            raise KafkaException(msg.error())

        print(f"Received: {msg.value().decode('utf-8')}")

        # commit only after digesting the message
        consumer.commit(msg)

except KeyboardInterrupt:
    print("Interrupted by user")

finally:
    print("Closing consumer...")
    consumer.close()  # send LeaveGroup + commit + closing sockets + clean rebalance
    print("Consumer closed.")
