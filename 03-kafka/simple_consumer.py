from confluent_kafka import Consumer

conf = {
    'bootstrap.servers': "localhost:9092",
    'group.id': "device-analysis_group_1",
    'auto.offset.reset': 'earliest',
}

consumer = Consumer(conf)
consumer.subscribe(['carbon-emissions'])

try:
    while True:

        # Pulls data from ALL assigned partitions (P0, P3, P4, etc.)
        msg = consumer.poll(timeout=1.0)

        if msg is None: continue
        if msg.error(): print(f"Error: {msg.error()}"); continue

        # Kafka metadata is attached to every message
        partition = msg.partition()
        offset = msg.offset()

        # Business Logic
        data = msg.value().decode('utf-8')
        with open('emission_consumed.txt', 'w+') as f:
            f.writelines(f"Received from Partition {partition} and offset {offset}: {data}")
            f.writelines(f"=="*50)
        print(f"Received from Partition {partition} and offset {offset}: {data}")
except:
    pass