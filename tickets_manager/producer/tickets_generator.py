import time
import json
import uuid
from datetime import datetime as dt
from faker import Faker
from random import randint, choice
from kafka.admin import NewTopic
from kafka.errors import TopicAlreadyExistsError
from kafka import KafkaAdminClient, KafkaProducer


REQUEST_TYPES = ["billing", "technical", "delivery", "refund", "account"]
PRIORITIES = ["low", "medium", "high", "critical"] 

fake = Faker()

class Ticket:

    def create_ticket(self):
        return {
            "ticket_id": str(uuid.uuid4()),
            "client_id": randint(1000, 5000),
            "created_at": dt.now().isoformat(),
            "request": fake.sentence(nb_words=10),
            "request_type": choice(REQUEST_TYPES),
            "priority_level": choice(PRIORITIES)
    }

    def create_topic(self, topic_name):
        client = KafkaAdminClient(
            bootstrap_servers=["redpanda-0:9092", "redpanda-1:9092", "redpanda-2:9092"],
        )
        try:
            client.create_topics([
                NewTopic(
                    name=topic_name,
                    num_partitions=3,
                    replication_factor=3
                )
            ])
            print(f"Created topic {topic_name}")
        except TopicAlreadyExistsError:
            print(f"The topic {topic_name} already exisits")
        except Exception as e:
            print("Topic creation failed unexpectedly")
        finally:
            client.close()

    def send(self, topic_name):
        producer = KafkaProducer(
            bootstrap_servers=["redpanda-0:9092", "redpanda-1:9092", "redpanda-2:9092"],
            value_serializer=lambda ticket: json.dumps(ticket).encode('ascii'),
            retries=3
        )

        print("Successfully connected to Redpanda cluster")

        self.create_topic(topic_name)

        def on_success(metadata):
            print(f"Message produced to topic '{metadata.topic}' at offset {metadata.offset}")

        def on_error(e):
            print(f"Error sending message: {e}")

        try:
            while True:
                try:
                    message = self.create_ticket()
                    future = producer.send(topic_name, message)
                    future.add_callback(on_success)
                    future.add_errback(on_error)
                    producer.flush()
                    time.sleep(1)

                except KeyboardInterrupt:
                    print("Stopping producer...")
                    break

                except Exception as e:
                    print(f"Error: {e}")
                    continue
        finally:
            if producer:
                producer.flush()
                producer.close()



if __name__ == "__main__":
    new_ticket = Ticket()
    new_ticket.send("client_tickets")