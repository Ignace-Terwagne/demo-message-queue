import pika
import os
from pika.exceptions import AMQPConnectionError, ChannelClosedByBroker


CONSUMER_QUEUE=os.getenv('CONSUMER_QUEUE')
RABBITMQ_HOST=os.getenv('RABBITMQ_HOST')
if not CONSUMER_QUEUE or not RABBITMQ_HOST:
    raise ValueError("Environment variables CONSUMER_QUEUE and RABBITMQ_HOST must be set")

print("trying to connect to RabbitMQ at:", RABBITMQ_HOST)
connection = pika.BlockingConnection(pika.ConnectionParameters(RABBITMQ_HOST))
channel = connection.channel()


# PART 1: message queues
def message_queue_callback(ch, method, properties, body):
    print(f"Message received on {method.routing_key}: {body.decode('utf-8')}")

try:
    channel.basic_qos(prefetch_count=1)
    channel.queue_declare(queue=CONSUMER_QUEUE, durable=True, arguments={'x-queue-type': 'quorum'})
    channel.basic_consume(queue='all', on_message_callback=message_queue_callback, auto_ack=True)
    channel.basic_consume(queue=CONSUMER_QUEUE, on_message_callback=message_queue_callback, auto_ack=True)
    channel.basic_consume(queue='pub-sub_queue', on_message_callback=message_queue_callback, auto_ack=True)
    
except ChannelClosedByBroker as e:
    print("Channel closed by broker:", e.args)
except AMQPConnectionError as e:
    print("AMQP Connection Error:", e)

print("-"*15, "CONSUMER",'|',  "-"*15)
print("queue name:", CONSUMER_QUEUE)
print("connection established:", connection.is_open)
print("Waiting for messages...")
channel.start_consuming()