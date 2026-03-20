import pika

connection = pika.BlockingConnection(pika.ConnectionParameters('204.168.161.53'))
channel = connection.channel()

# PART 1: message queues
channel.queue_declare(queue="producer_queue", durable=True, arguments={'x-queue-type': 'quorum'})
channel.queue_declare(queue="all", durable=True, arguments={'x-queue-type': 'quorum'})
print("-"*15, "PRODUCER",'|',  "-"*15)

print("queue name:", "all")

# for i in range(10):
#     message = f"Message {i+1}"
#     channel.basic_publish(exchange='', routing_key='all', body=message)
#     print(f"Sent: {message}")

# print("queue", "inventory")

# for i in range(10):
#     channel.basic_publish(routing_key="")