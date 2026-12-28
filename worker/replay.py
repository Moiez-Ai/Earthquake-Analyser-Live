"""
Puts every batch in the dead-letter queue back on the main queue.
Run it after fixing the cause:   docker compose exec worker python replay.py
"""
import pika

from worker import DEAD_QUEUE, QUEUE, declare_queues, rabbit_params

connection = pika.BlockingConnection(rabbit_params())
channel = connection.channel()
channel.confirm_delivery()
declare_queues(channel)

count = 0
while True:
    method, _, body = channel.basic_get(DEAD_QUEUE)
    if method is None:
        break
    channel.basic_publish("", QUEUE, body, pika.BasicProperties(delivery_mode=2), mandatory=True)
    channel.basic_ack(method.delivery_tag)
    count += 1

print(f"replayed {count} batch(es)")
connection.close()
