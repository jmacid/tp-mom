import pika
import random
import string
from .middleware import MessageMiddlewareQueue, MessageMiddlewareExchange

class MessageMiddlewareQueueRabbitMQ(MessageMiddlewareQueue):

    def __init__(self, host, queue_name):
        print('[MessageMiddlewareQueueRabbitMQ]: init')
        connection = pika.BlockingConnection(pika.ConnectionParameters(host))
        self.ch = connection.channel()
        self.queue_name = queue_name
        self.ch.queue_declare(queue=queue_name, durable=True, arguments={'x-queue-type': 'quorum'})

        print('[MessageMiddlewareQueueRabbitMQ]: finished')

    def close(self):
        print('[MessageMiddlewareQueueRabbitMQ]: close i')
        self.ch.close()

    def send(self, message):
        print('[MessageMiddlewareQueueRabbitMQ]: send i')
        self.ch.basic_publish(exchange='',
                      routing_key=self.queue_name,
                      body=message)

    def start_consuming(self, callback):
        def pika_callbackdef(ch, method, properties, body):
            def ack():
                ch.basic_ack(delivery_tag=method.delivery_tag)

            def nack():
                ch.basic_nack(delivery_tag=method.delivery_tag)
            print(f"[MessageMiddlewareQueueRabbitMQ]: Message received {body}")
            callback(body, ack, nack)

        print('[MessageMiddlewareQueueRabbitMQ]: start_consuming i')
        self.ch.basic_consume(queue=self.queue_name,
                        auto_ack=False,
                        on_message_callback=pika_callbackdef)

        self.ch.start_consuming()

    def stop_consuming(self):
        print('[MessageMiddlewareQueueRabbitMQ]: stop_consuming i')
        self.ch.stop_consuming()


class MessageMiddlewareExchangeRabbitMQ(MessageMiddlewareExchange):
    
    def __init__(self, host, exchange_name, routing_keys):
        pass
