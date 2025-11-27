import pika
import numpy as np
import json

def parse_model(file_path):
    model = {}
    variables = {}
    with open(file_path, 'r') as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            if line.startswith("function:"):
                model['function'] = line.split(":", 1)[1].strip()
            else:
                parts = line.split(":")
                var_name = parts[0].strip()
                dist_info = [x.strip() for x in parts[1].split(",")]
                variables[var_name] = {
                    'type': dist_info[0],
                    'params': [float(x) for x in dist_info[1:]]
                }
    model['variables'] = variables
    return model

def get_distribution_value(dist_type, params):

    if dist_type == 'normal':
        return np.random.normal(params[0], params[1])
    elif dist_type == 'uniform':
        return np.random.uniform(params[0], params[1])

    return 0

class RabbitMQHelper:
    def __init__(self, host='localhost', user='admin', password='admin'):
        self.host = host
        self.user = user
        self.password = password
        self.connection = None
        self.channel = None

    def connect(self):
        credentials = pika.PlainCredentials(self.user, self.password)
        params = pika.ConnectionParameters(host=self.host, credentials=credentials)
        self.connection = pika.BlockingConnection(params)
        self.channel = self.connection.channel()

    def declare_queue(self, queue_name, ttl=None):
        arguments = {}
        if ttl:
            arguments['x-message-ttl'] = ttl
        self.channel.queue_declare(queue=queue_name, arguments=arguments)

    def publish(self, queue_name, message):
        self.channel.basic_publish(exchange='', routing_key=queue_name, body=json.dumps(message))

    def consume(self, queue_name, callback, auto_ack=True):
        self.channel.basic_consume(queue=queue_name, on_message_callback=callback, auto_ack=auto_ack)

    def start_consuming(self):
        self.channel.start_consuming()

    def close(self):
        if self.connection:
            self.connection.close()
