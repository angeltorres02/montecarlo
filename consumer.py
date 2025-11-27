import json
import time
import math
import sys
from utils import RabbitMQHelper

MODEL_QUEUE = 'model_queue'
SCENARIOS_QUEUE = 'scenarios_queue'
RESULTS_QUEUE = 'results_queue'
MONITOR_QUEUE = 'monitor_queue'

current_model = None

def evaluate_model(function_str, variables):

    allowed_names = {"x": variables.get("x"), "y": variables.get("y"), "math": math}
    allowed_names.update(variables)
    
    try:
        return eval(function_str, {"__builtins__": {}}, allowed_names)
    except Exception as e:
        print(f"Error evaluating model: {e}")
        return None

def on_scenario_received(ch, method, properties, body):
    global current_model
    
    if not current_model:
        print("Waiting for model...")

        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
        time.sleep(1)
        return

    scenario = json.loads(body)
    result = evaluate_model(current_model['function'], scenario['values'])
    
    if result is not None:

        result_msg = {'id': scenario['id'], 'result': result}
        helper.publish(RESULTS_QUEUE, result_msg)
        

        helper.publish(MONITOR_QUEUE, {'type': 'RESULT_PROCESSED'})
        
        # print(f"Processed scenario {scenario['id']}: {result}")

    ch.basic_ack(delivery_tag=method.delivery_tag)

def get_model(host='localhost'):
    global current_model
    print(f"Waiting for model definition from {host}...")
    
    temp_helper = RabbitMQHelper(host=host)
    temp_helper.connect()
    temp_helper.declare_queue(MODEL_QUEUE, ttl=60000)
    
    while current_model is None:
        method_frame, header_frame, body = temp_helper.channel.basic_get(MODEL_QUEUE)
        if method_frame:
            current_model = json.loads(body)
            print(f"Model received: {current_model['function']}")
            
            temp_helper.channel.basic_nack(delivery_tag=method_frame.delivery_tag, requeue=True)
        else:
            time.sleep(1)
    
    temp_helper.close()

helper = None

def main():
    global helper
    host = 'localhost'
    if len(sys.argv) > 1:
        host = sys.argv[1]

    print(f"Connecting to RabbitMQ at {host}...")
    helper = RabbitMQHelper(host=host)
    helper.connect()
    helper.declare_queue(SCENARIOS_QUEUE)
    helper.declare_queue(RESULTS_QUEUE)
    helper.declare_queue(MONITOR_QUEUE)

    get_model(host)

    print("Starting to consume scenarios...")
    helper.consume(SCENARIOS_QUEUE, on_scenario_received, auto_ack=False)
    helper.start_consuming()

if __name__ == '__main__':
    main()
