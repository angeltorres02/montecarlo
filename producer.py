import time
import json
from utils import RabbitMQHelper, parse_model, get_distribution_value

MODEL_FILE = 'model.txt'
NUM_SCENARIOS = 1000
MODEL_QUEUE = 'model_queue'
SCENARIOS_QUEUE = 'scenarios_queue'
MONITOR_QUEUE = 'monitor_queue'

import sys

def main():
    host = 'localhost'
    if len(sys.argv) > 1:
        host = sys.argv[1]
    
    print(f"Connecting to RabbitMQ at {host}...")
    helper = RabbitMQHelper(host=host)
    helper.connect()

    helper.declare_queue(MODEL_QUEUE, ttl=60000) # 60 segundos
    helper.declare_queue(SCENARIOS_QUEUE)
    helper.declare_queue(MONITOR_QUEUE)

    print(f"Reading model from {MODEL_FILE}...")
    model_data = parse_model(MODEL_FILE)
    

    print("Publishing model...")
    helper.publish(MODEL_QUEUE, model_data)


    helper.publish(MONITOR_QUEUE, {'type': 'BATCH_START', 'count': NUM_SCENARIOS})


    print(f"Generating {NUM_SCENARIOS} scenarios...")
    for i in range(NUM_SCENARIOS):
        scenario = {}
        for var_name, var_info in model_data['variables'].items():
            scenario[var_name] = get_distribution_value(var_info['type'], var_info['params'])
        
        helper.publish(SCENARIOS_QUEUE, {'id': i, 'values': scenario})
        
        if i % 100 == 0:
            print(f"Published {i} scenarios...")

            time.sleep(1)

    print("All scenarios published.")
    helper.close()

if __name__ == '__main__':
    main()
