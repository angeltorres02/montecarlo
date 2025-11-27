import matplotlib.pyplot as plt
import matplotlib.animation as animation
from utils import RabbitMQHelper
import threading
import json
import queue
import sys

scenarios_generated = 0
scenarios_processed = 0
results = []
data_lock = threading.Lock()

msg_queue = queue.Queue()

def rabbitmq_consumer(host='localhost'):
    print(f"Dashboard connecting to {host}...")
    helper = RabbitMQHelper(host=host)
    helper.connect()
    helper.declare_queue('monitor_queue')
    helper.declare_queue('results_queue')

    def callback(ch, method, properties, body):
        msg = json.loads(body)
        msg_queue.put((method.routing_key, msg))
        ch.basic_ack(delivery_tag=method.delivery_tag)

    helper.consume('monitor_queue', callback, auto_ack=False)
    helper.consume('results_queue', callback, auto_ack=False)
    print("Dashboard listening...")
    helper.start_consuming()

def process_messages():
    global scenarios_generated, scenarios_processed
    while not msg_queue.empty():
        routing_key, msg = msg_queue.get()
        with data_lock:
            if routing_key == 'monitor_queue':
                if msg['type'] == 'BATCH_START':
                    scenarios_generated += msg['count']
                elif msg['type'] == 'RESULT_PROCESSED':
                    scenarios_processed += 1
            elif routing_key == 'results_queue':
                results.append(msg['result'])

def update_plot(frame):
    process_messages()
    
    with data_lock:
        gen = scenarios_generated
        proc = scenarios_processed
        current_results = list(results)

    ax1.clear()
    ax2.clear()

    ax1.bar(['Generated', 'Processed'], [gen, proc], color=['blue', 'green'])
    ax1.set_title('Simulation Progress')
    ax1.set_ylim(0, max(gen, 100) * 1.1)

    if current_results:
        ax2.hist(current_results, bins=20, color='purple', alpha=0.7)
        ax2.set_title('Results Distribution')
    else:
        ax2.text(0.5, 0.5, 'No results yet', ha='center')


fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(10, 5))
plt.style.use('ggplot')

host = 'localhost'
if len(sys.argv) > 1:
    host = sys.argv[1]


t = threading.Thread(target=rabbitmq_consumer, args=(host,), daemon=True)
t.start()


ani = animation.FuncAnimation(fig, update_plot, interval=500, cache_frame_data=False)
plt.show()
