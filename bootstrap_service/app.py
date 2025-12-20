import pika, json, time, uuid, random, os

# Rabbitmq host, stationd id and exchange+queues
RABBITMQ_HOST = 'rabbitmq'
BOOTSTRAP_QUEUE = 'bootstrap_queue'

# Global numerator for train ids
next_train_num = 1

stations = (
  'alpha_station',
  'central_station',
  'bravo_station',
  'charlie_station',
)

# Neighbour graph structure
station_neighbours = {
  'alpha_station': [
    'central_station',
  ],

  'central_station': [
    'alpha_station',
    'bravo_station',
    'charlie_station',
  ],

  'bravo_station': [
    'central_station',
    'charlie_station',
  ],

  'charlie_station': [
    'central_station',
    'bravo_station',
  ],
}


# Helper function to auto assign train ids to registering trains
def allocate_train_id():
  global next_train_num
  train_id = f'T-{next_train_num:04d}'
  next_train_num += 1
  return train_id


# Helper function to build route config
def build_route_config(train_id, current_station):
  return {
    'type': 'BOOTSTRAP_RESPONSE',
    'station_id': current_station,
    'train_id': train_id,
    'route': build_random_route(current_station),
  }


# Function to bootstrap trains on request
def on_request(ch, method, properties, body):
  try:
    message = json.loads(body.decode('utf-8'))

    # Do not process wrong message types
    if message.get('type') != 'REGISTER_REQUEST':
      ch.basic_ack(method.delivery_tag)
      return

    instance_id = message['instance_id']
    current_station = message['current_station']

    train_id = allocate_train_id()

    # Build response message
    response = {
      'type': 'REGISTER_RESPONSE',
      'station_id': current_station,
      'instance_id': instance_id,
      'train_id': train_id,
      'route_config': build_route_config(train_id, current_station),
      'status': 'PARKED'
    }

    # Publish message
    ch.basic_publish(
      exchange='',
      routing_key=properties.reply_to,
      properties=pika.BasicProperties(
        correlation_id=properties.correlation_id,
        delivery_mode=2,
        content_type='application/json',
        message_id=str(uuid.uuid4())
      ),
      body=json.dumps(response).encode('utf-8')
    )

    print(f'[Bootstrap Service] Registered instance_id={instance_id} -> train_id={train_id}', flush=True)
    ch.basic_ack(method.delivery_tag)

  except json.JSONDecodeError as e:
    print(f'[Bootstrap Service] ERROR: invalid REGISTER_REQUEST JSON, dropping message: {e}', flush=True)
    ch.basic_ack(method.delivery_tag)

  except Exception as e:
    print(f'[Bootstrap Service] ERROR in on_request, will retry: {e}', flush=True)
    ch.basic_nack(method.delivery_tag, requeue=False)


# Helper function to handle retry + jitter
def connect_with_retry(max_attempts=6, base_sleep=0.5):
  rabbit_user = os.getenv('RABBITMQ_USER', 'train_sim')
  rabbit_pass = os.getenv('RABBITMQ_PASS', '')
  rabbit_vhost = os.getenv('RABBITMQ_VHOST', '/')

  credentials = pika.PlainCredentials(rabbit_user, rabbit_pass)

  last_error = None
  for attempt in range(1, max_attempts + 1):
    try:
      params = pika.ConnectionParameters(
        host=RABBITMQ_HOST,
        virtual_host=rabbit_vhost,
        credentials=credentials,
        heartbeat=30,
        blocked_connection_timeout=30,
        connection_attempts=1,
        retry_delay=0,
      )
      return pika.BlockingConnection(params)
    
    except Exception as e:
      last_error = e
      # Exponential backoff with random small jitter
      sleep_s = min(10.0, base_sleep * (2 ** (attempt - 1))) + random.uniform(0, 0.25)
      print(f'[Bootstrap Service] RabbitMQ connect failed (attempt {attempt}/{max_attempts}): {e}. Sleeping {sleep_s:.2f}s', flush=True)
      time.sleep(sleep_s)
  raise last_error


# Helper function to construct dynamic valid routes
def build_random_route(current_station):
  # Start route list from starting location given by bootstrap trigger
  route = [current_station]
  # Create random length routes
  target_stop_count = random.randint(4, 7)

  def is_edge_station(station_id):
    return len(station_neighbours.get(station_id, [])) <= 1

  while len(route) < target_stop_count:
    # Ensure current station is first stop in every iteration
    current = route[-1]
    # Choose previous station
    previous = route[-2] if len(route) >= 2 else None

    # Choose valid neighbours using neighbour graph
    original_candidates = list(station_neighbours.get(current, []))
    candidates = list(original_candidates)

    # Avoid ping pong behaviour if the station is not an edge node
    # AKA allow travel to alpha station and back
    # Do not allow ping pong between central station and bravo 7 times
    if previous is not None and len(candidates) > 1:
      if not is_edge_station(previous):
        candidates = [stop for stop in candidates if stop != previous]

    # Preventing ping ponging from edge node case
    if len(route) >= 3:
      two_steps_back = route[-3]
      if two_steps_back == current:
        filtered = [stop for stop in candidates if stop != previous]
        candidates = filtered or candidates

    # Choose next station randomely
    next_station = random.choice(candidates)
    route.append(next_station)

  return route


# Connect to rabbitmq broker and open channel
connection = connect_with_retry()
channel = connection.channel()

# Prevent flooding of unacknowledged messages
channel.basic_qos(prefetch_count=5)

# Bootstrap queue
channel.queue_declare(queue=BOOTSTRAP_QUEUE, durable=True)
channel.basic_consume(queue=BOOTSTRAP_QUEUE, on_message_callback=on_request, auto_ack=False)

print(f'[Bootstrap Service] Waiting for bootstrap requests', flush=True)
channel.start_consuming()