import pika, json, time, threading, uuid, random, os, pika.exceptions

# Derive station_id from k8s file
pod_name = os.getenv('POD_NAME', '')
station_names = os.getenv('STATION_NAMES', '').split(',')
ordinal = int(pod_name.rsplit('-', 1)[-1])
STATION_ID = station_names[ordinal].strip()

# Rabbitmq host, stationd id and exchange+queues
RABBITMQ_HOST = 'rabbitmq'
STATION_EVENTS_EXCHANGE = 'station_events'
TRAIN_COMMANDS_EXCHANGE = 'train_commands'

# Station State
station_state = {
  'station_id': STATION_ID,
  'arrived_trains': {},
  'board': {},
}


# Function that process train arrival events
def on_train_arrived(ch, method, properties, body):
  try:
    event = json.loads(body.decode('utf-8'))

    # Do not process wrong event type
    if event.get('type') != 'TRAIN_ARRIVED':
      ch.basic_ack(method.delivery_tag)
      return

    # Check for message duplication
    message_id = event.get('event_id') or properties.message_id
    if seen_before(message_id):
      ch.basic_ack(method.delivery_tag)
      return

    # Extract Train data
    train_id = event.get('train_id')
    station_id = event.get('station_id')
    timestamp = event.get('timestamp')
    route = event.get('route', [])

     # Record train arrival timestamp
    station_state['arrived_trains'][train_id] = timestamp

    # Update timetable fields with arrival info
    entry = station_state.setdefault('board', {}).setdefault(train_id, {})
    entry['train_id'] = train_id
    entry['station_id'] = station_id
    entry['actual_arrival'] = timestamp
    entry['status'] = 'ARRIVED'
    entry['route'] = route

    print(f'[{STATION_ID}] TRAIN_ARRIVED train_id={train_id} station={station_id}', flush=True)

    # Check if this current station is end of line in routing of train
    stop_index = event.get('stop_index')
    end_of_line = (
      stop_index is not None and
      route and
      stop_index >= len(route) - 1
    )
    command = 'STOP' if end_of_line else 'AUTO'

    # Non blocking command simulating departure delay, allows station to process other train events still
    threading.Timer(5.0, send_train_command, args=(train_id, command)).start()
    ch.basic_ack(method.delivery_tag)

  except json.JSONDecodeError as e:
    print(f'[{STATION_ID}] ERROR: invalid TRAIN_ARRIVE JSON, dropping message: {e}', flush=True)
    ch.basic_ack(method.delivery_tag)

  except Exception as e:
    print(f'[{STATION_ID}] ERROR in on_train_arrived, will retry: {e}', flush=True)
    ch.basic_nack(method.delivery_tag, requeue=False)


# Function to process train departure events
def on_train_departed(ch, method, properties, body):
  try:
    event = json.loads(body.decode('utf-8'))

    # Do not process wrong event type
    if event.get('type') != 'TRAIN_DEPARTED':
      ch.basic_ack(method.delivery_tag)
      return

    # Check for message duplication
    message_id = event.get('event_id') or properties.message_id
    if seen_before(message_id):
      ch.basic_ack(method.delivery_tag)
      return

    # Extract train data
    train_id = event['train_id']
    station_id = event['station_id']
    timestamp = event['timestamp']

    # Remove train from arrivals
    station_state.get('arrived_trains', {}).pop(train_id, None)

    # Update timetable fields with departure info
    entry = station_state.setdefault('board', {}).setdefault(train_id, {})
    entry['train_id'] = train_id
    entry['station_id'] = station_id
    entry['actual_departure'] = timestamp
    entry['status'] = 'DEPARTED'

    print(f'[{STATION_ID}] TRAIN_DEPARTED train_id={train_id} station={station_id}', flush=True)
    ch.basic_ack(method.delivery_tag)

  except json.JSONDecodeError as e:
    print(f'[{STATION_ID}] ERROR: invalid TRAIN_DEPARTED JSON, dropping message: {e}', flush=True)
    ch.basic_ack(method.delivery_tag)

  except Exception as e:
    print(f'[{STATION_ID}] ERROR in on_train_departed, will retry: {e}', flush=True)
    ch.basic_nack(method.delivery_tag, requeue=False)


# Function to update timetable
def on_timetable(ch, method, properties, body):
  try:
    message = json.loads(body.decode('utf-8'))

    # Do not process wrong message type
    if message.get('type') != 'TRAIN_SCHEDULED':
      ch.basic_ack(method.delivery_tag)
      return

    # Check for duplicates
    message_id = message.get('message_id') or properties.message_id
    if seen_before(message_id):
      ch.basic_ack(method.delivery_tag)
      return

    # Extract train information
    train_id = message.get('train_id')
    issued_at = message.get('issued_at')
    stops = message.get('stops', [])

    # Find this stop data in the route data corresponding to this station
    stop = next((stop for stop in stops if stop.get('station_id') == STATION_ID), None)
    if not stop:
      ch.basic_ack(method.delivery_tag)
      return

    # Compute absolute planned arrival time and departure time
    planned_arrival = issued_at + stop['arrival_offset_s']
    planned_departure = issued_at + stop['departure_offset_s'] if 'departure_offset_s' in stop else None

    # Create timetable entry board for this station and populate data
    entry = station_state['board'].setdefault(train_id, {})
    entry['planned_arrival'] = planned_arrival
    entry['planned_departure'] = planned_departure

    print(f'[{STATION_ID}] Timetable updated train_id={train_id}', flush=True)
    ch.basic_ack(method.delivery_tag)

  except json.JSONDecodeError as e:
    print(f'[{STATION_ID}] ERROR: invalid TRAIN_SCHEDULED JSON, dropping message: {e}', flush=True)
    ch.basic_ack(method.delivery_tag)

  except Exception as e:
    print(f'[{STATION_ID}] ERROR in on_timetable, will retry: {e}', flush=True)
    ch.basic_nack(method.delivery_tag, requeue=False)


# Helper function to send train commands
def send_train_command(train_id, command):
  command = {
    'command_id': str(uuid.uuid4()),
    'type': 'TRAIN_COMMAND',
    'train_id': train_id,
    'command': command,
    'timestamp': time.time(),
  }

  connection = connect_with_retry()
  channel = connection.channel()

  channel.exchange_declare(exchange=TRAIN_COMMANDS_EXCHANGE, exchange_type='topic', durable=True)
  channel.confirm_delivery()

  routing_key = f'train.{train_id}.commands'

  try:
    channel.basic_publish(
      exchange=TRAIN_COMMANDS_EXCHANGE,
      routing_key=routing_key,
      body=json.dumps(command).encode('utf-8'),
      properties=pika.BasicProperties(
        delivery_mode=2,
        content_type='application/json',
        message_id=command['command_id']
      )
    )

  except pika.exceptions.UnroutableError:
    connection.close()
    raise RuntimeError(f'[{STATION_ID}] TRAIN_COMMAND unroutable -> {routing_key}')

  except pika.exceptions.NackError:
    connection.close()
    raise RuntimeError(f'[{STATION_ID}] TRAIN_COMMAND publish NACK -> {routing_key}')

  print(f'[{STATION_ID}] Issued TRAIN_COMMAND {command} -> {routing_key}', flush=True)
  connection.close()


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
      print(f'[{STATION_ID}] RabbitMQ connect failed (attempt {attempt}/{max_attempts}): {e}. Sleeping {sleep_s:.2f}s', flush=True)
      time.sleep(sleep_s)
  raise last_error


# Store for deduplicating messages
seen_ids = {}
# Helper function to deduplicate messages
def seen_before(message_id):
  now = time.time()

  # Remove expired message
  expired_message_ids = [
    message_id
    for message_id, first_seen_time in seen_ids.items()
    if (now - first_seen_time) > 120.0
  ]
  for message_id in expired_message_ids:
    seen_ids.pop(message_id, None)
  
  # If no message id, process it
  if message_id is None:
    return False

  # Message id is already known
  if message_id in seen_ids:
    return True
  
  # Record message with timestamp into seen_ids and return false
  seen_ids[message_id] = now
  return False


# Helper function to setup up dead letter exchance and retry queue
def declare_retry_topology(channel, main_queue, bind_exchange, bind_routing_key):
  dead_letter_exchange = f'dlx.{main_queue}'
  retry_queue = f'{main_queue}.retry.5s'

  channel.exchange_declare(exchange=dead_letter_exchange, exchange_type='topic', durable=True)

  # Rejected messages go to dead letter exchange
  channel.queue_declare(
    queue=main_queue,
    durable=True,
    arguments={
      'x-dead-letter-exchange': dead_letter_exchange
    }
  )
  channel.queue_bind(exchange=bind_exchange, queue=main_queue, routing_key=bind_routing_key)

  # Retry after a 5 second wait
  channel.queue_declare(
    queue=retry_queue,
    durable=True,
    arguments={
      'x-message-ttl': 5000,
      'x-dead-letter-exchange': bind_exchange,
      'x-dead-letter-routing-key': bind_routing_key
    }
  )
  channel.queue_bind(exchange=dead_letter_exchange, queue=retry_queue, routing_key=bind_routing_key)


# Connect to rabbitmq broker and open channel
connection = connect_with_retry()
channel = connection.channel()

# Prevent flooding of unacknowledged messages
channel.basic_qos(prefetch_count=5)

# Declare exchanges
channel.exchange_declare(exchange=STATION_EVENTS_EXCHANGE, exchange_type='topic', durable=True)
channel.exchange_declare(exchange=TRAIN_COMMANDS_EXCHANGE, exchange_type='topic', durable=True)

# Arrival Exchange retry topology setup
arrival_queue_name = f'q.station.{STATION_ID}.arrivals'
arrival_rk = f'station.{STATION_ID}.arrivals'
declare_retry_topology(channel, arrival_queue_name, STATION_EVENTS_EXCHANGE, arrival_rk)
channel.basic_consume(queue=arrival_queue_name, on_message_callback=on_train_arrived, auto_ack=False)

# Departure Exchange retry topology setup
departure_queue_name = f'q.station.{STATION_ID}.departures'
departure_rk = f'station.{STATION_ID}.departures'
declare_retry_topology(channel, departure_queue_name, STATION_EVENTS_EXCHANGE, departure_rk)
channel.basic_consume(queue=departure_queue_name, on_message_callback=on_train_departed, auto_ack=False)

# Timetable Queue retry topology setup
timetable_queue = f'q.station.{STATION_ID}.timetable'
timetable_rk = 'station.timetable'
declare_retry_topology(channel, timetable_queue, STATION_EVENTS_EXCHANGE, timetable_rk)
channel.basic_consume(queue=timetable_queue, on_message_callback=on_timetable, auto_ack=False)

print(f'[{STATION_ID}] Waiting for arrivals', flush=True)
channel.start_consuming()