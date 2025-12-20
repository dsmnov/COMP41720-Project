import json, uuid, pika, time, random, os

# Static Variables and rabbitmq host
RABBITMQ_HOST = 'rabbitmq'

# Queues and Exchanges
BOOTSTRAP_QUEUE = 'bootstrap_queue'
STATION_EVENTS_EXCHANGE = 'station_events'
TRAIN_COMMANDS_EXCHANGE = 'train_commands'

def main():
  # Train State
  train_state = {
    'instance_id': str(uuid.uuid4()),
    'train_id': None,
    'current_station': None,
    'status': None,
    'next_station': None,
    'route_config': None,
    'command': None,
    'route_idx': None,
  }

  bootstrap_listener(train_state)
  start_command_receiver(train_state)


# Blocking listener for bootstrap trigger, moves on once bootstrapped
def bootstrap_listener(train_state):
  bootstrap_trigger_queue = 'bootstrap_trigger'
  
  # Connection with retry and create channel and declare queue
  connection = connect_with_retry()
  channel = connection.channel()
  channel.queue_declare(queue=bootstrap_trigger_queue, durable=True)

  # Forces only 1 message to be sent at a time to this train
  channel.basic_qos(prefetch_count=1)

  # Callback function
  def on_bootstrap_trigger(ch, method, properties, body):
    # Try decode message
    try:
      trigger_message = json.loads(body.decode('utf-8'))
    except Exception as decode_error:
      print(f'[TRAIN] ERROR: invalid JSON in BOOTSTRAP trigger: {decode_error}', flush=True)
      ch.basic_ack(method.delivery_tag)
      return

    # Do not process wrong message types
    if trigger_message.get('type') != 'BOOTSTRAP_NOW':
      ch.basic_ack(method.delivery_tag)
      return

    # Get startion from trigger message
    start_station = trigger_message.get('start_station')
    if not start_station:
      print('[TRAIN] ERROR: BOOTSTRAP_NOW missing start_station', flush=True)
      ch.basic_ack(method.delivery_tag)
      return

    # Bootstrap to start station
    train_state['current_station'] = start_station

    # Execute bootstrap function
    try:
      bootstrap(train_state)
    except Exception as bootstrap_error:
      print(f'[TRAIN] ERROR: Bootstrap failed: {bootstrap_error}', flush=True)
      ch.basic_ack(method.delivery_tag)
      return

    ch.basic_ack(method.delivery_tag)

    #Exit once bootstrapped
    ch.stop_consuming()

  channel.basic_consume(queue=bootstrap_trigger_queue, on_message_callback=on_bootstrap_trigger, auto_ack=False)

  print('[TRAIN] Waiting for BOOTSTRAP_NOW trigger', flush=True)
  channel.start_consuming()

  # Close connection
  try:
    connection.close()
  except Exception:
    pass


# Function to boostrap train with route assigned by central station
def bootstrap(train_state):
  # Setup connection and channel
  connection = connect_with_retry()
  channel = connection.channel()

  # Declare bootstrap queue
  channel.queue_declare(queue=BOOTSTRAP_QUEUE, durable=True)

  # Create a reply queue for receiving station responses
  reply_queue = channel.queue_declare(queue='', exclusive=True).method.queue

  # Unique id for request and response matching
  correlation_id = str(uuid.uuid4())
  response_holder = {'body': None}

  # Callback for catching response with matching id to request
  def on_response(ch, method, properties, body):
    if properties.correlation_id == correlation_id:
      response_holder['body'] = body

  # Start consuming responses from reply queue using callback
  channel.basic_consume(queue=reply_queue, on_message_callback=on_response, auto_ack=True)

  # Register request sent to station for route assignment
  request = {
    'type': 'REGISTER_REQUEST',
    'instance_id': train_state['instance_id'],
    'current_station': train_state['current_station']
  }

  # Publish request to station
  channel.basic_publish(
    exchange='',
    routing_key=BOOTSTRAP_QUEUE,
    properties=pika.BasicProperties(
      reply_to=reply_queue,
      correlation_id=correlation_id,
      delivery_mode=2,
      content_type='application/json',
      message_id=str(uuid.uuid4())
    ),
    body=json.dumps(request).encode('utf-8')
  )

  print(f'[TRAIN] Sent REGISTER_REQUEST instance_id={train_state['instance_id']} current_station={train_state['current_station']}', flush=True)

  # Add a deadline for awaiting bootstrap request
  deadline = time.time() + 20.0

  # Wait until valid response and assign route configuration
  while train_state['route_config'] is None:
    connection.process_data_events(time_limit=1)

    if response_holder['body'] is not None:
      # Try to decode json
      try:
        response = json.loads(response_holder['body'].decode('utf-8'))
      except Exception as e:
        print(f'[TRAIN] ERROR: failed to decode Register_RESPONSE: {e}', flush=True)
        connection.close()
        return

      # Do not process wrong response type
      if response.get('type') != 'REGISTER_RESPONSE':
        print(f'[TRAIN] Ignoring non REGISTER_RESPONSE during bootstrap', flush=True)
        response_holder['body'] = None
        continue

      train_state['train_id'] = response['train_id']
      train_state['route_config'] = response['route_config']
      train_state['status'] = response['status']
      train_state['route_idx'] = 0
      break

    # Time out if no response
    if time.time() > deadline:
      connection.close()
      raise TimeoutError('[TRAIN] Bootstrap timed out')

  # Publish train schedule after registration
  publish_schedule(train_state)

  print(f'[TRAIN] Assigned train_id={train_state['train_id']}', flush=True)
  print(f'[TRAIN] Route for the day: {train_state['route_config']['route']}', flush=True)

  connection.close()


# Function to notify station of arrival
def notify_arrival(train_state):
  routing_key = f'station.{train_state['current_station']}.arrivals'

  # Train arrival event sending telemetry to station
  event = {
    'event_id': str(uuid.uuid4()),
    'type': 'TRAIN_ARRIVED',
    'train_id': train_state['train_id'],
    'instance_id': train_state['instance_id'],
    'station_id': train_state['current_station'],
    'timestamp': time.time(),
    'route': train_state['route_config']['route'],
    'stop_index': train_state.get('route_idx'),
    'schedule_id': train_state.get('schedule_id'),
  }

  publish_station_event(event, routing_key)
  print(f'[TRAIN {train_state['train_id']}] Published TRAIN_ARRIVED -> {routing_key}', flush=True)


# Function to notiy station of deperature
def notify_departure(train_state):
  routing_key = f'station.{train_state['current_station']}.departures'

  # Train arrival event sending telemetry to station
  event = {
    'event_id': str(uuid.uuid4()),
    'type': 'TRAIN_DEPARTED',
    'train_id': train_state['train_id'],
    'instance_id': train_state['instance_id'],
    'station_id': train_state['current_station'],
    'timestamp': time.time(),
    'route': train_state['route_config']['route'],
    'stop_index': train_state.get('route_idx'),
    'schedule_id': train_state.get('schedule_id'),
  }

  publish_station_event(event, routing_key)
  print(f'[TRAIN {train_state['train_id']}] Published TRAIN_DEPARTED -> {routing_key}', flush=True)

  # Update train status
  train_state['status'] = 'IN_TRANSIT'


# Function to start event loop for train
def start_command_receiver(train_state):
  # Start connection, open channel and ensure commands exchange exists
  connection = connect_with_retry()
  channel = connection.channel()
  channel.exchange_declare(exchange=TRAIN_COMMANDS_EXCHANGE, exchange_type='topic', durable=True)

  # Allow only one command to be sent to this train at a time
  channel.basic_qos(prefetch_count=1)

  train_id = train_state['train_id']
  queue_name = f'q.train.{train_id}.commands'
  routing_key = f'train.{train_id}.commands'

  # Create dead letter exchange for rejected messages
  dead_letter_exchange = f'dlx.{queue_name}'
  retry_queue = f'{queue_name}.retry.5s'

  # Check/Create dead letter exchange
  channel.exchange_declare(exchange=dead_letter_exchange, exchange_type='topic', durable=True)

  # Check/Create dead letter queue for retry logic
  channel.queue_declare(
    queue=queue_name,
    durable=True,
    arguments={
      'x-dead-letter-exchange': dead_letter_exchange
    }
  )

  # Bind queue to receive messages addressed to this routing key
  channel.queue_bind(exchange=TRAIN_COMMANDS_EXCHANGE, queue=queue_name, routing_key=routing_key)

  # Retry queue waits 5s then retries from dead letter queue
  channel.queue_declare(
    queue=retry_queue,
    durable=True,
    arguments={
      'x-message-ttl': 5000,
      'x-dead-letter-exchange': TRAIN_COMMANDS_EXCHANGE,
      'x-dead-letter-routing-key': routing_key
    }
  )
  channel.queue_bind(exchange=dead_letter_exchange, queue=retry_queue, routing_key=routing_key)

  # Store commands for deduplication
  seen_command_ids = {}

  # Callback function when command is sent to this train
  def on_command(ch, method, properties, body):
    try:
      message = json.loads(body.decode('utf-8'))

      # Do not process wrong message type
      if message.get('type') != 'TRAIN_COMMAND':
        ch.basic_ack(method.delivery_tag)
        return

      # Identify the command
      command_id = message.get('command_id') or properties.message_id
      if command_id:
        # Check if command has been seen before ack but do nothing
        if command_id in seen_command_ids:
          ch.basic_ack(method.delivery_tag)
          return
        # Mark command as processed by replacing id
        seen_command_ids[command_id] = time.time()

      # Extract command and update train_state
      command = message.get('command')
      train_state['command'] = command
      print(f'[TRAIN {train_id}] Received command: {command}', flush=True)

      # Stations default to sending Auto, if auto is received, continue on journey as scheduled
      if command == 'AUTO':
        next_station = get_next_station(train_state)
        # If end of line, ignore command
        if next_station is None:
          print(f'[TRAIN {train_id}] No next station, ignoring AUTO.', flush=True)
          ch.basic_ack(method.delivery_tag)
          return

        # Notify station of departure
        notify_departure(train_state)

        # Advance route index
        train_state['route_idx'] = int(train_state.get('route_idx', 0)) + 1

        # Simulated travelling from one station to another
        print(f'[TRAIN {train_id}] Travelling to {next_station}', flush=True)
        time.sleep(5)

        # Train arrives at next station and notifys station
        train_state['current_station'] = next_station
        notify_arrival(train_state)

      # If station command is STOP, obey command and do not progress on route
      elif command == 'STOP':
        print(f'[TRAIN {train_id}] Stopping at {train_state['current_station']}.', flush=True)

      ch.basic_ack(method.delivery_tag)

    # Prevent retrying and causing infinite loops
    except json.JSONDecodeError:
      print(f'[TRAIN {train_id}] Bad JSON dropping message', flush=True)
      ch.basic_ack(method.delivery_tag)

    except Exception as e:
      print(f'[TRAIN {train_id}] ERROR handling command, will retry: {e}', flush=True)
      ch.basic_nack(method.delivery_tag, requeue=False)

  # Begin consuming events
  channel.basic_consume(queue=queue_name, on_message_callback=on_command, auto_ack=False)

  # Initial arrival event on train launch
  notify_arrival(train_state)
  print(f'[TRAIN {train_id}] Listening for commands on {routing_key}', flush=True)

  channel.start_consuming()


# Helper function to get next route from route config based on trains current station
def get_next_station(train_state):
  route = train_state['route_config']['route']
  current_route_index = train_state.get('route_idx', 0)

  if current_route_index is None:
    current_route_index = 0

  current_route_index = int(current_route_index)

  if current_route_index + 1 >= len(route):
    return None

  return route[current_route_index + 1]


# Function to create schedule based on route and publish timetabling data to be viewed in web viewer
def publish_schedule(train_state):
  # Extract routes from train
  route = train_state['route_config']['route']

  # Base time when schedule is made
  base = time.time()

  # Travel time and stay time at station before next deperature
  stay_time_s = 5.0
  travel_time_s = 5.0

  # Dynamic stop list that holds computed schedule
  stops = []
  # Holds elapsed time for schedule computation
  elapsed_time = 0.0

  last_idx = len(route) - 1

  # Build arrival and departure times based on offsets for each station
  for i, sid in enumerate(route):
    arrival_time = elapsed_time

    # Ensure end of line station does not add departure
    if i == last_idx:
      stops.append({
        'stop_index': i,
        'station_id': sid,
        'arrival_offset_s': arrival_time,
        'terminates': True
      })
    else:
      departure_time = elapsed_time + stay_time_s
      stops.append({
        'stop_index': i,
        'station_id': sid,
        'arrival_offset_s': arrival_time,
        'departure_offset_s': departure_time,
        'terminates': False
      })

      # Measure total elapsed time until next station arrival
      elapsed_time = departure_time + travel_time_s

  # Message describing the timetable for this train
  message = {
    'message_id': str(uuid.uuid4()),
    'type': 'TRAIN_SCHEDULED',
    'train_id': train_state['train_id'],
    'instance_id': train_state['instance_id'],
    'route': route,
    'stops': stops,
    'issued_at': base
  }

  # Added in to fix bug with populating timetable entries
  train_state['schedule_id'] = message['message_id']

  publish_station_event(message, 'station.timetable')
  print(f'[TRAIN] Published TRAIN_SCHEDULED for route={route}', flush=True)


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
      print(f'[TRAIN] RabbitMQ connect failed (attempt {attempt}/{max_attempts}): {e}. Sleeping {sleep_s:.2f}s', flush=True)
      time.sleep(sleep_s)
  raise last_error


# Helper function for publish station events to exchange
def publish_station_event(event, routing_key):
  # Start connection, open channel and ensure events exchange exists
  connection = connect_with_retry()
  channel = connection.channel()
  channel.exchange_declare(exchange=STATION_EVENTS_EXCHANGE, exchange_type='topic', durable=True)
  channel.confirm_delivery()

  # Publish event and check if successful
  ok = channel.basic_publish(
    exchange=STATION_EVENTS_EXCHANGE,
    routing_key=routing_key,
    body=json.dumps(event).encode('utf-8'),
    properties=pika.BasicProperties(
      delivery_mode=2,
      content_type='application/json',
      message_id=event.get('event_id') or str(uuid.uuid4())
    ),
    mandatory=True
  )

  if hasattr(channel, 'wait_for_confirms'):
    channel.wait_for_confirms(timeout=5)
  else:
    if ok is False:
      connection.close()
      raise RuntimeError(f'[TRAIN] Publish not confirmed for routing_key={routing_key}')

  connection.close()

if __name__ == '__main__':
  main()