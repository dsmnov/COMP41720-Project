import json, threading, time, pika, pygame, random, os, uuid

# Rabbitmq host, queues and exchanges
RABBITMQ_HOST = 'localhost'
STATION_EVENTS_EXCHANGE = 'station_events'
GUI_QUEUE_NAME = 'q.gui.station_events'
BOOTSTRAP_TRIGGER_QUEUE = 'bootstrap_trigger'

# World Layout
stations = {
  'alpha_station': {'pos': (220, 260)},
  'central_station': {'pos': (450, 260)},
  'bravo_station': {'pos': (700, 360)},
  'charlie_station': {'pos': (700, 160)},
}

# Train tracks
tracks = [
  ('alpha_station', 'central_station'),
  ('central_station', 'bravo_station'),
  ('bravo_station', 'charlie_station'),
  ('charlie_station', 'central_station'),
]

# Train state and locking for safe thread access
train_state = {}
state_lock = threading.Lock()


def main():
  # Start background thread for rabbit consumer
  thread = threading.Thread(target=rabbit_consumer_loop, daemon=True)
  thread.start()

  # Open pygame viewer
  pygame.init()
  screen = pygame.display.set_mode((900, 500))
  pygame.display.set_caption('Train System Viewer')
  clock = pygame.time.Clock()
  font = pygame.font.SysFont(None, 22)

  running = True
  button_rect = None
  while running:
    # To render at 60fps
    time_s = clock.tick(60) / 1000.0

    for event in pygame.event.get():
      if event.type == pygame.QUIT:
        running = False

      if event.type == pygame.MOUSEBUTTONDOWN and event.button == 1:
        if button_rect is not None:
          handle_bootstrap_button_click(event.pos, button_rect)

    # Update all train positions every frame
    update_train_positions(time_s)

    # Redraw everything every frame
    screen.fill((245, 245, 245))
    draw_world(screen, font)
    draw_trains(screen, font)
    button_rect = draw_bootstrap_button(screen, font)
    pygame.display.flip()

  pygame.quit()


# Function to handle train arrive event, updates gui to show train parked at a station
def handle_train_arrived(event):
  # Extract train data
  train_id = event.get('train_id')
  station_id = event.get('station_id')
  route = event.get('route')

  # If missing data, return early
  if not train_id or not station_id:
    return
  if station_id not in stations:
    return

  # Lock state for thread safe access
  with state_lock:
    # Verify train record exists for this train
    ensure_train_state_exists(train_id, station_id, route)

    # Update train state
    train_state[train_id]['status'] = 'PARKED'
    train_state[train_id]['current_station'] = station_id
    train_state[train_id]['route'] = route

    # Using stop index to fix station revists bug
    route_idx = event.get('stop_index')
    if route_idx is None:
      route_idx = train_state[train_id].get('route_idx')
    else:
      route_idx = int(route_idx)

    train_state[train_id]['route_idx'] = route_idx
    train_state[train_id]['next_station'] = get_next_station_from_route(route, route_idx)

    # Ensure train pos is same as station coordinates and reset progress since train is parked now
    x, y = stations[station_id]['pos']
    train_state[train_id]['pos'] = (x, y)
    train_state[train_id]['progress'] = 0.0

  print('[GUI] TRAIN_ARRIVED train_id={} station_id={}'.format(train_id, station_id))


# Helper function to ensure arrival or departure events can be processed if train created event is missing or doesnt come
def ensure_train_state_exists(train_id, station_id, route=None):
  # If this train_id has an entry, check if route exists and fill it in if not, then return
  if train_id in train_state:
    if route and not train_state[train_id].get('route'):
      train_state[train_id]['route'] = route
    return

  # Read station coordinates
  x, y = stations[station_id]['pos']

  # Update train state
  train_state[train_id] = {
    'status': 'PARKED',
    'current_station': station_id,
    'next_station': None,
    'route': route,
    'route_idx': 0,
    'pos': (x, y),
    'progress': 0.0,
  }


# Helper function to get next station in route
def get_next_station_from_route(route, current_route_index):
  if not route:
    return None

  current_route_index = int(current_route_index)

  if current_route_index + 1 >= len(route):
    return None

  return route[current_route_index + 1]


# Function to handle train departure event, update gui to show train leaving station
def handle_train_departed(event):
  # Extract train data
  train_id = event.get('train_id')
  station_id = event.get('station_id')
  route = event.get('route')

  # If missing data, return early
  if not train_id or not station_id:
    return
  if station_id not in stations:
    return

  # Lock state for thread safe access
  with state_lock:
    # Verify train record exists for this train
    ensure_train_state_exists(train_id, station_id, route)

    train_state[train_id]['route'] = route

    # Stop index processing to avoid bug
    route_idx = event.get('stop_index')
    if route_idx is None:
      route_idx = train_state[train_id].get('route_idx')
    else:
      route_idx = int(route_idx)

    train_state[train_id]['route_idx'] = route_idx
    next_station = get_next_station_from_route(route, route_idx)

    # If end of line update train status accordingly
    if next_station is None:
      train_state[train_id]['status'] = 'PARKED'
      train_state[train_id]['current_station'] = station_id
      train_state[train_id]['next_station'] = None
      x, y = stations[station_id]['pos']
      train_state[train_id]['pos'] = (x, y)
      train_state[train_id]['progress'] = 0.0
      print('[GUI] TRAIN_DEPARTED ignored (end-of-line) train_id={} station_id={}'.format(train_id, station_id))
      return

    # If not end of line, update train status accordingle
    train_state[train_id]['status'] = 'IN_TRANSIT'
    train_state[train_id]['current_station'] = station_id
    train_state[train_id]['next_station'] = next_station
    train_state[train_id]['progress'] = 0.0

    x, y = stations[station_id]['pos']
    train_state[train_id]['pos'] = (x, y)

  print('[GUI] TRAIN_DEPARTED train_id={} station_id={}'.format(train_id, station_id))


# Start rabbitmq consumer loop
def rabbit_consumer_loop():
  # Handle connection and channel
  connection = connect_with_retry()
  channel = connection.channel()

  # Declare exchanges, queues and bind
  channel.exchange_declare(exchange=STATION_EVENTS_EXCHANGE, exchange_type='topic', durable=True)
  channel.queue_declare(queue=GUI_QUEUE_NAME)
  channel.queue_bind(exchange=STATION_EVENTS_EXCHANGE, queue=GUI_QUEUE_NAME, routing_key='station.#')

  # Helper function for callback
  def on_event(ch, method, properties, body):
    # Attempt to decode json
    try:
      event = json.loads(body.decode('utf-8'))
    except Exception:
      return

    event_type = event.get('type')

    # Send events to appropriate handlers
    if event_type == 'TRAIN_ARRIVED':
      handle_train_arrived(event)
    elif event_type == 'TRAIN_DEPARTED':
      handle_train_departed(event)
    else:
      return

  channel.basic_consume(queue=GUI_QUEUE_NAME, on_message_callback=on_event, auto_ack=True)

  print('[GUI] Listening to exchange={} routing_key=station.#'.format(STATION_EVENTS_EXCHANGE))
  channel.start_consuming()


# Update train positions live during transit
def update_train_positions(travel_time):
  with state_lock:
    for train_id, train_state_entry in train_state.items():
      # Do not update trains not in transit
      if train_state_entry['status'] != 'IN_TRANSIT':
        continue

      # Extract station data from train
      from_station = train_state_entry.get('current_station')
      to_station = train_state_entry.get('next_station')

      # Do not process malformed data
      if not from_station or not to_station:
        continue
      if from_station not in stations or to_station not in stations:
        continue

      # Updates trains progress based on travel time, trains travel for 5 seconds
      train_state_entry['progress'] += travel_time / 5.0
      # Prevent weird overshoot issues
      if train_state_entry['progress'] > 1.0:
        train_state_entry['progress'] = 1.0

      # Get station coordinate data and interpolate between them
      start_pos = stations[from_station]['pos']
      end_pos = stations[to_station]['pos']
      train_state_entry['pos'] = interpolate_position(start_pos, end_pos, train_state_entry['progress'])


# Helper function for interpolating positions
def interpolate_position(start_pos, end_pos, progress):
  return (
    start_pos[0] + (end_pos[0] - start_pos[0]) * progress,
    start_pos[1] + (end_pos[1] - start_pos[1]) * progress
  )


# Draw all world elements
def draw_world(screen, font):
  # Draw tracks connecting stations
  for from_station, to_station in tracks:
    x1, y1 = stations[from_station]['pos']
    x2, y2 = stations[to_station]['pos']
    pygame.draw.line(screen, (190, 190, 190), (x1, y1), (x2, y2), 6)

  # Build list of parked trains
  with state_lock:
    # Create empty list of parked stations
    parked_by_station = {station_id: [] for station_id in stations.keys()}

    # Loop through all trains that are parked and sort
    for train_id, train_station_entry in train_state.items():
      if train_station_entry.get('status') == 'PARKED':
        station_id = train_station_entry.get('current_station')

        if station_id in parked_by_station:
          parked_by_station[station_id].append(train_id)
    
    for station_id in parked_by_station:
      parked_by_station[station_id].sort()

  # Draw station labels and show parked trains under them
  for station_id, info in stations.items():
    x, y = info['pos']

    # Draw stations as squares
    rectangle = pygame.Rect(int(x - 18), int(y - 18), 36, 36)
    pygame.draw.rect(screen, (120, 120, 120), rectangle)

    label = font.render(station_id, True, (20, 20, 20))
    screen.blit(label, (int(x - label.get_width() / 2), int(y + 28)))

    # Use list of parked stations and append to correct stations ids
    trains = parked_by_station.get(station_id, [])
    if trains:
      line = ' & '.join(trains)
      tlabel = font.render(line, True, (0, 0, 0))
      screen.blit(tlabel, (int(x - tlabel.get_width() / 2), int(y + 50)))


# Draw all trains in transit
def draw_trains(screen, font):
  with state_lock:
    items = list(train_state.items())

  # Iterate over all trains in transit
  for train_id, train_state_entry in items:
    if train_state_entry['status'] != 'IN_TRANSIT':
      continue

    # Extract coordinate and status
    x, y = train_state_entry['pos']
    status = train_state_entry['status']

    # Convert floating point to integer for pygame draw
    x, y = int(x), int(y)

    # Trains are drawn as blue circles
    train_color = (255, 160, 60)
    pygame.draw.circle(screen, train_color, (x, y), 10)

    # Render train id as text
    train_label = font.render(train_id, True, (0, 0, 0))
    screen.blit(train_label, (int(x - train_label.get_width() / 2), int(y)))


# Connect with retry function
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
      sleep_s = min(10.0, base_sleep * (2 ** (attempt - 1))) + random.uniform(0, 0.25)
      print(f'[Track Viewer] RabbitMQ connect failed (attempt {attempt}/{max_attempts}): {e}. Sleeping {sleep_s:.2f}s', flush=True)
      time.sleep(sleep_s)
  raise last_error


# Draw bootstrap button
def draw_bootstrap_button(screen, font):
  # Draw button in bottom left
  button_rect = pygame.Rect(15, screen.get_height() - 55, 200, 40)
  pygame.draw.rect(screen, (220, 220, 220), button_rect)
  pygame.draw.rect(screen, (80, 80, 80), button_rect, 2)

  # Draw button label
  label = font.render('Bootstrap Train', True, (0, 0, 0))
  screen.blit(label, (button_rect.x + 12, button_rect.y + 10))

  return button_rect


# Publish bootstrap trigger event
def publish_bootstrap_trigger():
  # Pick a random start station
  start_station = random.choice(list(stations.keys()))

  # Build trigger message
  trigger_message = {
    'type': 'BOOTSTRAP_NOW',
    'start_station': start_station
  }

  # Open connection and channel
  connection = connect_with_retry()
  channel = connection.channel()

  # Ensure trigger queue exists
  channel.queue_declare(queue=BOOTSTRAP_TRIGGER_QUEUE, durable=True)

  # Publish trigger message
  channel.basic_publish(
    exchange='',
    routing_key=BOOTSTRAP_TRIGGER_QUEUE,
    properties=pika.BasicProperties(
      delivery_mode=2,
      content_type='application/json',
      message_id=str(uuid.uuid4())
    ),
    body=json.dumps(trigger_message).encode('utf-8')
  )

  print('[GUI] Sent BOOTSTRAP_NOW start_station={}'.format(start_station), flush=True)

  # Close connection
  try:
    connection.close()
  except Exception:
    pass


# Helper function for checking if click is on button
def handle_bootstrap_button_click(mouse_pos, button_rect):
  if button_rect.collidepoint(mouse_pos):
    publish_bootstrap_trigger()


if __name__ == '__main__':
  main()