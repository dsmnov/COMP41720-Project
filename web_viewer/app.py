import os, json, random, time, threading, pika
from flask import Flask, jsonify, render_template

# Rabbitmq host and event exchange
RABBITMQ_HOST = 'rabbitmq'
STATION_EVENTS_EXCHANGE = 'station_events'

app = Flask(__name__)

# In memory storage of timetable data
boards = {}
boards_lock = threading.Lock()

# List of stations
stations_list = {'alpha_station', 'central_station', 'bravo_station', 'charlie_station'}


# Main timetable page
@app.get('/')
def index():
  return render_template('index.html')


# Return list of stations
@app.get('/api/stations')
def api_stations():
  with boards_lock:
    stations = sorted(set(stations_list))
  return jsonify({'stations': stations})


# Return arrivals and departure data for a given station
@app.get('/api/station/<station_id>/board')
def api_board(station_id):
  with boards_lock:
    board = boards.get(station_id, [])

    arrivals = []
    departures = []

    # Iteratre over all trains entries for this station
    for entry in board:
      train_id = entry.get('train_id')
      planned_arrival = entry.get('planned_arrival')
      planned_departure = entry.get('planned_departure')
      actual_arrival = entry.get('actual_arrival')
      actual_departure = entry.get('actual_departure')
      arrival_status = entry.get('arrival_status')
      departure_status = entry.get('departure_status')

      # Add train to arrivals
      if planned_arrival is not None:
        arrivals.append({
          'train_id': train_id,
          'planned': planned_arrival,
          'actual': actual_arrival,
          'from': entry.get('from_station'),
          'status': arrival_status,
        })

      # Add train to departures
      if planned_departure is not None:
        departures.append({
          'train_id': train_id,
          'planned': planned_departure,
          'actual': actual_departure,
          'to': entry.get('to_station'),
          'status': departure_status,
        })
    # Sort departures/arrivals by planned time or train id
    arrivals.sort(key=lambda row: (row.get('planned') is None, row.get('planned', float('inf')), row['train_id']))
    departures.sort(key=lambda row: (row.get('planned') is None, row.get('planned', float('inf')), row['train_id']))

  return jsonify({
    'station_id': station_id,
    'arrivals': arrivals,
    'departures': departures
  })


# Process a scheduled stop from a train schedule message
def _handle_train_scheduled_stop(station_id, message, stop):
  train_id = message.get('train_id')
  issued_at = message.get('issued_at')
  schedule_id = message.get('message_id') or str(issued_at)

  if not train_id or issued_at is None:
    return

  stop_index = stop.get('stop_index')
  if stop_index is None:
    return
  stop_index = int(stop_index)

  # Calculating previous and next stations for display on timetable
  stops = message.get('stops', [])
  prev_station = stops[stop_index - 1]['station_id'] if stop_index > 0 else 'SPAWN POINT'
  next_station = (
    stops[stop_index + 1]['station_id']
    if stop_index + 1 < len(stops)
    else None
  )

  entry = _get_entry_by_keys(station_id, train_id, schedule_id, stop_index)
  entry.update({
    'train_id': train_id,
    'schedule_id': schedule_id,
    'stop_index': stop_index,
    'from_station': prev_station,
    'to_station': next_station,
  })

  try:
    # Compute planned arrival time
    issued_at = float(issued_at)
    entry['planned_arrival'] = issued_at + float(stop.get('arrival_offset_s', 0.0))
  except Exception as e:
    print(f'[STATION_WEB] BAD schedule data train_id={train_id} station={station_id} stop={stop} error={e}', flush=True)
    return

  # Set arrival status
  entry.setdefault('arrival_status', 'SCHEDULED')

  # Handle planned departure
  if 'departure_offset_s' in stop and stop.get('departure_offset_s') is not None:
    try:
      # Compute planned departure time
      entry['planned_departure'] = issued_at + float(stop['departure_offset_s'])
      # Set departure status
      entry.setdefault('departure_status', 'SCHEDULED')
    except Exception as e:
      print(f'[STATION_WEB] BAD schedule data train_id={train_id} station={station_id} stop={stop} error={e}', flush=True)

  else:
    # Remove departure data for end of line stations
    entry.pop('planned_departure', None)
    entry.pop('departure_status', None)

  # Mark end of line
  if 'terminates' in stop:
    entry['terminates'] = bool(stop['terminates'])


# Get specific board for a station
def _board_for_station(station_id):
  with boards_lock:
    stations_list.add(station_id)
    return boards.setdefault(station_id, [])


# Helper function to get entry by scheduling and stop index data
def _get_entry_by_keys(station_id, train_id, schedule_id, stop_index):
  board = _board_for_station(station_id)

  for entry in board:
    if (
      entry.get('train_id') == train_id and
      entry.get('schedule_id') == schedule_id and
      entry.get('stop_index') == stop_index
    ):
      return entry

  entry = {
    'train_id': train_id,
    'schedule_id': schedule_id,
    'stop_index': stop_index,
  }
  board.append(entry)
  return entry


# Handle train arrival event
def _handle_train_arrived(message):
  train_id = message.get('train_id')
  station_id = message.get('station_id')
  timestamp = message.get('timestamp')

  if not train_id or not station_id or timestamp is None:
    return

  schedule_id = message.get('schedule_id')
  if schedule_id is None:
    return

  stop_index = message.get('stop_index')
  if stop_index is None:
    return
  stop_index = int(stop_index)

  entry = _get_entry_by_keys(station_id, train_id, schedule_id, stop_index)
  entry['actual_arrival'] = timestamp
  entry['arrival_status'] = 'ARRIVED'


# handle train departure event
def _handle_train_departed(message):
  train_id = message.get('train_id')
  station_id = message.get('station_id')
  timestamp = message.get('timestamp')

  if not train_id or not station_id or timestamp is None:
    return

  schedule_id = message.get('schedule_id')
  if schedule_id is None:
    return

  stop_index = message.get('stop_index')
  if stop_index is None:
    return
  stop_index = int(stop_index)

  entry = _get_entry_by_keys(station_id, train_id, schedule_id, stop_index)
  entry['actual_departure'] = timestamp
  entry['departure_status'] = 'DEPARTED'


# Rabbit consumer loop for processing events
def rabbit_consumer_loop():
  while True:
    try:
      # Connect to rabbitmq with retry
      connection = connect_with_retry()
      channel = connection.channel()

      # Declare station events exchange
      channel.exchange_declare(exchange=STATION_EVENTS_EXCHANGE, exchange_type='topic', durable=True)

      # Declare queue for web viewer
      queue_name = 'q.station_web.all'
      channel.queue_declare(queue=queue_name, durable=True)

      # Subscribe to all station events needed for boards
      channel.queue_bind(exchange=STATION_EVENTS_EXCHANGE, queue=queue_name, routing_key='station.timetable')
      channel.queue_bind(exchange=STATION_EVENTS_EXCHANGE, queue=queue_name, routing_key='station.#.arrivals')
      channel.queue_bind(exchange=STATION_EVENTS_EXCHANGE, queue=queue_name, routing_key='station.#.departures')

      # Handle incoming message
      def on_message(ch, method, properties, body):
        try:
          try:
            message = json.loads(body.decode('utf-8'))
          except Exception as e:
            print(f'[STATION_WEB] Bad JSON, dropping message: {e}', flush=True)
            ch.basic_ack(method.delivery_tag)
            return

          type = message.get('type')

          if type == 'TRAIN_SCHEDULED':
            # Update all stations in the schedule from the stops list
            stops = message.get('stops', [])
            for stop in stops:
              station_id = stop.get('station_id')
              if station_id:
                _handle_train_scheduled_stop(station_id, message, stop)

          elif type == 'TRAIN_ARRIVED':
            _handle_train_arrived(message)

          elif type == 'TRAIN_DEPARTED':
            _handle_train_departed(message)

          else:
            # If unknown, send ack and do nothing
            ch.basic_ack(method.delivery_tag)
            return

          ch.basic_ack(method.delivery_tag)

        except Exception as e:
          print(f'[STATION_WEB] ERROR handling message, will retry: {e}', flush=True)
          ch.basic_nack(method.delivery_tag)

      channel.basic_consume(queue=queue_name, on_message_callback=on_message, auto_ack=False)

      print(f'[STATION_WEB] Connected to RabbitMQ host={RABBITMQ_HOST}', flush=True)
      print(f'Consuming station.*.(timetable|arrivals|departures) on exchange={STATION_EVENTS_EXCHANGE}', flush=True)
      channel.start_consuming()

    except Exception as e:
      print(f'[STATION_WEB] RabbitMQ consumer crashed: {e}', flush=True)
      time.sleep(2.0)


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
      print(f'[Web Viewer] RabbitMQ connect failed (attempt {attempt}/{max_attempts}): {e}. Sleeping {sleep_s:.2f}s', flush=True)
      time.sleep(sleep_s)

  raise last_error


if __name__ == '__main__':
  # Launch background thread for event consumer
  threading.Thread(target=rabbit_consumer_loop, daemon=True, name='rabbit-consumer').start()
  app.run(host='0.0.0.0', port=15000)