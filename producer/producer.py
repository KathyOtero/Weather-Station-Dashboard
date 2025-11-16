import os
import time
import json
import logging
import random
import socket
from datetime import datetime, timezone

import pika
from prometheus_client import start_http_server, Counter

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')

RABBIT_HOST = os.getenv('RABBITMQ_HOST', 'localhost')
RABBIT_PORT = int(os.getenv('RABBITMQ_PORT', '5672'))
EXCHANGE = os.getenv('EXCHANGE', 'weather')
ROUTING_KEY = os.getenv('ROUTING_KEY', 'station.logs')
INTERVAL = float(os.getenv('PRODUCE_INTERVAL', '1'))
METRICS_PORT = int(os.getenv('METRICS_PORT', '8000'))

# Prometheus metrics
MSG_PUBLISHED = Counter('weather_messages_published_total', 'Total weather messages published')
MSG_PUBLISH_FAIL = Counter('weather_messages_publish_failures_total', 'Total failed publish attempts')


def connect():
    parameters = pika.ConnectionParameters(host=RABBIT_HOST, port=RABBIT_PORT)
    while True:
        try:
            conn = pika.BlockingConnection(parameters)
            logging.info('Connected to RabbitMQ %s:%s', RABBIT_HOST, RABBIT_PORT)
            return conn
        except Exception as e:
            logging.exception('RabbitMQ connection failed, retrying in 3s: %s', e)
            time.sleep(3)


def make_message(station_id: str):
    now = datetime.now(timezone.utc).isoformat()
    payload = {
        'station_id': station_id,
        'timestamp': now,
        'temperature': round(random.uniform(-20, 40) + random.choice([0, 0.1, -0.1]), 2),
        'humidity': round(random.uniform(10, 90), 1),
        'pressure': round(random.uniform(980, 1030), 1),
        'wind_speed': round(random.uniform(0, 25), 1),
    }
    return payload


def main():
    # Start metrics endpoint
    try:
        start_http_server(METRICS_PORT)
        logging.info('Prometheus metrics available on port %s', METRICS_PORT)
    except Exception:
        logging.exception('Could not start metrics HTTP server')

    conn = connect()
    channel = conn.channel()
    channel.exchange_declare(exchange=EXCHANGE, exchange_type='direct', durable=True)

    station_names = [f"station-{i:03d}" for i in range(1, 6)]

    try:
        while True:
            msg = make_message(random.choice(station_names))
            body = json.dumps(msg)
            properties = pika.BasicProperties(delivery_mode=2, content_type='application/json')
            try:
                channel.basic_publish(exchange=EXCHANGE, routing_key=ROUTING_KEY, body=body, properties=properties)
                MSG_PUBLISHED.inc()
                logging.info('Published message for station %s', msg['station_id'])
            except Exception as e:
                MSG_PUBLISH_FAIL.inc()
                logging.exception('Publish failed, reconnecting: %s', e)
                try:
                    conn.close()
                except Exception:
                    pass
                conn = connect()
                channel = conn.channel()
                channel.exchange_declare(exchange=EXCHANGE, exchange_type='direct', durable=True)
            time.sleep(INTERVAL)
    except KeyboardInterrupt:
        logging.info('Producer stopping')
    finally:
        try:
            conn.close()
        except Exception:
            pass


if __name__ == '__main__':
    main()
