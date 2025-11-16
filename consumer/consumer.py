import os
import time
import json
import logging
from typing import Any, Dict

import pika
import requests
from prometheus_client import start_http_server, Counter

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')

RABBIT_HOST = os.getenv('RABBITMQ_HOST', 'localhost')
RABBIT_PORT = int(os.getenv('RABBITMQ_PORT', '5672'))
EXCHANGE = os.getenv('EXCHANGE', 'weather')
QUEUE = os.getenv('QUEUE', 'weather_logs')
ROUTING_KEY = os.getenv('ROUTING_KEY', 'station.logs')

METRICS_PORT = int(os.getenv('METRICS_PORT', '8001'))

WEB_HOST = os.getenv('WEB_HOST', 'web')
WEB_PORT = int(os.getenv('WEB_PORT', '80'))

# Prometheus metrics
MSG_CONSUMED = Counter('weather_messages_consumed_total', 'Total weather messages consumed')
MSG_INVALID = Counter('weather_messages_invalid_total', 'Total invalid messages sent to backend')
INGEST_SUCCESS = Counter('weather_ingest_success_total', 'Total successful ingests to backend')
INGEST_FAILURE = Counter('weather_ingest_failure_total', 'Total failed ingest attempts to backend')


def rabbit_connect():
    params = pika.ConnectionParameters(host=RABBIT_HOST, port=RABBIT_PORT)
    while True:
        try:
            conn = pika.BlockingConnection(params)
            logging.info('Connected to RabbitMQ %s:%s', RABBIT_HOST, RABBIT_PORT)
            return conn
        except Exception as e:
            logging.exception('RabbitMQ connection failed, retrying in 3s: %s', e)
            time.sleep(3)


def validate(payload: Dict[str, Any]) -> bool:
    try:
        t = float(payload.get('temperature'))
        h = float(payload.get('humidity'))
        p = float(payload.get('pressure'))
        w = float(payload.get('wind_speed'))
    except Exception:
        return False
    if not (-80 <= t <= 60):
        return False
    if not (0 <= h <= 100):
        return False
    if not (300 <= p <= 1100):
        return False
    if not (0 <= w <= 400):
        return False
    return True


def ensure_tables(cur):
    cur.execute('''
    CREATE TABLE IF NOT EXISTS weather_logs (
        id SERIAL PRIMARY KEY,
        station_id TEXT,
        timestamp TIMESTAMPTZ,
        temperature REAL,
        humidity REAL,
        pressure REAL,
        wind_speed REAL,
        raw JSONB,
        received_at TIMESTAMPTZ DEFAULT now()
    );
    CREATE TABLE IF NOT EXISTS weather_invalid (
        id SERIAL PRIMARY KEY,
        raw JSONB,
        reason TEXT,
        received_at TIMESTAMPTZ DEFAULT now()
    );
    ''')


def process_message(body: bytes, channel, delivery_tag):
    # send to backend ingest endpoint
    def send_to_backend(payload_obj, raw_text=None, reason=None):
        url = f'http://{WEB_HOST}:{WEB_PORT}/api/ingest'
        headers = {'Content-Type': 'application/json'}
        body_json = None
        if payload_obj is not None:
            body_json = payload_obj
        else:
            body_json = {'raw': raw_text, 'reason': reason}

        # try a few times
        attempts = 3
        for attempt in range(attempts):
            try:
                resp = requests.post(url, json=body_json, timeout=5)
                if resp.status_code == 200:
                    INGEST_SUCCESS.inc()
                    return True
                else:
                    logging.warning('Backend responded %s: %s', resp.status_code, resp.text)
                    INGEST_FAILURE.inc()
            except Exception as e:
                logging.exception('Error sending to backend (attempt %s): %s', attempt + 1, e)
                INGEST_FAILURE.inc()
            time.sleep(1 + attempt)
        return False

    try:
        payload = json.loads(body)
    except Exception as e:
        logging.exception('Invalid JSON: %s', e)
        # send invalid to backend
        ok = send_to_backend(None, raw_text=body.decode('utf-8'), reason='invalid_json')
        if ok:
            MSG_INVALID.inc()
            channel.basic_ack(delivery_tag=delivery_tag)
        else:
            # requeue to try later
            try:
                channel.basic_nack(delivery_tag=delivery_tag, requeue=True)
            except Exception:
                pass
        return

    if not validate(payload):
        logging.warning('Validation failed for payload %s', payload)
        ok = send_to_backend(payload, reason='validation')
        if ok:
            MSG_INVALID.inc()
            channel.basic_ack(delivery_tag=delivery_tag)
        else:
            try:
                channel.basic_nack(delivery_tag=delivery_tag, requeue=True)
            except Exception:
                pass
        return

    # valid payload -> send to backend
    ok = send_to_backend(payload)
    if ok:
        MSG_CONSUMED.inc()
        logging.info('Sent log to backend for %s', payload.get('station_id'))
        try:
            channel.basic_ack(delivery_tag=delivery_tag)
        except Exception:
            pass
    else:
        try:
            channel.basic_nack(delivery_tag=delivery_tag, requeue=True)
        except Exception:
            pass


def main():
    # Start metrics endpoint
    try:
        start_http_server(METRICS_PORT)
        logging.info('Prometheus metrics available on port %s', METRICS_PORT)
    except Exception:
        logging.exception('Could not start metrics HTTP server')

    rabbit_conn = rabbit_connect()
    channel = rabbit_conn.channel()
    channel.exchange_declare(exchange=EXCHANGE, exchange_type='direct', durable=True)
    channel.queue_declare(queue=QUEUE, durable=True)
    channel.queue_bind(queue=QUEUE, exchange=EXCHANGE, routing_key=ROUTING_KEY)
    channel.basic_qos(prefetch_count=1)

    # no local DB connection required; backend handles persistence

    def callback(ch, method, properties, body):
        delivery_tag = method.delivery_tag
        process_message(body, ch, delivery_tag)

    channel.basic_consume(queue=QUEUE, on_message_callback=callback, auto_ack=False)
    logging.info('Consumer started, waiting for messages...')
    try:
        channel.start_consuming()
    except KeyboardInterrupt:
        logging.info('Consumer stopping...')
    finally:
        try:
            rabbit_conn.close()
        except Exception:
            pass
        pass


if __name__ == '__main__':
    main()
