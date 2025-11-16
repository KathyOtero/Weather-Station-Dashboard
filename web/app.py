import os
import logging
from typing import List, Optional
from datetime import datetime, timedelta

import psycopg2
from psycopg2.pool import SimpleConnectionPool
from psycopg2.extras import Json
from fastapi import FastAPI, HTTPException
from fastapi import Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')

POSTGRES_HOST = os.getenv('POSTGRES_HOST', 'postgres')
POSTGRES_DB = os.getenv('POSTGRES_DB', 'weatherdb')
POSTGRES_USER = os.getenv('POSTGRES_USER', 'weather')
POSTGRES_PASSWORD = os.getenv('POSTGRES_PASSWORD', 'weatherpass')
POSTGRES_MIN_CONN = int(os.getenv('POSTGRES_MIN_CONN', '1'))
POSTGRES_MAX_CONN = int(os.getenv('POSTGRES_MAX_CONN', '5'))

# Alert thresholds
THRESHOLDS = {
    'temperature_max': 35,  # °C
    'temperature_min': 0,   # °C
    'humidity_max': 85,     # %
    'humidity_min': 20,     # %
    'pressure_max': 1050,   # hPa
    'pressure_min': 950,    # hPa
    'wind_speed_max': 20,   # m/s
}

app = FastAPI(title='Weather Logs Web')

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.mount('/static', StaticFiles(directory='static'), name='static')


@app.get('/')
def root():
    return FileResponse('static/index.html')


def make_db_pool():
    dsn = f"host={POSTGRES_HOST} dbname={POSTGRES_DB} user={POSTGRES_USER} password={POSTGRES_PASSWORD}"
    logging.info('Creating Postgres pool: %s@%s/%s', POSTGRES_USER, POSTGRES_HOST, POSTGRES_DB)
    return SimpleConnectionPool(POSTGRES_MIN_CONN, POSTGRES_MAX_CONN, dsn)


@app.on_event('startup')
def startup():
    app.state.db_pool = make_db_pool()


@app.on_event('shutdown')
def shutdown():
    pool: SimpleConnectionPool = getattr(app.state, 'db_pool', None)
    if pool:
        pool.closeall()


@app.get('/api/health')
def health():
    # Basic health: DB connectivity
    try:
        pool: SimpleConnectionPool = app.state.db_pool
        conn = pool.getconn()
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute('SELECT 1')
            _ = cur.fetchone()
        pool.putconn(conn)
        return {'status': 'ok'}
    except Exception as e:
        logging.exception('Health check failed')
        raise HTTPException(status_code=500, detail=str(e))


@app.get('/api/logs')
def get_logs(limit: int = 100, station_id: Optional[str] = None):
    pool: SimpleConnectionPool = app.state.db_pool
    try:
        conn = pool.getconn()
        conn.autocommit = True
        with conn.cursor() as cur:
            if station_id:
                cur.execute('''SELECT id, station_id, timestamp, temperature, humidity, pressure, wind_speed, raw, received_at
                               FROM weather_logs WHERE station_id = %s ORDER BY received_at DESC LIMIT %s''', (station_id, limit))
            else:
                cur.execute('''SELECT id, station_id, timestamp, temperature, humidity, pressure, wind_speed, raw, received_at
                               FROM weather_logs ORDER BY received_at DESC LIMIT %s''', (limit,))
            rows = cur.fetchall()
            cols = [desc[0] for desc in cur.description]
            result = [dict(zip(cols, r)) for r in rows]
        pool.putconn(conn)
        return {'count': len(result), 'results': result}
    except Exception as e:
        logging.exception('Failed to fetch logs')
        raise HTTPException(status_code=500, detail=str(e))


def _is_valid_payload(payload: dict) -> bool:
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


@app.post('/api/ingest')
async def ingest(request: Request):
    try:
        data = await request.json()
    except Exception as e:
        logging.exception('Ingest: invalid JSON')
        raise HTTPException(status_code=400, detail='invalid_json')

    # support either raw invalid wrapper or direct payload
    # If payload has keys station_id/temperature etc, treat as potential valid log
    try:
        pool: SimpleConnectionPool = app.state.db_pool
        conn = pool.getconn()
        conn.autocommit = True
        with conn.cursor() as cur:
            is_valid = isinstance(data, dict) and _is_valid_payload(data)
            logging.info('Ingest: valid=%s, data=%s', is_valid, data)
            if is_valid:
                logging.info('Inserting into weather_logs')
                cur.execute('''INSERT INTO weather_logs (station_id, timestamp, temperature, humidity, pressure, wind_speed, raw)
                               VALUES (%s, %s, %s, %s, %s, %s, %s)
                            ''', (
                    data.get('station_id'), data.get('timestamp'), data.get('temperature'), data.get('humidity'), data.get('pressure'), data.get('wind_speed'), Json(data)
                ))
                logging.info('Insert successful')
                pool.putconn(conn)
                return {'status': 'ok', 'stored': 'weather_logs'}
            else:
                logging.info('Inserting into weather_invalid, reason: %s', 'invalid_payload' if isinstance(data, dict) else 'not_dict')
                # store as invalid; if data contains raw/raw_text, try to store that
                cur.execute('INSERT INTO weather_invalid (raw, reason) VALUES (%s, %s)', (Json(data), 'validation_or_malformed'))
                logging.info('Insert invalid successful')
                pool.putconn(conn)
                return {'status': 'ok', 'stored': 'weather_invalid'}
    except Exception as e:
        logging.exception('Ingest DB failed')
        raise HTTPException(status_code=500, detail=str(e))


@app.get('/api/stats')
def get_stats(hours: int = 1):
    """Get aggregated stats for charts: min/max/avg per metric for last N hours"""
    pool: SimpleConnectionPool = app.state.db_pool
    try:
        conn = pool.getconn()
        conn.autocommit = True
        with conn.cursor() as cur:
            # Get last N hours of data per station
            time_range = datetime.utcnow() - timedelta(hours=hours)
            cur.execute('''
                SELECT 
                    station_id,
                    MIN(temperature) as temp_min, MAX(temperature) as temp_max, AVG(temperature) as temp_avg,
                    MIN(humidity) as humidity_min, MAX(humidity) as humidity_max, AVG(humidity) as humidity_avg,
                    MIN(pressure) as pressure_min, MAX(pressure) as pressure_max, AVG(pressure) as pressure_avg,
                    MIN(wind_speed) as wind_min, MAX(wind_speed) as wind_max, AVG(wind_speed) as wind_avg,
                    COUNT(*) as count,
                    MAX(timestamp) as last_reading
                FROM weather_logs
                WHERE timestamp > %s
                GROUP BY station_id
                ORDER BY station_id
            ''', (time_range,))
            cols = [desc[0] for desc in cur.description]
            result = [dict(zip(cols, row)) for row in cur.fetchall()]
        pool.putconn(conn)
        return {'stats': result, 'time_range_hours': hours}
    except Exception as e:
        logging.exception('Failed to fetch stats')
        raise HTTPException(status_code=500, detail=str(e))


@app.get('/api/timeseries')
def get_timeseries(station_id: str, metric: str = 'temperature', minutes: int = 60):
    """Get time series data for charts (temperature, humidity, pressure, wind_speed)"""
    pool: SimpleConnectionPool = app.state.db_pool
    try:
        if metric not in ('temperature', 'humidity', 'pressure', 'wind_speed'):
            raise ValueError('Invalid metric')
        
        conn = pool.getconn()
        conn.autocommit = True
        with conn.cursor() as cur:
            time_range = datetime.utcnow() - timedelta(minutes=minutes)
            cur.execute(f'''
                SELECT timestamp, {metric} as value
                FROM weather_logs
                WHERE station_id = %s AND timestamp > %s
                ORDER BY timestamp ASC
                LIMIT 100
            ''', (station_id, time_range))
            cols = [desc[0] for desc in cur.description]
            result = [dict(zip(cols, row)) for row in cur.fetchall()]
        pool.putconn(conn)
        return {'timeseries': result, 'metric': metric, 'station_id': station_id}
    except Exception as e:
        logging.exception('Failed to fetch timeseries')
        raise HTTPException(status_code=500, detail=str(e))


@app.get('/api/alerts')
def get_alerts(minutes: int = 30):
    """Get recent logs that exceed thresholds (for alert detection)"""
    pool: SimpleConnectionPool = app.state.db_pool
    try:
        conn = pool.getconn()
        conn.autocommit = True
        with conn.cursor() as cur:
            time_range = datetime.utcnow() - timedelta(minutes=minutes)
            cur.execute('''
                SELECT id, station_id, timestamp, temperature, humidity, pressure, wind_speed, received_at
                FROM weather_logs
                WHERE timestamp > %s
                ORDER BY received_at DESC
                LIMIT 50
            ''', (time_range,))
            cols = [desc[0] for desc in cur.description]
            logs = [dict(zip(cols, row)) for row in cur.fetchall()]
        pool.putconn(conn)
        
        # Filter for alerts
        alerts = []
        for log in logs:
            alert_list = []
            if log['temperature'] > THRESHOLDS['temperature_max']:
                alert_list.append(f"🔴 Temp alta: {log['temperature']:.1f}°C")
            if log['temperature'] < THRESHOLDS['temperature_min']:
                alert_list.append(f"🔵 Temp baja: {log['temperature']:.1f}°C")
            if log['humidity'] > THRESHOLDS['humidity_max']:
                alert_list.append(f"💧 Humedad alta: {log['humidity']:.1f}%")
            if log['humidity'] < THRESHOLDS['humidity_min']:
                alert_list.append(f"🏜️ Humedad baja: {log['humidity']:.1f}%")
            if log['pressure'] > THRESHOLDS['pressure_max']:
                alert_list.append(f"📊 Presión alta: {log['pressure']:.1f}hPa")
            if log['pressure'] < THRESHOLDS['pressure_min']:
                alert_list.append(f"📉 Presión baja: {log['pressure']:.1f}hPa")
            if log['wind_speed'] > THRESHOLDS['wind_speed_max']:
                alert_list.append(f"💨 Viento fuerte: {log['wind_speed']:.1f}m/s")
            
            if alert_list:
                alerts.append({
                    'id': log['id'],
                    'station_id': log['station_id'],
                    'timestamp': log['timestamp'],
                    'alerts': alert_list,
                    'values': {
                        'temperature': log['temperature'],
                        'humidity': log['humidity'],
                        'pressure': log['pressure'],
                        'wind_speed': log['wind_speed']
                    }
                })
        
        return {'alerts': alerts}
    except Exception as e:
        logging.exception('Failed to fetch alerts')
        raise HTTPException(status_code=500, detail=str(e))

