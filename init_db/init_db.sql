-- Initial DB schema for weather logging
CREATE TABLE weather_logs (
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

CREATE TABLE weather_invalid (
  id SERIAL PRIMARY KEY,
  raw JSONB,
  reason TEXT,
  received_at TIMESTAMPTZ DEFAULT now()
);
