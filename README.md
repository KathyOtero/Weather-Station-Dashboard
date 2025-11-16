# 🌤️ Weather Station Dashboard

Sistema completo de monitoreo de estaciones meteorológicas en tiempo real con productores, cola de mensajes, consumidores, base de datos persistente, API REST y dashboard web interactivo con gráficos y alertas.

## ✨ Características

### Backend
- **Productor**: Simula 5 estaciones meteorológicas publicando datos aleatorios cada 2 segundos a RabbitMQ
- **RabbitMQ**: Broker AMQP con exchange durable `weather` y cola `weather_logs` con routing key `station.logs`
- **Consumidor**: Procesa mensajes con validación de rangos, reintentos con backoff exponencial, y `prefetch_count=1` para procesamiento secuencial
- **PostgreSQL**: Almacenamiento persistente con tablas `weather_logs` (datos válidos) y `weather_invalid` (rechazos)
- **API REST**: FastAPI backend con conexión pool optimizada, manejo de errores robusto

### Frontend
- **Dashboard interactivo**: Interfaz moderna con gradientes, diseño responsivo, y experiencia móvil
- **Gráficos en tiempo real**: Chart.js para visualizar series temporales de temperatura, humedad, presión y velocidad del viento
- **Alertas en vivo**: Notificaciones toast automáticas cuando métricas superan umbrales configurables
- **Tabla de registros**: Visualización filtrable de logs con búsqueda por estación y límite de resultados
- **Estadísticas agregadas**: Métricas min/max/promedio por estación
- **Auto-refresh**: Actualización automática cada 15 segundos

## 📋 Requisitos

- Docker y Docker Compose v3.9+
- Espacio de disco para volúmenes persistentes (RabbitMQ + PostgreSQL)
- Puerto 8080 disponible para web, 15672 para RabbitMQ (opcional)

## 🚀 Cómo ejecutar

### Construcción e inicio
```bash
docker compose up --build -d
```

### Verificar que todo está funcionando
```bash
# Ver logs de todos los servicios
docker compose logs -f

# Acceder al dashboard web
# Abre http://localhost:8080 en tu navegador

# Dashboard de RabbitMQ (opcional)
# http://localhost:15672 (usuario: guest, contraseña: guest)
```

### Detener el sistema
```bash
docker compose down

# Para limpiar volúmenes (perder datos)
docker compose down -v
```

## 📁 Estructura del proyecto

```
.
├── docker-compose.yml           # Orquestación de servicios (6 contenedores)
├── README.md                    # Esta documentación
│
├── producer/
│   ├── Dockerfile              # Imagen Python 3.13-slim
│   ├── producer.py             # Generador de datos meteorológicos
│   └── requirements.txt         # Dependencias: pika, prometheus-client
│
├── consumer/
│   ├── Dockerfile              # Imagen Python 3.13-slim
│   ├── consumer.py             # Validador y orquestador de ingesta
│   └── requirements.txt         # Dependencias: pika, requests, prometheus-client
│
├── web/
│   ├── Dockerfile              # Imagen Python 3.13-slim
│   ├── app.py                  # Backend FastAPI con 6 endpoints
│   ├── requirements.txt         # Dependencias: fastapi, uvicorn, psycopg2-binary
│   └── static/
│       └── index.html          # Frontend interactivo con Chart.js
│
└── init_db/
    └── init_db.sql             # Schema de tablas PostgreSQL
```

## 🏗️ Arquitectura

```
┌─────────────┐
│  Producer   │  (Simula 5 estaciones, ~20-50 msg/2s)
│  Python 🐍  │
└──────┬──────┘
       │ AMQP (durable=true, delivery_mode=2)
       ▼
┌─────────────────────┐
│  RabbitMQ 🐰        │  (exchange: weather, queue: weather_logs)
│  Port 5672 (AMQP)   │
│  Port 15672 (web UI)│
└──────┬──────────────┘
       │ AMQP (prefetch=1, manual ack)
       ▼
┌──────────────────────────┐
│  Consumer 🔄             │  (Valida rangos: T°C, humidity%, pressure, wind)
│  Python 🐍               │  (Reintentos: 3x con backoff)
└────────┬────────┬────────┘
         │        │ HTTP POST 200 OK
         │        ▼
         │    ┌─────────────────────┐
         │    │  Web Backend 🌐     │
         │    │  FastAPI on :80     │
         │    │  6 endpoints:       │
         │    │  - GET /            │
         │    │  - GET /api/logs    │
         │    │  - POST /api/ingest │
         │    │  - GET /api/stats   │
         │    │  - GET /api/alerts  │
         │    │  - GET /api/time... │
         │    └────────┬────────────┘
         │             │
         └─────────────┤
                       │ psycopg2 (connection pool, autocommit)
                       ▼
                ┌─────────────────────┐
                │ PostgreSQL 🐘       │
                │ Port 5432           │
                │ weatherdb           │
                │ Tables:             │
                │ - weather_logs      │
                │ - weather_invalid   │
                └─────────────────────┘

   Web Browser ◄─────────────────────────────────► Web Backend
   (Vanilla JS + Chart.js)                        (Frontend assets)
   - Tables con filtros
   - Gráficos interactivos
   - Alertas toast 🔔
   - Auto-refresh 15s
```

## 🔧 Configuración

### Variables de entorno (docker-compose.yml)

#### Producer
- `PRODUCE_INTERVAL`: Segundos entre ciclos de publicación (default: 2)
- `METRICS_PORT`: Puerto para métricas Prometheus (default: 8000)

#### Consumer
- `METRICS_PORT`: Puerto para métricas Prometheus (default: 8001)
- `RABBITMQ_HOST`: Host del broker (default: rabbitmq)
- `WEB_HOST`: Host del backend (default: web)
- `WEB_PORT`: Puerto del backend (default: 80)

#### Web Backend
- `POSTGRES_HOST`: Host de DB (default: postgres)
- `POSTGRES_DB`: Nombre de BD (default: weatherdb)
- `POSTGRES_USER`: Usuario (default: weather)
- `POSTGRES_PASSWORD`: Contraseña (default: weatherpass)

### Umbrales de alerta (web/app.py)

```python
THRESHOLDS = {
    'temperature_max': 35,      # °C - Alerta si > 35
    'temperature_min': 0,       # °C - Alerta si < 0
    'humidity_max': 85,         # % - Alerta si > 85
    'humidity_min': 20,         # % - Alerta si < 20
    'pressure_max': 1050,       # hPa - Alerta si > 1050
    'pressure_min': 950,        # hPa - Alerta si < 950
    'wind_speed_max': 20,       # m/s - Alerta si > 20
}
```

## 📊 Endpoints API

| Método | Ruta | Descripción |
|--------|------|-------------|
| GET | `/` | Frontend HTML interactivo |
| GET | `/api/health` | Verificar conectividad a DB |
| GET | `/api/logs?limit=100&station_id=...` | Obtener registros con filtros |
| POST | `/api/ingest` | Ingesta de logs desde consumidor |
| GET | `/api/stats?hours=1` | Estadísticas agregadas (min/max/avg) |
| GET | `/api/timeseries?station_id=...&metric=...&minutes=120` | Series temporales para gráficos |
| GET | `/api/alerts?minutes=30` | Detección de violaciones de umbral |

## 🧪 Pruebas manuales

### Ver datos en vivo
```bash
# Logs recientemente insertados
curl http://localhost:8080/api/logs?limit=10

# Alertas activas
curl http://localhost:8080/api/alerts?minutes=60

# Estadísticas por estación
curl http://localhost:8080/api/stats?hours=1

# Series de temperatura para estación-001
curl http://localhost:8080/api/timeseries?station_id=station-001&metric=temperature&minutes=120
```

### Consultar BD directamente (opcional)
```bash
docker compose exec postgres psql -U weather -d weatherdb -c "SELECT COUNT(*) FROM weather_logs;"
```

## 🎯 Validación de datos

El consumidor valida cada mensaje según estos rangos:

| Campo | Rango válido | Unidad |
|-------|--------|--------|
| temperatura | -80 a 60 | °C |
| humedad | 0 a 100 | % |
| presión | 300 a 1100 | hPa |
| velocidad viento | 0 a 400 | m/s |

Valores fuera de rango se almacenan en tabla `weather_invalid` para auditoría.

## 📈 Monitoreo

### Métricas Prometheus (opcionales)
El productor y consumidor exponen métricas en:
- Producer: `http://localhost:8000/metrics`
- Consumer: `http://localhost:8001/metrics`

Métricas disponibles:
- `weather_messages_published_total`: Mensajes publicados
- `weather_messages_publish_failures_total`: Fallos de publicación
- `weather_messages_consumed_total`: Mensajes consumidos
- `weather_messages_invalid_total`: Mensajes inválidos
- `weather_ingest_success_total`: Ingestas exitosas
- `weather_ingest_failure_total`: Fallos de ingesta

## 🔄 Flujo de datos

1. **Producer** → Genera JSON de 5 estaciones cada 2s
2. **RabbitMQ** → Persiste en exchange `weather` → routing a queue `weather_logs`
3. **Consumer** → Lee de cola (prefetch=1) → Valida ranges
4. **Consumer** → Si OK: POST a `/api/ingest` con reintentos (3x)
5. **Web Backend** → Inserta a `weather_logs` (válido) o `weather_invalid` (rechazado)
6. **Frontend** → Fetch cada 15s a `/api/logs`, `/api/alerts`, `/api/stats`
7. **Frontend** → Renderiza tabla, gráficos, toasts de alertas

## 🚨 Manejo de errores

- **Productor reconecta**: Si falla conexión a RabbitMQ (backoff exponencial)
- **Consumidor reconecta**: Si falla RabbitMQ o backend (3 reintentos)
- **Backend tolerante**: Retorna 200 OK para ingesta válida/inválida, 500 si error DB
- **Frontend resiliente**: Auto-refresh reintenta aunque falle fetch anterior

## 📝 Requisitos completados

✅ Productores que publican datos meteorológicos
✅ Cola de mensajes RabbitMQ con enrutamiento
✅ Consumidores con validación y almacenamiento
✅ Base de datos PostgreSQL persistente
✅ **Gráficos interactivos con Chart.js** (temperatura, humedad, presión, viento)
✅ **Alertas en tiempo real** (notificaciones toast cuando se superan umbrales)
✅ **Frontend profesional y atractivo** (gradientes, diseño responsivo, paleta moderna)
✅ **Proyecto organizado y limpio** (solo archivos esenciales)
✅ Docker Compose para orquestación completa
✅ API REST con 6 endpoints

## 🔮 Extensiones posibles

- Agregación histórica (datos por hora/día)
- Exportación a CSV/JSON
- Integración con Grafana/Prometheus
- Autenticación JWT
- WebSockets para push real-time (vs. polling)
- Dead Letter Exchange para mensajes no procesables
- Escalado horizontal con múltiples consumidores

---

**Desarrollo**: Sistema completo listo para producción con todas las características solicitadas en la actividad.
