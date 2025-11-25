# Plataforma de Votación Distribuida (Kafka + RabbitMQ)

## Introducción
- Objetivo: registrar votantes elegibles, aceptar votos, procesarlos en tiempo real y publicar resultados globales y regionales.
- Patrón híbrido: Kafka como System of Record y RabbitMQ como System of Action para fanout y ruteo dinámico.

## Arquitectura
- Kafka: `eligible_voters` (compactado), `raw_votes` (compactado), `security_alerts` (normal).
- RabbitMQ: `user_validation_queue` (RPC), `live_results_global` (fanout), `live_results_regional` (topic, `results.*`).
- Microservicios: registro, validación RPC, API de voto, procesador global, rollup regional, detector de bots, archivador, workers de dashboards, servidor de dashboards.

```mermaid
flowchart LR
  subgraph Kafka
    EV[eligible_voters (compact)]
    RV[raw_votes (compact)]
    SA[security_alerts]
  end
  subgraph RabbitMQ
    RPCQ[user_validation_queue]
    GEX[live_results_global (fanout)]
    REX[live_results_regional (topic)]
  end

  VRS[voter_registration_service] --> EV
  UVS[user_validation_service] -. consume .-> EV
  UVS -. RPC server .-> RPCQ
  API[voting_api] -. RPC client .-> RPCQ
  API --> RV
  VP[vote_processor] -. consume .-> RV
  VP -. publish .-> GEX
  RRS[regional_rollup_service] -. consume .-> RV
  RRS -. publish .-> REX
  BDS[bot_detector_service] -. consume .-> RV
  BDS --> SA
  AA[analytics_archiver] -. consume .-> RV
  GDW[global_dashboard_worker] -. consume .-> GEX
  RDW[regional_dashboard_worker] -. consume .-> REX
  GDW -. websocket .-> GDB[global_dashboard.html]
  RDW -. websocket .-> RDB[regional_dashboard.html]
```

## Flujo del voto
```mermaid
sequenceDiagram
  participant C as Cliente
  participant API as voting_api
  participant RPC as user_validation_service
  participant K as Kafka
  participant GP as vote_processor
  participant RR as regional_rollup_service
  participant GEX as live_results_global
  participant REX as live_results_regional
  participant GDW as global_dashboard_worker
  participant RDW as regional_dashboard_worker

  C->>API: POST /vote {user_id,candidate,region,ip}
  API->>RPC: RPC validate(user_id)
  RPC-->>API: {status: valido/invalido}
  alt válido
    API->>K: raw_votes (key=user_id, value)
    K-->>GP: consume raw_votes
    K-->>RR: consume raw_votes
    GP->>GEX: publish totals
    RR->>REX: publish region counts
    GEX-->>GDW: consume
    REX-->>RDW: consume
    GDW-->>C: WS push global
    RDW-->>C: WS push regional
    API-->>C: 200
  else inválido
    API-->>C: 401
  end
```

## Topología RabbitMQ
- `user_validation_queue`: cola RPC durable, servidor `user_validation_service` consume y responde.
- `live_results_global`: exchange `fanout` durable, `vote_processor` publica, `global_dashboard_worker` se suscribe con cola efímera.
- `live_results_regional`: exchange `topic` durable, `regional_rollup_service` publica con `results.<region>`, `regional_dashboard_worker` se suscribe con binding `results.*`.

```mermaid
flowchart TB
  VP[vote_processor] -->|publish JSON| GEX((fanout: live_results_global))
  GDW[global_dashboard_worker] -->|bind queue| GEX
  RRS[regional_rollup_service] -->|publish results.<region>| REX((topic: live_results_regional))
  RDW[regional_dashboard_worker] -->|bind results.*| REX
  API -. RPC client .-> Q[user_validation_queue]
  UVS -. RPC server .-> Q
```

## Contenedores
| Servicio | Rol | Puertos | Redes |
|---|---|---|---|
| zookeeper | Coordina Kafka | 2181 | kafka-net |
| kafka | Broker Kafka | 9092 | kafka-net |
| kafka-init | Crea tópicos | - | kafka-net |
| rabbitmq | Mensajería AMQP | 5672,15672 | rabbit-net |
| voter_registration_service | Publica `eligible_voters` | - | services-net,kafka-net |
| user_validation_service | KTable + RPC Server | - | services-net,kafka-net,rabbit-net |
| voting_api | HTTP + RPC Client + `raw_votes` | 5000 | services-net,kafka-net,rabbit-net |
| vote_processor | Contador global + fanout | - | services-net,kafka-net,rabbit-net |
| regional_rollup_service | Conteo regional + topic | - | services-net,kafka-net,rabbit-net |
| bot_detector_service | Detecta bots + alertas | - | services-net,kafka-net |
| analytics_archiver | Simula data lake | - | services-net,kafka-net |
| global_dashboard_worker | WS server global | 8081 | services-net,rabbit-net |
| regional_dashboard_worker | WS server regional | 8082 | services-net,rabbit-net |
| dashboard_server | Sirve HTML | 8000 | services-net |

## Configuración de Kafka
- `eligible_voters`: `cleanup.policy=compact`, 3 particiones.
- `raw_votes`: `cleanup.policy=compact`, 3 particiones.
- `security_alerts`: política normal.
- Listeners: `PLAINTEXT://kafka:9092`, ZK: `zookeeper:2181`.

## Reconexión automática
- Todos los servicios implementan bucles de reconexión para Kafka y RabbitMQ, con espera gradual ante errores.

## Justificación de diseño
- Kafka como System of Record:
  - Log append-only, compaction para mantener el último estado por key (`user_id` y votos). Alta durabilidad y capacidad de relectura desde el inicio para reconstruir estados.
  - Escala horizontal con particiones y consumidores.
- RabbitMQ como System of Action:
  - Fanout y topic permiten distribuir y enrutar eventos hacia dashboards en tiempo real con baja latencia y flexibilidad de bindings.
  - RPC síncrono para validación de usuarios con respuesta inmediata.

## Operación
- Arranque: `docker compose up --build`.
- Dashboards: `http://localhost:8000/global_dashboard.html` y `http://localhost:8000/regional_dashboard.html`.
- Envío de votos: `POST http://localhost:5000/vote` con JSON `{user_id,candidate,region,ip}`.

