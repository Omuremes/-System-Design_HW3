# -System-Design_HW3
```mermaid
flowchart TD
    %% External Entities
    Client[Client Apps<br>Web / Mobile]
    InternalServices[Internal Services<br>Billing / Posts / Orders]
    
    %% API Layer
    API_GW[API Gateway / Load Balancer]
    
    %% Core Services
    NS[Notification Service]
    PrefCache[(Redis Cache<br>User Prefs & Rate Limits)]
    
    %% Message Broker
    Kafka{Message Broker<br>Kafka / RabbitMQ}
    
    %% Workers
    WorkerInApp[In-App Worker]
    WorkerPush[Push Worker]
    WorkerEmail[Email Worker]
    
    %% Databases
    DB_InApp[(NoSQL DB<br>Cassandra/MongoDB<br>In-App Notifications)]
    DB_SQL[(SQL DB<br>PostgreSQL<br>Users & Prefs)]
    Dedup[(Redis<br>Deduplication)]
    
    %% External Providers
    APNS[APNs / FCM<br>Push Providers]
    SES[SES / SendGrid<br>Email Providers]
    WS[WebSocket Server<br>Real-time In-App]

    %% Flow
    Client -->|1. GET /notifications<br>PUT /preferences| API_GW
    InternalServices -->|2. POST /send| API_GW
    
    API_GW --> NS
    
    NS <-->|3. Check rate limits<br>& preferences| PrefCache
    NS <-->|4. Check Duplicates| Dedup
    NS -->|5. Publish Event| Kafka
    
    Kafka -->|Topic: in-app| WorkerInApp
    Kafka -->|Topic: push| WorkerPush
    Kafka -->|Topic: email| WorkerEmail
    
    WorkerInApp -->|6a. Store| DB_InApp
    WorkerInApp -->|6b. Push real-time| WS
    WS --> Client
    
    WorkerPush -->|7. Send Push| APNS
    APNS -.-> Client
    
    WorkerEmail -->|8. Send Email| SES
    SES -.-> Client
    
    PrefCache -.->|Sync| DB_SQL
```mermaid
