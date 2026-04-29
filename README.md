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
```mermaid

Scalable Notification System
1. System Overview
This project outlines the architecture for a large-scale, highly available notification system capable of sending push notifications, emails, and in-app messages. It is designed to handle 20 million Daily Active Users (DAU) and 100 million notifications per day smoothly, absorbing traffic spikes using an asynchronous event-driven architecture.

2. Architecture Diagram
(Insert your exported Excalidraw image or Mermaid diagram here)

Core Flow:

Trigger: Internal microservices (e.g., Order Service, Comment Service) send a notification event to the API Gateway.

Processing: The Notification Service validates the payload, checks user preferences (from Redis Cache), applies rate limiting, and checks for duplicates.

Queueing: Valid notifications are routed to specific message queues (Kafka topics) based on the channel (Email, Push, In-App).

Delivery: Dedicated workers consume messages from the queues and interact with third-party providers (APNs/FCM for push, SendGrid/SES for email) or store them in a NoSQL database for in-app display.

3. API Design
3.1. Send Notification (Internal API)
Used by other backend services to trigger a notification.

Endpoint: POST /api/v1/notifications/send

Request:

JSON
{
  "event_id": "req-12345-abc",
  "user_id": "u-9876",
  "event_type": "ORDER_SHIPPED",
  "payload": {
    "order_id": "10023",
    "tracking_url": "https://..."
  }
}
Response (202 Accepted): {"status": "queued", "message_id": "msg-xyz"}

3.2. Get In-App Notifications (Client API)
Used by web/mobile clients to fetch notification history.

Endpoint: GET /api/v1/users/{user_id}/notifications?limit=20&offset=0

Response (200 OK):

JSON
{
  "notifications": [
    {
      "id": "notif-111",
      "message": "Your order #10023 has shipped!",
      "is_read": false,
      "created_at": "2026-04-29T10:00:00Z"
    }
  ],
  "next_offset": 20
}
4. Data Model
We use a polyglot persistence approach:

4.1. In-App Notifications (NoSQL - Cassandra or MongoDB)
Why NoSQL? Notifications are append-heavy (high write volume) and rarely updated (mostly just flipping is_read to true). Cassandra offers massive write scalability.

Table: user_notifications

Partition Key: user_id (Ensures all notifications for a single user live on the same node for fast retrieval).

Clustering Key: created_at DESC (Sorts notifications by time automatically).

Fields: notification_id (UUID), user_id (String), message (Text), is_read (Boolean), created_at (Timestamp).

4.2. User Preferences (SQL - PostgreSQL)
Why SQL? User settings are highly structured, updated occasionally, and require strong consistency.

Table: user_preferences

Primary Key: user_id

Fields: user_id, email_enabled (Bool), push_enabled (Bool), muted_categories (JSON/Array).

5. Scaling Strategy
Stateless API Layer: The Notification Service is completely stateless. We can scale it horizontally by adding more instances behind the Load Balancer to handle traffic spikes.

Message Broker (Kafka): Acts as a shock absorber. If a massive spike occurs (e.g., breaking news push to all 20M users), Kafka buffers the messages. Workers will process them at their maximum capacity without crashing the system.

Database Sharding: Cassandra natively distributes data across nodes using Consistent Hashing based on the user_id partition key. This allows the database to scale infinitely as the user base grows.

Caching: User preferences and device tokens are cached in Redis to prevent overloading the PostgreSQL database on every single notification request.

6. Reliability & Failures
Retry Mechanism: If an external provider (like Apple APNs or SendGrid) goes down or times out, the Worker will implement an Exponential Backoff retry strategy.

Dead Letter Queue (DLQ): If a notification fails after X retries, it is sent to a DLQ for manual inspection or later reprocessing.

Deduplication: We use a Redis cache to store event_id with an expiration (TTL) of 24 hours. Before sending, the Notification Service checks if the event_id already exists. If yes, it drops the duplicate.

Rate Limiting: A Redis-based Token Bucket algorithm prevents spamming users. If a system tries to send 50 identical emails to a user in a minute, the rate limiter blocks it.

7. Tradeoffs
Async (Queues) vs. Sync (Direct API Calls):

Decision: Asynchronous processing via Kafka.

Tradeoff: We sacrifice immediate consistency and ultra-low latency for high availability and fault tolerance. The sender gets a "202 Accepted" immediately, but the actual delivery might happen milliseconds or seconds later. This prevents external API slowness from bringing down our internal services.

NoSQL (Cassandra) vs. Relational DB (PostgreSQL) for Notifications:

Decision: Cassandra for storing in-app notifications.

Tradeoff: We lose ACID transactions and complex JOIN capabilities. However, we gain the ability to handle tens of thousands of writes per second effortlessly, which is critical for an append-heavy system like notifications.

At-Least-Once vs. Exactly-Once Delivery:

Decision: At-Least-Once delivery semantics with IDempotency checks.

Tradeoff: Achieving true "Exactly-Once" in distributed systems is extremely slow and expensive. We use "At-Least-Once" to ensure no notifications are lost, and we rely on the Redis deduplication layer (idempotency keys) to drop duplicates, trading slight system complexity for high throughput.
    
    WorkerEmail -->|8. Send Email| SES
    SES -.-> Client
    
    PrefCache -.->|Sync| DB_SQL

