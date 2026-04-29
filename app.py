"""
HW3 — Notification System (Simulation)
======================================
This script simulates the architecture described in the README.
Since we cannot spin up real Kafka, Redis, and Cassandra for a simple homework,
we use Python built-in data structures and threads to mock them.

Components mocked:
- API Gateway / Notification Service (Flask)
- Redis Cache (Dictionaries)
- Message Broker / Kafka (Python queues)
- Workers (Python background threads)
- Databases (Dictionaries)
"""

import time
import uuid
import threading
from queue import Queue
from flask import Flask, request, jsonify

app = Flask(__name__)

# ─────────────────────────────────────────────
# MOCK DATABASES & CACHES
# ─────────────────────────────────────────────

# Mock Redis: Deduplication Cache (stores event_id to prevent duplicates)
redis_dedup_cache = set()

# Mock PostgreSQL: User Preferences
# In a real system, this would be cached in Redis and persisted in SQL
user_preferences_db = {
    "u-1": {"email": True, "push": True, "in_app": True},
    "u-2": {"email": False, "push": True, "in_app": True}, # User 2 disabled emails
    "u-3": {"email": False, "push": False, "in_app": True}
}

# Mock Cassandra: In-App Notifications Storage
# Format: { "user_id": [ {notification_dict}, ... ] }
in_app_db = {}


# ─────────────────────────────────────────────
# MOCK MESSAGE BROKER (KAFKA / RABBITMQ)
# ─────────────────────────────────────────────
# We use Python Queues to simulate Kafka topics
queue_email = Queue()
queue_push = Queue()
queue_in_app = Queue()


# ─────────────────────────────────────────────
# WORKERS (Running in background threads)
# ─────────────────────────────────────────────

def email_worker():
    """Simulates a worker consuming from the Email queue and sending via AWS SES."""
    while True:
        job = queue_email.get()
        print(f"[Email Worker] Sending email to {job['user_id']} | Event: {job['event_type']}")
        time.sleep(0.5) # Simulate network delay
        queue_email.task_done()

def push_worker():
    """Simulates a worker consuming from the Push queue and sending via APNs/FCM."""
    while True:
        job = queue_push.get()
        print(f"[Push Worker]  Sending push to {job['user_id']} | Event: {job['event_type']}")
        time.sleep(0.3) # Simulate network delay
        queue_push.task_done()

def in_app_worker():
    """Simulates a worker storing notifications to Cassandra for In-App display."""
    while True:
        job = queue_in_app.get()
        user_id = job["user_id"]
        
        notification_record = {
            "id": str(uuid.uuid4()),
            "message": job["payload"].get("message", "New notification"),
            "is_read": False,
            "created_at": time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())
        }
        
        # Save to our mock Cassandra database
        if user_id not in in_app_db:
            in_app_db[user_id] = []
        # Append to the top (newest first)
        in_app_db[user_id].insert(0, notification_record)
        
        print(f"[In-App Worker] Saved notification for {user_id}")
        queue_in_app.task_done()


# Start background workers
threading.Thread(target=email_worker, daemon=True).start()
threading.Thread(target=push_worker, daemon=True).start()
threading.Thread(target=in_app_worker, daemon=True).start()


# ─────────────────────────────────────────────
# API ENDPOINTS
# ─────────────────────────────────────────────

@app.route("/api/v1/notifications/send", methods=["POST"])
def send_notification():
    """
    Internal API endpoint. Other microservices call this to trigger a notification.
    """
    data = request.get_json()
    
    # 1. Payload Validation
    required_fields = ["event_id", "user_id", "event_type", "payload"]
    if not data or not all(k in data for k in required_fields):
        return jsonify({"error": "Missing required fields"}), 400
        
    event_id = data["event_id"]
    user_id = data["user_id"]
    
    # 2. Deduplication Check (Idempotency)
    if event_id in redis_dedup_cache:
        return jsonify({"status": "ignored", "reason": "Duplicate event_id"}), 200
    redis_dedup_cache.add(event_id)
    
    # 3. Fetch User Preferences
    # Default to everything enabled if user is not in DB
    prefs = user_preferences_db.get(user_id, {"email": True, "push": True, "in_app": True})
    
    # 4. Route to Queues based on preferences
    queued_channels = []
    
    if prefs.get("email"):
        queue_email.put(data)
        queued_channels.append("email")
        
    if prefs.get("push"):
        queue_push.put(data)
        queued_channels.append("push")
        
    if prefs.get("in_app"):
        queue_in_app.put(data)
        queued_channels.append("in_app")
        
    return jsonify({
        "status": "queued", 
        "event_id": event_id,
        "channels": queued_channels
    }), 202


@app.route("/api/v1/users/<user_id>/notifications", methods=["GET"])
def get_in_app_notifications(user_id):
    """
    Client API endpoint. Mobile/Web apps call this to fetch user's notification feed.
    """
    user_notifications = in_app_db.get(user_id, [])
    
    # Simple pagination simulation
    limit = int(request.args.get("limit", 20))
    
    return jsonify({
        "user_id": user_id,
        "notifications": user_notifications[:limit],
        "total": len(user_notifications)
    }), 200


# ─────────────────────────────────────────────
# MAIN (Demo Runner)
# ─────────────────────────────────────────────
if __name__ == "__main__":
    print("="*50)
    print(" Starting Notification System Simulation")
    print("="*50)
    print("API is running on http://localhost:5000")
    print("\nTest with cURL:")
    print('''
curl -X POST http://localhost:5000/api/v1/notifications/send \\
-H "Content-Type: application/json" \\
-d '{"event_id": "evt-001", "user_id": "u-1", "event_type": "ORDER_SHIPPED", "payload": {"message": "Your order has shipped!"}}'
    ''')
    
    # Run the Flask app
    app.run(port=5000, debug=False)