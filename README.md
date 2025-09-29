# 📦 Pub/Sub Assignment — Kafka + Redis + Spring Boot

## 🧠 Assignment Objective

Build an order processing system using the **Publish/Subscribe** model with:
- **Kafka** as the message broker
- **Redis** for idempotency (prevent duplicate processing)
- **Spring Boot** for REST API and consumer logic

---

## 🚀 Technologies Used

| Component       | Description                                      |
|----------------|--------------------------------------------------|
| Spring Boot     | Main framework for building APIs and Kafka consumers |
| Apache Kafka    | Message broker for transmitting order events     |
| Redis           | Stores processed `orderId` to prevent reprocessing |
| Docker & Compose| Manages Kafka, Redis, Zookeeper services         |
| Swagger UI      | Browser-based interface for testing APIs         |

---

## 📬 Processing Flow

1. User submits an order via the `/orders` API
2. The order is published to the Kafka topic `order-events`
3. Two independent subscribers:
   - `PaymentService`: handles payment logic
   - `NotificationService`: sends notifications
4. Each service checks Redis to skip already processed `orderId`
5. If the app restarts → Kafka replays messages → Redis ensures no duplicates

---

## 🧪 How to Run and Test the Application

```bash
# 1. Clone the project and build it

# 2. Start Kafka, Redis, Zookeeper, and Kafdrop using Docker Compose
docker-compose up -d
Access Kafdrop by: http://localhost:9000/

# 3. Test API using Swagger
http://localhost:8089/swagger-ui/index.html
Use the /orders endpoint to submit a sample order:
    {
    "orderId": "order123456",
    "userId": "u001",
    "items": ["itemA", "itemB"],
    "total": 45000
    }

# 4. Check Redis for processed orders:
docker exec -it redis redis-cli
keys *




