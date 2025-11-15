# Event-Driven Architecture with Kafka & Spring Cloud Stream

A Spring Boot application demonstrating event-driven architecture using Apache Kafka, Kafka Streams, and real-time analytics visualization.

## 🚀 Features

- **Event Publishing**: REST endpoint to publish page view events to Kafka topics
- **Event Consumption**: Consumer that processes events from Kafka
- **Stream Processing**: Kafka Streams for real-time aggregation and windowing
- **Real-time Analytics**: Server-Sent Events (SSE) endpoint for live data streaming
- **Interactive Visualization**: HTML/JavaScript chart using SmoothieChart library

## 📋 Prerequisites

- Java 21
- Docker & Docker Compose (for Kafka)
- Maven 3.9+

## 🛠️ Setup

### 1. Start Kafka Infrastructure

```bash
docker-compose up -d
```

This starts:

- Zookeeper on port `2181`
- Kafka broker on port `9092`

### 2. Run the Application

```bash
./mvnw spring-boot:run
```

The application starts on `http://localhost:8080`

## 📡 API Endpoints

### Publish Event

```http
GET /publish-event?name={eventName}&topic={topicName}
```

**Example:**

```bash
curl "http://localhost:8080/publish-event?name=P1&topic=page-events"
```

### Analytics Stream (SSE)

```http
GET /publish-event/analytics
```

Returns real-time event counts per page (5-second windows)

### Visualization Dashboard

```http
GET /
```

Opens the real-time analytics chart at `http://localhost:8080`

## 🏗️ Architecture

### Components

1. **Supplier** (`pageEventSupplier`): Auto-generates random page events every 10ms
2. **Consumer** (`getEvent`): Logs incoming events from the `users` topic
3. **Kafka Streams** (`kStreamFunction`):
   - Processes events from `page-events` topic
   - Groups by username
   - Counts events in 5-second tumbling windows
   - Stores results in `count-store` state store
   - Outputs to `page-event-counts` topic

### Data Flow

```
pageEventSupplier → page-events → kStreamFunction → page-event-counts
                                          ↓
                                    count-store (state store)
                                          ↓
                                  /analytics endpoint
```

## 🧪 Testing

### Manual Testing

1. **Publish events to `page-events` topic:**

   ```bash
   curl "http://localhost:8080/publish-event?name=P1&topic=page-events"
   curl "http://localhost:8080/publish-event?name=P2&topic=page-events"
   ```

2. **View real-time analytics:**

   - Open `http://localhost:8080` in your browser
   - Watch the live chart update as events are processed

3. **Check consumer logs:**
   ```bash
   # Events published to 'users' topic will appear in console
   curl "http://localhost:8080/publish-event?name=TestEvent&topic=users"
   ```

## 📦 Key Dependencies

- Spring Boot 3.5.7
- Spring Cloud Stream 2025.0.0
- Apache Kafka Streams
- Spring Kafka
- Lombok

## ⚙️ Configuration

Key settings in application.yaml:

```yaml
spring:
  cloud:
    function:
      definition: pageEventSupplier;kStreamFunction;getEvent
    stream:
      kafka:
        binder:
          brokers: localhost:9092
          application-id: page-events-streams
```

## 🔍 Kafka Topics

- `page-events`: Raw page view events
- `page-event-counts`: Aggregated event counts
- `users`: Custom events from manual publishing

## 📊 PageEvent Structure

```java
public record PageEvent(
    Long pageId,
    String username,
    Date timestamp,
    Long duration
)
```

## 🛑 Stopping the Application

```bash
# Stop Spring Boot app: Ctrl+C

# Stop Kafka infrastructure
docker-compose down
```
