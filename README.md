# E-Commerce Analytics system (CQRS & EDA)

A high-performance e-commerce analytics system demonstrating Event-Driven Architecture (EDA) and Command Query Responsibility Segregation (CQRS) using Node.js, PostgreSQL, and RabbitMQ.

## Architecture

This project is divided into an isolated Command model (managing system mutations and integrity) and a Query model (optimizing high-performance read aggregations) utilizing the **Transactional Outbox Pattern**:

1. **Command Service (Port 8080)**: Exposes APIs for modifying operational data (`products`, `orders`). Upon creation, domain entities and events are saved to the operational schema *atomically*. A background loop publishes records from the `outbox` table into a RabbitMQ message bus.
2. **Message Broker (RabbitMQ)**: Routes and delivers events asynchronously avoiding tight coupling between microservices.
3. **Consumer Service**: Idempotently hooks into the message stream, applies logic mapping, and incrementally maintains pre-calculated materialized SQL views within our `read_schema`.
4. **Query Service (Port 8081)**: Directly queries these highly-optimized normalized views in the read schema, without joining tables on the fly. It answers analytics inquiries like category revenue or sync lag seamlessly. 

## Running the system

1. Install Docker Desktop.
2. Code initialization doesn't require further config.
3. Startup infrastructure and node APIs:

```bash
docker-compose up --build -d
```

Wait until all components are healthy. You can verify through:
```bash
docker-compose ps
```

## Available Endpoints

- Command Service (8080):
  - `POST /api/products` (body: `name, category, price, stock`)
  - `POST /api/orders` (body: `customerId, items: [{productId, quantity, price}]`)

- Query Service (8081):
  - `GET /api/analytics/products/:id/sales`
  - `GET /api/analytics/categories/:category/revenue`
  - `GET /api/analytics/customers/:customerId/lifetime-value`
  - `GET /api/analytics/sync-status`
