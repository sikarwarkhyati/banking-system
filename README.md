# Banking System

Microservices-based banking platform built with Spring Boot, Spring Cloud Gateway, Kafka, Redis, and PostgreSQL/MySQL.

## Services

- **account-service** – account management and balance operations
- **transaction-service** – transfers, OTP verification, fraud checks
- **payment-service** – Razorpay-style payment orders and webhooks
- **fraud-detection-service** – fraud analysis
- **notification-service** – email/SMS alerts via Kafka events
- **api-gateway-service** – routing and cross-cutting concerns

## Tech Stack

- Java 17, Spring Boot, Spring Cloud Gateway (MVC)
- Apache Kafka, Redis
- Spring Data JPA
- Maven

## Running

Start infrastructure (Kafka, Redis, DB), then run each service with `mvnw spring-boot:run`. Gateway runs on port 8080.

## Ports

- Gateway: 8080
- Account: 8081
- Payment: 8082
- Transaction: 8083
- Fraud: 8084
- Notification: 8085
