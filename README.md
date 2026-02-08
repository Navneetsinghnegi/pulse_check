# 🛰️ PulseCheck | Real-Time Metrics Pipeline

![NodeJS](https://img.shields.io/badge/Node.js-339933?style=for-the-badge&logo=nodedotjs&logoColor=white)
![TypeScript](https://img.shields.io/badge/TypeScript-007ACC?style=for-the-badge&logo=typescript&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-000?style=for-the-badge&logo=apachekafka&logoColor=white)
![MongoDB](https://img.shields.io/badge/MongoDB-4EA94B?style=for-the-badge&logo=mongodb&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-2496ED?style=for-the-badge&logo=docker&logoColor=white)

A high-performance data engineering pipeline designed to monitor system-level health (CPU & Memory) in real-time. This project demonstrates the use of **Apache Kafka** for decoupled event streaming and **MongoDB** for persistent storage using optimized batching techniques.

## 🚀 Key Features

* **Real-Time Data Streaming**: Leverages **KafkaJS** to decouple the metrics producer from the database consumer, ensuring high availability.
* **Optimized Database Batching**: Implements a 30-second "flush" logic using `insertMany`, reducing database write operations from **3,600 to 120 per hour** (a 96% reduction).
* **Fault-Tolerant Logic**: Includes guard clauses and buffer-recovery logic to ensure no data is lost during database outages.
* **Type-Safe Architecture**: Uses a modular **TypeScript** schema for Mongoose to ensure consistent metric storage.

## 🏗️ System Architecture

1.  **Producer**: Interrogates `os.cpus()` and `os.freemem()` every **1 second** and streams results to a Kafka topic.
2.  **Consumer**: Subscribes to the Kafka topic and manages an in-memory **Metrics Buffer**.
3.  **Batcher**: Every **30 seconds**, the consumer flushes the accumulated buffer to MongoDB in a single, high-efficiency operation.

## 🛠️ Tech Stack

* **Runtime**: Node.js (TypeScript)
* **Message Broker**: Apache Kafka & Zookeeper
* **Database**: MongoDB via Mongoose
* **Infrastructure**: Docker & Docker Compose

## 🚦 Getting Started

### 1. Prerequisites
Ensure you have **Docker** and **Node.js** installed.

### 2. Installation
```bash
# Clone the repository
git clone [https://github.com/Navneetsinghnegi/pulse_check](https://github.com/Navneetsinghnegi/pulse_check)

# Install dependencies
npm install

#Run the application
npm run dev

# Start the Docker infrastructure
docker-compose up -d
