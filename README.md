Real-Time System Metrics Pipeline
A high-performance data engineering project that captures system-level metrics (CPU, Memory), streams them through Apache Kafka, and persists them to MongoDB using an optimized batching strategy.

🚀 Key Features
Real-Time Data Streaming: Utilizes KafkaJS to decouple system metric production from data consumption.

Performance-Optimized Batching: Implements a time-based "flush" logic that reduces database write operations by 96% (from 1 write/sec to 2 writes/min).

Fault-Tolerant Architecture: Includes a "guard clause" and buffer-recovery logic to ensure no data is lost during database downtime or empty Kafka cycles.

Modular TypeScript Schema: Features a strictly typed Mongoose schema for consistent metric storage and retrieval.

🛠️ Tech Stack
Backend: Node.js, TypeScript.

Event Streaming: Apache Kafka, Zookeeper.

Database: MongoDB, Mongoose.

Containerization: Docker, Docker Compose.

🏗️ System Architecture
Producer: Captures os.cpus() and os.freemem() every 1 second and sends it to the system-metrics Kafka topic.

Consumer: Listens to the Kafka topic and pushes incoming messages into a global metricsBuffer.

Batcher: Every 30 seconds, the consumer flushes the buffer to MongoDB using insertMany for maximum efficiency.

🚦 Getting Started
Clone the repo: git clone https://github.com/Navneetsinghnegi/pulse_check

Start Infrastructure: docker-compose up -d (Starts Kafka, Zookeeper, and MongoDB).

Install Dependencies: npm install

Run the App: npm run dev