🌐 Wikipedia Big Data Pipeline

<p align="center">
  <strong>Real-Time Streaming &amp; Raw Data Processing</strong><br>
  An End-to-End Big Data Engineering Project
</p>

--> System Architecture

<p align="center">
  <img src="images/architecture.webp.jpeg" alt="Wikipedia Data Pipeline Architecture" width="100%">
</p>

--> Project Overview

An end-to-end Big Data Engineering pipeline that collects real-time events from Wikimedia EventStreams, processes incoming data, and stores raw events in Hadoop HDFS.

The project combines real-time streaming, distributed processing, storage, and monitoring in a Docker-based environment.

--> Technology Stack

<table>
  <thead>
    <tr>
      <th>Technology</th>
      <th>Role</th>
    </tr>
  </thead>
  <tbody>
    <tr><td>Python</td><td>Collects and publishes Wikipedia events</td></tr>
    <tr><td>Apache Kafka</td><td>Message broker and event streaming</td></tr>
    <tr><td>Apache Spark</td><td>Real-time stream processing</td></tr>
    <tr><td>Apache Flume</td><td>Transfers raw events to HDFS</td></tr>
    <tr><td>Hadoop HDFS</td><td>Distributed raw data storage</td></tr>
    <tr><td>InfluxDB</td><td>Time-series metrics storage</td></tr>
    <tr><td>Grafana</td><td>Monitoring and visualization</td></tr>
    <tr><td>Docker</td><td>Containerization</td></tr>
    <tr><td>Docker Compose</td><td>Service orchestration</td></tr>
  </tbody>
</table>

--> Data Pipeline

Real-Time Streaming Path

<table>
  <thead>
    <tr>
      <th>#</th>
      <th>Component</th>
      <th>Description</th>
    </tr>
  </thead>
  <tbody>
    <tr><td>1</td><td>Wikimedia EventStreams</td><td>Provides live Wikipedia events</td></tr>
    <tr><td>2</td><td>Python Producer</td><td>Collects events and publishes JSON messages</td></tr>
    <tr><td>3</td><td>Apache Kafka</td><td>Receives events in <code>wiki-recent-changes</code></td></tr>
    <tr><td>4</td><td>Apache Spark</td><td>Processes events using Structured Streaming</td></tr>
    <tr><td>5</td><td>InfluxDB</td><td>Stores real-time metrics</td></tr>
    <tr><td>6</td><td>Grafana</td><td>Visualizes metrics in dashboards</td></tr>
  </tbody>
</table>

Raw Data Storage Path

<table>
  <thead>
    <tr>
      <th>#</th>
      <th>Component</th>
      <th>Description</th>
    </tr>
  </thead>
  <tbody>
    <tr><td>1</td><td>Apache Kafka</td><td>Provides the incoming event stream</td></tr>
    <tr><td>2</td><td>Apache Flume</td><td>Consumes events through a Kafka Source</td></tr>
    <tr><td>3</td><td>Memory Channel</td><td>Temporarily buffers events</td></tr>
    <tr><td>4</td><td>HDFS Sink</td><td>Writes raw events to HDFS</td></tr>
    <tr><td>5</td><td>Hadoop HDFS</td><td>Stores raw data</td></tr>
  </tbody>
</table>

📊 Monitoring Interfaces

<table>
  <thead>
    <tr>
      <th>Service</th>
      <th>URL</th>
    </tr>
  </thead>
  <tbody>
    <tr><td>Kafka UI</td><td><a href="http://localhost:8081">http://localhost:8081</a></td></tr>
    <tr><td>Spark Master UI</td><td><a href="http://localhost:8082">http://localhost:8082</a></td></tr>
    <tr><td>Spark Worker UI</td><td><a href="http://localhost:8083">http://localhost:8083</a></td></tr>
    <tr><td>InfluxDB</td><td><a href="http://localhost:8086">http://localhost:8086</a></td></tr>
    <tr><td>Grafana</td><td><a href="http://localhost:3000">http://localhost:3000</a></td></tr>
    <tr><td>HDFS NameNode UI</td><td><a href="http://localhost:9871">http://localhost:9871</a></td></tr>
  </tbody>
</table>

--> Key Features

<table>
  <thead>
    <tr>
      <th>Feature</th>
      <th>Description</th>
    </tr>
  </thead>
  <tbody>
    <tr><td>Real-Time Ingestion</td><td>Collects live events from Wikimedia</td></tr>
    <tr><td>Event Streaming</td><td>Distributes events using Kafka</td></tr>
    <tr><td>Stream Processing</td><td>Processes events with Spark Structured Streaming</td></tr>
    <tr><td>Raw Data Ingestion</td><td>Transfers events using Apache Flume</td></tr>
    <tr><td>Distributed Storage</td><td>Stores raw events in Hadoop HDFS</td></tr>
    <tr><td>Metrics Storage</td><td>Stores time-series data in InfluxDB</td></tr>
    <tr><td>Visualization</td><td>Monitors pipeline metrics using Grafana</td></tr>
    <tr><td>Containerization</td><td>Runs services using Docker Compose</td></tr>
  </tbody>
</table>

--> Getting Started

Follow these steps to run the Wikipedia Big Data Pipeline locally.

 Prerequisites

- Docker Desktop
- Git

 1. Clone the Repository

```bash
git clone https://github.com/AyaYasser9/wikipedia-big-data-pipeline.git
cd wikipedia-big-data-pipeline
```

 2. Start the Pipeline

```bash
docker compose --profile streaming --profile batch up -d --build
```

 3. Check Running Services

```bash
docker compose ps
```

 4. Verify Data Ingestion

Check incoming Kafka events:

```bash
docker exec wiki-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:19092 --topic wiki-recent-changes --max-messages 5
```

Check stored data in HDFS:

```bash
docker exec wiki-namenode hdfs dfs -ls -R /wiki
```

 5. Monitor the Pipeline

View logs for all services:

```bash
docker compose logs -f
```

View logs for a specific service:

```bash
docker compose logs -f wiki-producer
```

 6. Access the Services

| Service | URL |
|:--|:--|
| Kafka UI | http://localhost:8081 |
| Spark Master | http://localhost:8082 |
| Spark Worker | http://localhost:8083 |
| InfluxDB | http://localhost:8086 |
| Grafana | http://localhost:3000 |
| HDFS NameNode | http://localhost:9871 |

 7. Stop the Pipeline

```bash
docker compose stop
```
📁 Project Structure

```
wikipedia-big-data-pipeline/
│
├── producer/
│   ├── Dockerfile
│   ├── producer.py
│   └── requirements.txt
│
├── spark/
│   ├── Dockerfile
│   ├── spark_streaming.py
│   └── submit.sh
│
├── flume/
│   ├── Dockerfile
│   ├── flume-env.sh
│   └── flume.conf
│
├── hdfs/
│   ├── core-site.xml
│   └── hdfs-site.xml
│
├── images/
│   └── architecture.webp.jpeg
│
├── docker-compose.yml
├── .gitignore
└── README.md
```
--> Data Source

This project uses the **Wikimedia Recent Changes EventStream** as its primary data source.

It provides real-time events generated by edits and updates across Wikimedia projects, including Wikipedia.

These events are continuously collected by the Python Producer and sent to Apache Kafka for further processing and storage.

**Official Source:** [Wikimedia Recent Changes EventStream](https://stream.wikimedia.org/v2/stream/recentchange)

--> Configuration & Security

Environment variables are stored locally in .env.

Credentials are excluded from version control.

Docker Compose manages the project services.

--> Project Objective

To demonstrate an end-to-end Big Data Engineering workflow combining real-time event ingestion, distributed streaming, stream processing, raw data storage, and monitoring using open-source technologies.