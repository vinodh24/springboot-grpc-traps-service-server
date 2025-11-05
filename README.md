# 🚀 Spring Boot gRPC Trap Notification Service

A high-performance **Spring Boot microservice** designed to handle massive volumes of SNMP trap notifications using **gRPC streaming** for low-latency inter-service communication and **MongoDB** for audit persistence.

---

## 🏗️ Architecture Overview

This service is part of a microservices ecosystem that includes:

- **Spring Boot 3** — Core microservice framework
- **gRPC** — For efficient inter-service streaming communication
- **Spring Data MongoDB** — To persist audit and notification data
- **Spring Cloud Stack** — Includes Eureka, Feign Client, Zuul, Resilience4j for service discovery and resiliency
- **Docker & Kubernetes** — For containerized deployment and orchestration
- **Swagger / OpenAPI** — For REST API documentation (where applicable)

---

## ⚙️ Core Modules Implemented

✅ **Discovery & Command Execution Modules**  
✅ **Spring Data JPA for relational persistence**  
✅ **Request/Response validation** using JSON Schema  
✅ **Centralized Audits** via Spring Data MongoDB  
✅ **Zuul API Gateway**, **Eureka Server**, **Feign Client**, and **Resilience4j** for inter-service communication and fault tolerance  
✅ **Swagger UI** for API documentation  
✅ **Docker image build** and **Kubernetes deployment descriptors**  
✅ **gRPC-based streaming** for SNMP trap ingestion

---

## 🔌 gRPC Implementation

The gRPC layer allows **high-throughput, bidirectional communication** between services.

### **Service Definition (`notification.proto`)**

🧰 Run Locally
1️⃣ Start MongoDB
docker run -d --name mongo-db -p 27017:27017 -v mongo-data:/data/db mongo:latest

🔧 Ways to Trigger Different Error Scenarios
1️⃣ Validation Error (Already Working)

Send an empty deviceId:

grpcurl -plaintext -d '{"deviceId": "", "oid": "1.3.6.1.4.1", "value": "Temp=42", "timestamp": "2025-11-04T22:00:00Z"}' \
localhost:9090 com.vinodh.NotificationService/StreamNotifications


Expected Output:

{
"success": false,
"message": "Device ID is required",
"errorCode": "VALIDATION_ERROR"
}

2️⃣ Internal Error (Force a Runtime Exception)

You can make the processor fail artificially, for example by sending a special OID that your service intentionally treats as an error.

Modify your service slightly:

if ("1.3.6.1.4.1.ERROR".equals(request.getOid())) {
throw new RuntimeException("Simulated database failure");
}


Now test:

grpcurl -plaintext -d '{"deviceId": "R1", "oid": "1.3.6.1.4.1.ERROR", "value": "Temp=99", "timestamp": "2025-11-04T22:00:00Z"}' \
localhost:9090 com.vinodh.NotificationService/StreamNotifications


Expected log:

💥 Internal error for deviceId=R1: Simulated database failure


Expected response:
gRPC error — INTERNAL: Internal server error: Simulated database failure

## 🚀 Performance Benchmark — Virtual Threads vs Standard Threads

We benchmarked our **gRPC SNMP Notification Service** using the `ghz` load testing tool.

### 🧪 Command Used
```bash
ghz.exe --insecure ^
--proto "C:\\Users\\vinodh.sangavaram\\OneDrive - VCTI\\Desktop\\grpc-example\\springboot-grpc-traps-service-server\\src\\main\\proto\\notification.proto" ^
--call NotificationService.StreamNotifications ^
-d "{\"deviceId\":\"device-001\", \"oid\":\"1.3.6.1.4.1\", \"value\":\"Temp=42\", \"timestamp\":\"2025-11-04T22:00:00Z\"}" ^
-c 10 -n 100 ^
--timeout 30s ^
localhost:9090

ghz.exe --insecure --proto "C:\\Users\\vinodh.sangavaram\\OneDrive - VCTI\\Desktop\\grpc-example\\springboot-grpc-traps-service-server\\src\\main\\proto\\notification.proto" --call NotificationService.StreamNotifications -d "{\"deviceId\":\"device-001\", \"oid\":\"1.3.6.1.4.1\", \"value\":\"Temp=42\", \"timestamp\":\"2025-11-04T22:00:00Z\"}" -c 10 -n 100 --timeout 30s localhost:9090

📊 Results Comparison
Metric	Before (Normal Threads)	After (Virtual Threads)	Improvement
⏱️ Total Time	270.33 s	1.97 s	~135× faster
⚡ Requests/sec	0.37	50.65	🚀 Huge gain
🕒 Avg Latency	27.03 s	195.92 ms	✅ Non-blocking
📡 Status	10 OK / 90 Timeout	100 OK	✅ Stable stream

```


```proto
syntax = "proto3";

option java_multiple_files = true;
option java_package = "com.vinodh";
option java_outer_classname = "NotificationProto";

service NotificationService {
  rpc StreamNotifications (stream SNMPNotification) returns (stream ProcessStatus);
}

message SNMPNotification {
  string deviceId = 1;
  string oid = 2;
  string value = 3;
  string timestamp = 4;
}

message ProcessStatus {
  bool success = 1;
  string message = 2;
  string errorCode = 3;
}

