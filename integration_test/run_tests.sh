#!/bin/bash

set -e

cd "$(dirname "$0")"

echo "Building JAR..."
podman run --rm -v $(pwd)/..:/usr/src/mymaven -w /usr/src/mymaven docker.io/library/maven:3.9-eclipse-temurin-17 mvn clean package -DskipTests

echo "Generating certificates..."
./generate_certs.sh

echo "Starting Kafka container..."
podman-compose down -v || true
podman-compose up -d

echo "Waiting for Kafka to be ready..."
sleep 10
for i in {1..20}; do
    if podman logs kafka-auth-test 2>&1 | grep -q "Kafka Server started"; then
        echo "Kafka is ready!"
        break
    fi
    echo "Waiting for Kafka..."
    sleep 2
done

echo "Running tests in Podman container..."
podman run --rm --network host -v $(pwd):/tests -w /tests docker.io/library/python:3.10-slim bash -c "pip install pytest confluent-kafka && pytest test_integration.py -v"

echo "Tests passed! Tearing down..."
podman-compose down -v
