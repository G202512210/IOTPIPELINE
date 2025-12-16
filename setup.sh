#!/bin/bash

# Real-Time IoT Pipeline with Spark Streaming Setup

echo "🚀 Setting up Real-Time IoT Data Pipeline with Spark Streaming..."

# Check prerequisites
if ! command -v docker &> /dev/null; then
    echo "❌ Docker is not installed. Please install Docker first."
    exit 1
fi

if ! docker info &> /dev/null; then
    echo "❌ Docker is not running. Please start Docker Desktop."
    exit 1
fi

echo "📦 Installing Python dependencies..."
pip install -r requirements.txt
pip install -r data-generator/requirements.txt

echo "🐳 Building and starting Docker containers..."
docker-compose down
docker-compose build
docker-compose up -d

echo "⏳ Waiting for services to initialize (60 seconds)..."
sleep 60

echo "🔧 Setting up Kafka topics..."
docker exec kafka kafka-topics --create --topic iot-sensor-data --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
docker exec kafka kafka-topics --create --topic iot-alerts --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
docker exec kafka kafka-topics --list --bootstrap-server localhost:9092

echo "📊 Checking service status..."
echo ""
echo "Service Status:"
echo "---------------"
services=("zookeeper" "kafka" "kafka-ui" "influxdb" "grafana" "spark-master" "spark-worker" "jupyter")

for service in "${services[@]}"; do
    if docker ps --filter "name=$service" --format "{{.Status}}" | grep -q "Up"; then
        echo "✅ $service is running"
    else
        echo "❌ $service is NOT running"
    fi
done

echo ""
echo "📈 Access URLs:"
echo "---------------"
echo "   Kafka UI:        http://localhost:9000"
echo "   InfluxDB UI:     http://localhost:8086 (admin/iotpassword123)"
echo "   Grafana:         http://localhost:3000 (admin/admin)"
echo "   Spark Master UI: http://localhost:8080"
echo "   Spark App UI:    http://localhost:4040"
echo "   Jupyter:         http://localhost:8888"
echo ""
echo "🎯 Next Steps:"
echo "---------------"
echo "1. Start IoT data generator:"
echo "   python data-generator/iot_simulator.py --anomalies"
echo ""
echo "2. Submit Spark streaming job:"
echo "   docker exec spark-master spark-submit \\"
echo "     --master spark://spark-master:7077 \\"
echo "     --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \\"
echo "     /opt/bitnami/spark/apps/spark_processor.py"
echo ""
echo "3. Open Grafana dashboard:"
echo "   http://localhost:3000"
echo ""
echo "4. Monitor data flow:"
echo "   - Kafka UI: http://localhost:9000"
echo "   - Spark UI: http://localhost:4040"
echo ""
echo "🔧 To stop everything: docker-compose down"