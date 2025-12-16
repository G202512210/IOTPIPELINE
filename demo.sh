
## **11. Demo Script (`demo.sh`)**

```bash

echo "========================================="
echo "🚀 IOT DATA PIPELINE DEMO WITH SPARK"
echo "========================================="

echo ""
echo "1. Starting all services..."
docker-compose up -d
sleep 30

echo ""
echo "2. Creating Kafka topics..."
docker exec kafka kafka-topics --create --topic iot-sensor-data --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
docker exec kafka kafka-topics --list --bootstrap-server localhost:9092

echo ""
echo "3. Starting IoT data generator in background..."
python data-generator/iot_simulator.py --anomalies --duration 300 &
GENERATOR_PID=$!
sleep 5

echo ""
echo "4. Submitting Spark streaming job..."
docker exec spark-master spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
  /opt/bitnami/spark/apps/spark_processor.py &
SPARK_PID=$!
sleep 10

echo ""
echo "5. Checking data flow..."
echo "   Kafka messages:"
docker exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic iot-sensor-data --max-messages 5 --timeout-ms 5000

echo ""
echo "6. Access URLs:"
echo "   - Grafana Dashboard: http://localhost:3000"
echo "   - Kafka UI: http://localhost:9000"
echo "   - Spark UI: http://localhost:4040"
echo "   - InfluxDB: http://localhost:8086"
echo ""
echo "7. Demo will run for 5 minutes..."
echo "   Press Ctrl+C to stop early"

sleep 300

echo ""
echo "8. Stopping demo..."
kill $GENERATOR_PID 2>/dev/null
kill $SPARK_PID 2>/dev/null
docker-compose down

echo ""
echo "✅ Demo completed!"
echo "========================================="