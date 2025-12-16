import json
import time
import random
import uuid
from datetime import datetime, timezone, timedelta
from confluent_kafka import Producer
import logging
import argparse
import sys
import numpy as np
from dataclasses import dataclass, asdict
from typing import Dict, Any, List
import threading

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

@dataclass
class SensorConfig:
    """Sensor configuration"""
    sensor_id: str
    sensor_type: str
    location: str
    unit: str
    min_value: float
    max_value: float
    mean_value: float
    std_dev: float
    drift_rate: float = 0.0
    seasonal_amplitude: float = 0.0

class IndustrialIoTSimulator:
    """Industrial IoT sensor data simulator with realistic patterns"""
    
    def __init__(self, kafka_broker: str = 'localhost:29092'):
        self.kafka_broker = kafka_broker
        self.producer = self._create_kafka_producer()
        self.sensors = self._create_sensor_configs()
        self.running = False
        self.start_time = datetime.now(timezone.utc)
        
    def _create_kafka_producer(self) -> Producer:
        """Create Kafka producer"""
        config = {
            'bootstrap.servers': self.kafka_broker,
            'client.id': 'iot-simulator',
            'acks': 'all',
            'retries': 3,
            'compression.type': 'snappy'
        }
        return Producer(config)
    
    def _create_sensor_configs(self) -> List[SensorConfig]:
        """Create realistic industrial sensor configurations"""
        sensors = []
        
        # Temperature sensors
        sensors.append(SensorConfig(
            sensor_id="temp_001",
            sensor_type="temperature",
            location="server_room_a",
            unit="°C",
            min_value=18.0,
            max_value=28.0,
            mean_value=23.0,
            std_dev=1.5,
            seasonal_amplitude=2.0
        ))
        
        sensors.append(SensorConfig(
            sensor_id="temp_002",
            sensor_type="temperature",
            location="production_line",
            unit="°C",
            min_value=20.0,
            max_value=35.0,
            mean_value=27.5,
            std_dev=2.0,
            drift_rate=0.01
        ))
        
        # Humidity sensors
        sensors.append(SensorConfig(
            sensor_id="hum_001",
            sensor_type="humidity",
            location="clean_room",
            unit="%",
            min_value=40.0,
            max_value=60.0,
            mean_value=50.0,
            std_dev=3.0
        ))
        
        # Pressure sensors
        sensors.append(SensorConfig(
            sensor_id="press_001",
            sensor_type="pressure",
            location="compressor_unit",
            unit="PSI",
            min_value=80.0,
            max_value=120.0,
            mean_value=100.0,
            std_dev=5.0
        ))
        
        # Vibration sensors
        sensors.append(SensorConfig(
            sensor_id="vib_001",
            sensor_type="vibration",
            location="motor_assembly",
            unit="mm/s",
            min_value=0.1,
            max_value=10.0,
            mean_value=2.5,
            std_dev=1.0
        ))
        
        # Power consumption
        sensors.append(SensorConfig(
            sensor_id="power_001",
            sensor_type="power",
            location="main_panel",
            unit="kW",
            min_value=50.0,
            max_value=200.0,
            mean_value=125.0,
            std_dev=25.0,
            seasonal_amplitude=30.0
        ))
        
        # Flow rate
        sensors.append(SensorConfig(
            sensor_id="flow_001",
            sensor_type="flow",
            location="cooling_system",
            unit="L/min",
            min_value=10.0,
            max_value=50.0,
            mean_value=30.0,
            std_dev=5.0
        ))
        
        return sensors
    
    def _generate_sensor_value(self, sensor: SensorConfig, timestamp: datetime) -> float:
        """Generate realistic sensor value with patterns"""
        # Base value with Gaussian noise
        base_value = random.gauss(sensor.mean_value, sensor.std_dev)
        
        # Apply daily seasonality (24-hour cycle)
        hour_of_day = timestamp.hour + timestamp.minute / 60.0
        seasonal_factor = sensor.seasonal_amplitude * np.sin(2 * np.pi * hour_of_day / 24)
        
        # Apply linear drift over time (use a reference date that's timezone-aware)
        reference_date = datetime(2024, 1, 1, tzinfo=timezone.utc)
        days_running = (timestamp - reference_date).days
        drift = sensor.drift_rate * days_running
        
        # Add some random spikes (5% chance)
        if random.random() < 0.05:
            spike = random.uniform(2, 5) * sensor.std_dev
            if random.random() < 0.5:
                base_value += spike
            else:
                base_value -= spike
        
        # Calculate final value with bounds
        final_value = base_value + seasonal_factor + drift
        
        # Ensure within bounds
        final_value = max(sensor.min_value, min(sensor.max_value, final_value))
        
        return round(final_value, 2)
    
    def _determine_status(self, sensor_type: str, value: float, sensor: SensorConfig) -> str:
        """Determine sensor status based on value"""
        if sensor_type == "temperature":
            if value > sensor.max_value * 0.9:
                return "critical"
            elif value > sensor.mean_value + 2 * sensor.std_dev:
                return "warning"
            elif value < sensor.mean_value - 2 * sensor.std_dev:
                return "warning"
        
        elif sensor_type == "vibration":
            if value > 7.0:
                return "critical"
            elif value > 5.0:
                return "warning"
        
        elif sensor_type == "power":
            if value > 180.0:
                return "critical"
            elif value > 160.0:
                return "warning"
        
        return "normal"
    
    def generate_sensor_data(self, sensor: SensorConfig) -> Dict[str, Any]:
        """Generate complete sensor data packet"""
        timestamp = datetime.now(timezone.utc)
        value = self._generate_sensor_value(sensor, timestamp)
        status = self._determine_status(sensor.sensor_type, value, sensor)
        
        # Calculate remaining useful life (simulated)
        if sensor.sensor_type == "vibration":
            rul = max(0, 100 - (value * 10))
        else:
            rul = random.uniform(80, 100)
        
        return {
            "sensor_id": sensor.sensor_id,
            "timestamp": timestamp.isoformat(),
            "sensor_type": sensor.sensor_type,
            "location": sensor.location,
            "value": value,
            "unit": sensor.unit,
            "status": status,
            "metadata": {
                "model": f"{sensor.sensor_type.upper()}-3000",
                "manufacturer": "IoTech Industries",
                "firmware_version": "2.1.4",
                "calibration_date": "2024-01-15"
            },
            "health_metrics": {
                "battery_level": round(random.uniform(75, 100), 1),
                "signal_strength": random.randint(-70, -40),
                "uptime_hours": random.randint(100, 5000),
                "remaining_useful_life": round(rul, 1)
            },
            "quality_metrics": {
                "confidence_score": round(random.uniform(0.85, 0.99), 3),
                "calibration_status": "valid" if random.random() > 0.05 else "needs_calibration",
                "last_maintenance": (timestamp - timedelta(days=random.randint(1, 30))).isoformat()
            }
        }
    
    def delivery_report(self, err, msg):
        """Callback for message delivery reports"""
        if err is not None:
            logger.error(f'Message delivery failed: {err}')
        else:
            logger.debug(f'Message delivered to {msg.topic()} [{msg.partition()}]')
    
    def send_to_kafka(self, data: Dict[str, Any], topic: str = "iot-sensor-data"):
        """Send sensor data to Kafka"""
        try:
            # Convert to JSON
            json_data = json.dumps(data, default=str)
            
            # Send to Kafka
            self.producer.produce(
                topic=topic,
                key=data["sensor_id"].encode('utf-8'),
                value=json_data.encode('utf-8'),
                callback=self.delivery_report
            )
            
            # Poll for delivery reports
            self.producer.poll(0)
            
        except Exception as e:
            logger.error(f"Failed to send data to Kafka: {e}")
    
    def run_simulation(self, interval: float = 1.0, duration: int = None):
        """Run the simulation"""
        self.running = True
        
        logger.info(f"Starting IoT simulation. Interval: {interval}s")
        logger.info(f"Generating data for {len(self.sensors)} sensors")
        
        start_time = time.time()
        message_count = 0
        
        try:
            while self.running:
                if duration and (time.time() - start_time) > duration:
                    logger.info(f"Simulation completed after {duration} seconds")
                    break
                
                # Generate and send data for all sensors
                for sensor in self.sensors:
                    data = self.generate_sensor_data(sensor)
                    self.send_to_kafka(data)
                    message_count += 1
                
                # Log progress every 10 seconds
                if message_count % (len(self.sensors) * 10) == 0:
                    logger.info(f"Sent {message_count} messages")
                    # Show sample data
                    sample_data = self.generate_sensor_data(self.sensors[0])
                    logger.info(f"Sample: {sample_data['sensor_id']} = {sample_data['value']} {sample_data['unit']} ({sample_data['status']})")
                
                time.sleep(interval)
                
        except KeyboardInterrupt:
            logger.info("Simulation stopped by user")
        except Exception as e:
            logger.error(f"Simulation error: {e}")
        finally:
            self.running = False
            self.producer.flush()
            logger.info(f"Total messages sent: {message_count}")
    
    def run_with_anomalies(self, interval: float = 1.0, anomaly_interval: int = 30):
        """Run simulation with periodic anomalies"""
        anomaly_counter = 0
        
        def inject_anomaly():
            """Inject an anomaly into a random sensor"""
            if self.sensors:
                sensor = random.choice(self.sensors)
                anomaly_data = self.generate_sensor_data(sensor)
                
                # Create anomaly
                if sensor.sensor_type == "temperature":
                    anomaly_data["value"] = random.uniform(35, 45)  # Overheating
                    anomaly_data["status"] = "critical"
                    anomaly_data["metadata"]["anomaly_type"] = "overheat"
                elif sensor.sensor_type == "vibration":
                    anomaly_data["value"] = random.uniform(8, 15)  # Excessive vibration
                    anomaly_data["status"] = "critical"
                    anomaly_data["metadata"]["anomaly_type"] = "vibration_spike"
                
                logger.warning(f"ANOMALY INJECTED: {sensor.sensor_id} = {anomaly_data['value']} {sensor.unit}")
                self.send_to_kafka(anomaly_data)
        
        # Start anomaly injection thread
        def anomaly_injector():
            nonlocal anomaly_counter
            while self.running:
                time.sleep(anomaly_interval)
                if self.running:
                    inject_anomaly()
                    anomaly_counter += 1
        
        anomaly_thread = threading.Thread(target=anomaly_injector, daemon=True)
        anomaly_thread.start()
        
        # Run normal simulation
        self.run_simulation(interval=interval)
        
        logger.info(f"Total anomalies injected: {anomaly_counter}")

def main():
    """Main entry point"""
    parser = argparse.ArgumentParser(description="Industrial IoT Data Simulator")
    parser.add_argument("--broker", default="localhost:29092", help="Kafka broker address")
    parser.add_argument("--topic", default="iot-sensor-data", help="Kafka topic")
    parser.add_argument("--interval", type=float, default=1.0, help="Data generation interval in seconds")
    parser.add_argument("--duration", type=int, help="Run duration in seconds")
    parser.add_argument("--anomalies", action="store_true", help="Inject periodic anomalies")
    parser.add_argument("--anomaly-interval", type=int, default=30, help="Anomaly injection interval")
    
    args = parser.parse_args()
    
    simulator = IndustrialIoTSimulator(kafka_broker=args.broker)
    
    if args.anomalies:
        simulator.run_with_anomalies(
            interval=args.interval,
            anomaly_interval=args.anomaly_interval
        )
    else:
        simulator.run_simulation(
            interval=args.interval,
            duration=args.duration
        )

if __name__ == "__main__":
    main()