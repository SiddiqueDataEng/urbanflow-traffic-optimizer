"""
UrbanFlow Traffic Optimizer - Data Ingestion DAG
Orchestrates multi-source traffic data collection and processing
"""

import os
import json
import logging
from datetime import datetime, timedelta
from typing import Dict, List, Any

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.models import Variable
from airflow.utils.task_group import TaskGroup

# Import custom modules
import sys
sys.path.append('/opt/airflow/scripts')
from data_collectors.traffic_camera_collector import TrafficCameraCollector
from data_collectors.gps_data_collector import GPSDataCollector
from data_collectors.city_api_collector import CityAPICollector
from data_collectors.social_media_collector import SocialMediaCollector
from utils.postgresql_client import PostgreSQLClient
from utils.kafka_producer import KafkaProducer
from utils.traffic_analyzer import TrafficAnalyzer
from cv_models.vehicle_detector import VehicleDetector

# Configuration
CITY_LOCATIONS = Variable.get("CITY_LOCATIONS", default_var="40.7128,-74.0060|41.8781,-87.6298", deserialize_json=False).split("|")
POSTGRES_HOST = Variable.get("POSTGRES_HOST", default_var="postgres")
REDIS_HOST = Variable.get("REDIS_HOST", default_var="redis")
KAFKA_BOOTSTRAP_SERVERS = Variable.get("KAFKA_BOOTSTRAP_SERVERS", default_var="kafka:29092")

# DAG Configuration
default_args = {
    'owner': 'traffic-engineering-team',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=2),
    'catchup': False,
}

dag = DAG(
    'traffic_data_ingestion',
    default_args=default_args,
    description='Multi-source traffic data ingestion pipeline',
    schedule_interval=timedelta(minutes=5),  # Run every 5 minutes
    max_active_runs=1,
    tags=['traffic', 'real-time', 'smart-city'],
)

def collect_traffic_camera_data(**context) -> Dict[str, Any]:
    """Collect and process traffic camera data"""
    collector = TrafficCameraCollector()
    detector = VehicleDetector()
    kafka_producer = KafkaProducer(KAFKA_BOOTSTRAP_SERVERS)
    
    all_data = {}
    
    for location in CITY_LOCATIONS:
        try:
            lat, lon = location.split(',')
            lat, lon = float(lat), float(lon)
            
            # Get traffic cameras near location
            cameras = collector.get_nearby_cameras(lat, lon, radius_km=2)
            
            location_data = {
                'location': f"{lat},{lon}",
                'timestamp': datetime.now().isoformat(),
                'cameras': [],
                'vehicle_counts': {},
                'traffic_density': 0,
                'source': 'traffic_cameras'
            }
            
            total_vehicles = 0
            for camera in cameras:
                try:
                    # Get camera feed
                    frame = collector.get_camera_frame(camera['id'])
                    
                    if frame is not None:
                        # Detect vehicles using computer vision
                        vehicles = detector.detect_vehicles(frame)
                        
                        camera_data = {
                            'camera_id': camera['id'],
                            'location': camera['location'],
                            'vehicle_count': len(vehicles),
                            'vehicle_types': detector.classify_vehicles(vehicles),
                            'traffic_flow': detector.calculate_flow_rate(vehicles),
                            'congestion_level': detector.assess_congestion(vehicles),
                            'timestamp': datetime.now().isoformat()
                        }
                        
                        location_data['cameras'].append(camera_data)
                        total_vehicles += len(vehicles)
                        
                        # Send individual camera data to Kafka
                        kafka_producer.send_message('traffic-cameras', camera_data)
                        
                except Exception as e:
                    logging.warning(f"Error processing camera {camera.get('id', 'unknown')}: {str(e)}")
                    continue
            
            # Calculate overall traffic density
            location_data['vehicle_counts']['total'] = total_vehicles
            location_data['traffic_density'] = total_vehicles / max(len(cameras), 1)
            
            all_data[f"{lat},{lon}"] = location_data
            logging.info(f"Processed {len(cameras)} cameras for location {lat},{lon}")
            
        except Exception as e:
            logging.error(f"Error collecting camera data for {location}: {str(e)}")
            continue
    
    kafka_producer.close()
    return all_data

def collect_gps_data(**context) -> Dict[str, Any]:
    """Collect anonymous GPS traffic data"""
    collector = GPSDataCollector()
    kafka_producer = KafkaProducer(KAFKA_BOOTSTRAP_SERVERS)
    
    all_data = {}
    
    for location in CITY_LOCATIONS:
        try:
            lat, lon = location.split(',')
            lat, lon = float(lat), float(lon)
            
            # Get GPS data for area
            gps_data = collector.get_area_traffic_data(lat, lon, radius_km=5)
            
            # Analyze traffic patterns
            traffic_analysis = collector.analyze_traffic_patterns(gps_data)
            
            location_data = {
                'location': f"{lat},{lon}",
                'timestamp': datetime.now().isoformat(),
                'active_devices': len(gps_data),
                'average_speed': traffic_analysis.get('avg_speed', 0),
                'speed_distribution': traffic_analysis.get('speed_distribution', {}),
                'traffic_volume': traffic_analysis.get('volume', 0),
                'congestion_index': traffic_analysis.get('congestion_index', 0),
                'popular_routes': traffic_analysis.get('popular_routes', []),
                'source': 'gps_data'
            }
            
            # Send to Kafka
            kafka_producer.send_message('gps-traffic', location_data)
            all_data[f"{lat},{lon}"] = location_data
            
            logging.info(f"Collected GPS data for {lat},{lon}: {len(gps_data)} devices")
            
        except Exception as e:
            logging.error(f"Error collecting GPS data for {location}: {str(e)}")
            continue
    
    kafka_producer.close()
    return all_data

def collect_city_api_data(**context) -> Dict[str, Any]:
    """Collect data from city traffic APIs"""
    collector = CityAPICollector()
    kafka_producer = KafkaProducer(KAFKA_BOOTSTRAP_SERVERS)
    
    all_data = {}
    
    for location in CITY_LOCATIONS:
        try:
            lat, lon = location.split(',')
            lat, lon = float(lat), float(lon)
            
            # Get traffic signals data
            traffic_signals = collector.get_traffic_signals(lat, lon)
            
            # Get road closures and construction
            road_closures = collector.get_road_closures(lat, lon)
            construction_zones = collector.get_construction_zones(lat, lon)
            
            # Get parking availability
            parking_data = collector.get_parking_availability(lat, lon)
            
            # Get public transit data
            transit_data = collector.get_transit_data(lat, lon)
            
            location_data = {
                'location': f"{lat},{lon}",
                'timestamp': datetime.now().isoformat(),
                'traffic_signals': traffic_signals,
                'road_closures': road_closures,
                'construction_zones': construction_zones,
                'parking_availability': parking_data,
                'transit_data': transit_data,
                'source': 'city_apis'
            }
            
            # Send to Kafka
            kafka_producer.send_message('city-data', location_data)
            all_data[f"{lat},{lon}"] = location_data
            
            logging.info(f"Collected city API data for {lat},{lon}")
            
        except Exception as e:
            logging.error(f"Error collecting city API data for {location}: {str(e)}")
            continue
    
    kafka_producer.close()
    return all_data

def collect_social_media_data(**context) -> Dict[str, Any]:
    """Collect traffic-related social media data"""
    collector = SocialMediaCollector()
    kafka_producer = KafkaProducer(KAFKA_BOOTSTRAP_SERVERS)
    
    all_data = {}
    
    for location in CITY_LOCATIONS:
        try:
            lat, lon = location.split(',')
            lat, lon = float(lat), float(lon)
            
            # Get traffic-related tweets
            traffic_tweets = collector.get_traffic_tweets(lat, lon, radius_km=10)
            
            # Analyze incidents from social media
            incidents = collector.analyze_traffic_incidents(traffic_tweets)
            
            # Get traffic sentiment
            sentiment_analysis = collector.analyze_traffic_sentiment(traffic_tweets)
            
            location_data = {
                'location': f"{lat},{lon}",
                'timestamp': datetime.now().isoformat(),
                'total_mentions': len(traffic_tweets),
                'incidents': incidents,
                'sentiment': sentiment_analysis,
                'trending_topics': collector.get_trending_traffic_topics(traffic_tweets),
                'source': 'social_media'
            }
            
            # Send to Kafka
            kafka_producer.send_message('social-traffic', location_data)
            all_data[f"{lat},{lon}"] = location_data
            
            logging.info(f"Collected social media data for {lat},{lon}: {len(traffic_tweets)} mentions")
            
        except Exception as e:
            logging.error(f"Error collecting social media data for {location}: {str(e)}")
            continue
    
    kafka_producer.close()
    return all_data

def analyze_traffic_patterns(**context) -> Dict[str, Any]:
    """Analyze traffic patterns from collected data"""
    analyzer = TrafficAnalyzer()
    
    # Pull data from previous tasks
    camera_data = context['ti'].xcom_pull(task_ids='collect_traffic_camera_data')
    gps_data = context['ti'].xcom_pull(task_ids='collect_gps_data')
    city_data = context['ti'].xcom_pull(task_ids='collect_city_api_data')
    social_data = context['ti'].xcom_pull(task_ids='collect_social_media_data')
    
    analysis_results = {}
    
    for location in CITY_LOCATIONS:
        try:
            lat, lon = location.split(',')
            location_key = f"{lat},{lon}"
            
            # Combine all data sources for analysis
            combined_data = {
                'cameras': camera_data.get(location_key, {}),
                'gps': gps_data.get(location_key, {}),
                'city': city_data.get(location_key, {}),
                'social': social_data.get(location_key, {})
            }
            
            # Perform comprehensive traffic analysis
            analysis = analyzer.analyze_location_traffic(combined_data)
            
            analysis_results[location_key] = {
                'location': location_key,
                'timestamp': datetime.now().isoformat(),
                'overall_congestion_level': analysis.get('congestion_level', 'unknown'),
                'traffic_flow_rate': analysis.get('flow_rate', 0),
                'incident_count': analysis.get('incident_count', 0),
                'average_speed': analysis.get('average_speed', 0),
                'bottlenecks': analysis.get('bottlenecks', []),
                'recommendations': analysis.get('recommendations', []),
                'prediction_confidence': analysis.get('confidence', 0)
            }
            
            logging.info(f"Analyzed traffic patterns for {location_key}")
            
        except Exception as e:
            logging.error(f"Error analyzing traffic for {location}: {str(e)}")
            continue
    
    return analysis_results

def store_to_postgresql(**context) -> None:
    """Store traffic data to PostgreSQL with PostGIS"""
    db_client = PostgreSQLClient(POSTGRES_HOST)
    
    # Pull data from previous tasks
    camera_data = context['ti'].xcom_pull(task_ids='collect_traffic_camera_data')
    gps_data = context['ti'].xcom_pull(task_ids='collect_gps_data')
    city_data = context['ti'].xcom_pull(task_ids='collect_city_api_data')
    social_data = context['ti'].xcom_pull(task_ids='collect_social_media_data')
    analysis_data = context['ti'].xcom_pull(task_ids='analyze_traffic_patterns')
    
    try:
        # Store camera data
        if camera_data:
            db_client.insert_camera_data(camera_data)
            logging.info("Stored camera data to PostgreSQL")
        
        # Store GPS data
        if gps_data:
            db_client.insert_gps_data(gps_data)
            logging.info("Stored GPS data to PostgreSQL")
        
        # Store city API data
        if city_data:
            db_client.insert_city_data(city_data)
            logging.info("Stored city API data to PostgreSQL")
        
        # Store social media data
        if social_data:
            db_client.insert_social_data(social_data)
            logging.info("Stored social media data to PostgreSQL")
        
        # Store traffic analysis results
        if analysis_data:
            db_client.insert_analysis_data(analysis_data)
            logging.info("Stored traffic analysis to PostgreSQL")
            
    except Exception as e:
        logging.error(f"Error storing data to PostgreSQL: {str(e)}")
        raise

def update_traffic_cache(**context) -> None:
    """Update Redis cache with latest traffic data"""
    import redis
    
    redis_client = redis.Redis(host=REDIS_HOST, port=6379, decode_responses=True)
    
    # Pull analysis data
    analysis_data = context['ti'].xcom_pull(task_ids='analyze_traffic_patterns')
    
    try:
        if analysis_data:
            for location, data in analysis_data.items():
                # Cache current traffic conditions
                redis_client.setex(f"traffic:current:{location}", 300, json.dumps(data))  # 5 min TTL
                
                # Cache congestion level for quick access
                redis_client.setex(
                    f"traffic:congestion:{location}", 
                    300, 
                    data.get('overall_congestion_level', 'unknown')
                )
                
                # Cache average speed
                redis_client.setex(
                    f"traffic:speed:{location}", 
                    300, 
                    str(data.get('average_speed', 0))
                )
        
        logging.info("Updated Redis cache with latest traffic data")
        
    except Exception as e:
        logging.error(f"Error updating Redis cache: {str(e)}")
        raise

# Task definitions
with TaskGroup("data_collection", dag=dag) as data_collection_group:
    
    collect_cameras = PythonOperator(
        task_id='collect_traffic_camera_data',
        python_callable=collect_traffic_camera_data,
        pool='camera_pool',
    )
    
    collect_gps = PythonOperator(
        task_id='collect_gps_data',
        python_callable=collect_gps_data,
        pool='api_pool',
    )
    
    collect_city_apis = PythonOperator(
        task_id='collect_city_api_data',
        python_callable=collect_city_api_data,
        pool='api_pool',
    )
    
    collect_social = PythonOperator(
        task_id='collect_social_media_data',
        python_callable=collect_social_media_data,
        pool='api_pool',
    )

analyze_traffic = PythonOperator(
    task_id='analyze_traffic_patterns',
    python_callable=analyze_traffic_patterns,
    dag=dag,
)

store_data = PythonOperator(
    task_id='store_to_postgresql',
    python_callable=store_to_postgresql,
    dag=dag,
)

update_cache = PythonOperator(
    task_id='update_traffic_cache',
    python_callable=update_traffic_cache,
    dag=dag,
)

# Task dependencies
data_collection_group >> analyze_traffic >> store_data >> update_cache