"""
Vehicle Detection using Computer Vision
YOLO-based vehicle detection and traffic analysis
"""

import cv2
import numpy as np
import logging
from typing import List, Dict, Any, Tuple
import os
from datetime import datetime

class VehicleDetector:
    """Computer vision model for vehicle detection and traffic analysis"""
    
    def __init__(self):
        # Setup logging
        logging.basicConfig(level=logging.INFO)
        self.logger = logging.getLogger(__name__)
        
        # Load YOLO model
        self.net = None
        self.output_layers = None
        self.classes = []
        
        # Vehicle classes from COCO dataset
        self.vehicle_classes = ['car', 'motorcycle', 'bus', 'truck', 'bicycle']
        
        # Traffic analysis parameters
        self.congestion_threshold = 15  # vehicles per frame for congestion
        self.flow_calculation_frames = 30  # frames to calculate flow rate
        
        self._load_model()
    
    def _load_model(self) -> None:
        """Load YOLO model for vehicle detection"""
        try:
            # YOLO model paths (these would be downloaded/mounted in production)
            weights_path = "/app/models/yolov4.weights"
            config_path = "/app/models/yolov4.cfg"
            classes_path = "/app/models/coco.names"
            
            # Check if model files exist
            if not all(os.path.exists(path) for path in [weights_path, config_path, classes_path]):
                self.logger.warning("YOLO model files not found. Using mock detection.")
                return
            
            # Load YOLO
            self.net = cv2.dnn.readNet(weights_path, config_path)
            
            # Get output layer names
            layer_names = self.net.getLayerNames()
            self.output_layers = [layer_names[i[0] - 1] for i in self.net.getUnconnectedOutLayers()]
            
            # Load class names
            with open(classes_path, 'r') as f:
                self.classes = [line.strip() for line in f.readlines()]
            
            self.logger.info("YOLO model loaded successfully")
            
        except Exception as e:
            self.logger.error(f"Error loading YOLO model: {str(e)}")
            self.net = None
    
    def detect_vehicles(self, frame: np.ndarray) -> List[Dict[str, Any]]:
        """Detect vehicles in a frame"""
        if frame is None:
            return []
        
        # If YOLO model is not available, use mock detection
        if self.net is None:
            return self._mock_vehicle_detection(frame)
        
        try:
            height, width, channels = frame.shape
            
            # Prepare image for YOLO
            blob = cv2.dnn.blobFromImage(frame, 0.00392, (416, 416), (0, 0, 0), True, crop=False)
            self.net.setInput(blob)
            outputs = self.net.forward(self.output_layers)
            
            # Extract vehicle information
            vehicles = []
            boxes = []
            confidences = []
            class_ids = []
            
            for output in outputs:
                for detection in output:
                    scores = detection[5:]
                    class_id = np.argmax(scores)
                    confidence = scores[class_id]
                    
                    # Filter for vehicles with high confidence
                    if confidence > 0.5 and self.classes[class_id] in self.vehicle_classes:
                        # Object detected
                        center_x = int(detection[0] * width)
                        center_y = int(detection[1] * height)
                        w = int(detection[2] * width)
                        h = int(detection[3] * height)
                        
                        # Rectangle coordinates
                        x = int(center_x - w / 2)
                        y = int(center_y - h / 2)
                        
                        boxes.append([x, y, w, h])
                        confidences.append(float(confidence))
                        class_ids.append(class_id)
            
            # Apply non-maximum suppression
            indexes = cv2.dnn.NMSBoxes(boxes, confidences, 0.5, 0.4)
            
            if len(indexes) > 0:
                for i in indexes.flatten():
                    x, y, w, h = boxes[i]
                    vehicle_type = self.classes[class_ids[i]]
                    confidence = confidences[i]
                    
                    vehicles.append({
                        'type': vehicle_type,
                        'confidence': confidence,
                        'bbox': {'x': x, 'y': y, 'width': w, 'height': h},
                        'center': {'x': x + w//2, 'y': y + h//2},
                        'area': w * h,
                        'timestamp': datetime.now().isoformat()
                    })
            
            return vehicles
            
        except Exception as e:
            self.logger.error(f"Error in vehicle detection: {str(e)}")
            return []
    
    def _mock_vehicle_detection(self, frame: np.ndarray) -> List[Dict[str, Any]]:
        """Mock vehicle detection for testing when YOLO is not available"""
        height, width = frame.shape[:2]
        
        # Generate random vehicle detections for testing
        import random
        num_vehicles = random.randint(5, 25)
        
        vehicles = []
        for i in range(num_vehicles):
            vehicle_type = random.choice(self.vehicle_classes)
            x = random.randint(0, width - 100)
            y = random.randint(0, height - 100)
            w = random.randint(50, 150)
            h = random.randint(30, 100)
            
            vehicles.append({
                'type': vehicle_type,
                'confidence': random.uniform(0.6, 0.95),
                'bbox': {'x': x, 'y': y, 'width': w, 'height': h},
                'center': {'x': x + w//2, 'y': y + h//2},
                'area': w * h,
                'timestamp': datetime.now().isoformat()
            })
        
        return vehicles
    
    def classify_vehicles(self, vehicles: List[Dict[str, Any]]) -> Dict[str, int]:
        """Classify detected vehicles by type"""
        vehicle_counts = {vehicle_type: 0 for vehicle_type in self.vehicle_classes}
        
        for vehicle in vehicles:
            vehicle_type = vehicle.get('type', 'unknown')
            if vehicle_type in vehicle_counts:
                vehicle_counts[vehicle_type] += 1
        
        return vehicle_counts
    
    def calculate_flow_rate(self, vehicles: List[Dict[str, Any]]) -> Dict[str, float]:
        """Calculate traffic flow rate (vehicles per minute)"""
        # This is a simplified calculation
        # In production, this would track vehicles across multiple frames
        
        total_vehicles = len(vehicles)
        
        # Estimate flow based on vehicle density and average speed
        # This is a mock calculation - real implementation would track vehicle movement
        estimated_speed_kmh = 30  # Average city speed
        flow_rate = total_vehicles * (estimated_speed_kmh / 60)  # vehicles per minute
        
        return {
            'vehicles_per_minute': flow_rate,
            'total_vehicles': total_vehicles,
            'estimated_speed_kmh': estimated_speed_kmh,
            'calculation_method': 'density_based_estimate'
        }
    
    def assess_congestion(self, vehicles: List[Dict[str, Any]]) -> Dict[str, Any]:
        """Assess traffic congestion level"""
        vehicle_count = len(vehicles)
        
        # Determine congestion level
        if vehicle_count < 5:
            congestion_level = 'light'
            congestion_score = 0.2
        elif vehicle_count < 10:
            congestion_level = 'moderate'
            congestion_score = 0.5
        elif vehicle_count < self.congestion_threshold:
            congestion_level = 'heavy'
            congestion_score = 0.8
        else:
            congestion_level = 'severe'
            congestion_score = 1.0
        
        # Calculate vehicle density (vehicles per unit area)
        if vehicles:
            total_area = sum(vehicle.get('area', 0) for vehicle in vehicles)
            avg_vehicle_size = total_area / len(vehicles) if vehicles else 0
        else:
            avg_vehicle_size = 0
        
        return {
            'level': congestion_level,
            'score': congestion_score,
            'vehicle_count': vehicle_count,
            'density_metric': vehicle_count / 1000,  # vehicles per 1000 pixels
            'avg_vehicle_size': avg_vehicle_size,
            'timestamp': datetime.now().isoformat()
        }
    
    def detect_incidents(self, vehicles: List[Dict[str, Any]], frame: np.ndarray) -> List[Dict[str, Any]]:
        """Detect potential traffic incidents"""
        incidents = []
        
        # Check for stopped vehicles (mock implementation)
        stopped_vehicles = [v for v in vehicles if v.get('confidence', 0) > 0.8]
        
        if len(stopped_vehicles) > 3:
            # Potential accident or breakdown
            incidents.append({
                'type': 'potential_accident',
                'severity': 'medium',
                'location': 'center_frame',  # Would be GPS coordinates in production
                'vehicle_count': len(stopped_vehicles),
                'confidence': 0.7,
                'timestamp': datetime.now().isoformat()
            })
        
        # Check for unusual vehicle clustering
        if len(vehicles) > 20:
            incidents.append({
                'type': 'traffic_jam',
                'severity': 'high',
                'location': 'full_frame',
                'vehicle_count': len(vehicles),
                'confidence': 0.8,
                'timestamp': datetime.now().isoformat()
            })
        
        return incidents
    
    def analyze_traffic_patterns(self, vehicles: List[Dict[str, Any]]) -> Dict[str, Any]:
        """Analyze traffic patterns from detected vehicles"""
        if not vehicles:
            return {
                'pattern': 'no_traffic',
                'dominant_vehicle_type': None,
                'spatial_distribution': 'empty',
                'movement_pattern': 'none'
            }
        
        # Analyze vehicle type distribution
        vehicle_types = self.classify_vehicles(vehicles)
        dominant_type = max(vehicle_types, key=vehicle_types.get)
        
        # Analyze spatial distribution
        centers = [v['center'] for v in vehicles]
        avg_x = sum(c['x'] for c in centers) / len(centers)
        avg_y = sum(c['y'] for c in centers) / len(centers)
        
        # Determine traffic pattern
        if len(vehicles) < 5:
            pattern = 'light_traffic'
        elif len(vehicles) < 15:
            pattern = 'moderate_traffic'
        else:
            pattern = 'heavy_traffic'
        
        return {
            'pattern': pattern,
            'dominant_vehicle_type': dominant_type,
            'vehicle_distribution': vehicle_types,
            'spatial_center': {'x': avg_x, 'y': avg_y},
            'total_vehicles': len(vehicles),
            'analysis_timestamp': datetime.now().isoformat()
        }
    
    def draw_detections(self, frame: np.ndarray, vehicles: List[Dict[str, Any]]) -> np.ndarray:
        """Draw vehicle detections on frame for visualization"""
        annotated_frame = frame.copy()
        
        for vehicle in vehicles:
            bbox = vehicle['bbox']
            x, y, w, h = bbox['x'], bbox['y'], bbox['width'], bbox['height']
            
            # Draw bounding box
            cv2.rectangle(annotated_frame, (x, y), (x + w, y + h), (0, 255, 0), 2)
            
            # Draw label
            label = f"{vehicle['type']}: {vehicle['confidence']:.2f}"
            cv2.putText(annotated_frame, label, (x, y - 10), 
                       cv2.FONT_HERSHEY_SIMPLEX, 0.5, (0, 255, 0), 2)
        
        # Draw vehicle count
        count_text = f"Vehicles: {len(vehicles)}"
        cv2.putText(annotated_frame, count_text, (10, 30), 
                   cv2.FONT_HERSHEY_SIMPLEX, 1, (0, 0, 255), 2)
        
        return annotated_frame