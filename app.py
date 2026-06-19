# app.py - Complete Production System with All Features Working
# Includes: Anomaly Detection, Recommendations, Reports, Maintenance, Users, Uploads

import os
import json
import hashlib
import threading
import time
import random
import queue
from datetime import datetime, timedelta
from functools import wraps

import pandas as pd
import numpy as np
from flask import Flask, render_template, request, jsonify, session, redirect, url_for, flash, send_file
from flask_socketio import SocketIO, emit, join_room
import mysql.connector
from mysql.connector import pooling
from dotenv import load_dotenv
import joblib

load_dotenv()

app = Flask(__name__)
app.secret_key = os.getenv('SECRET_KEY', 'hydropower-production-secret-key-2024')
app.config['MAX_CONTENT_LENGTH'] = 100 * 1024 * 1024
app.config['UPLOAD_FOLDER'] = 'uploads'
app.config['REPORT_FOLDER'] = 'reports'

os.makedirs(app.config['UPLOAD_FOLDER'], exist_ok=True)
os.makedirs(app.config['REPORT_FOLDER'], exist_ok=True)

# SocketIO for real-time
socketio = SocketIO(app, cors_allowed_origins="*", async_mode='threading')

# ============================================
# GLOBAL VARIABLES
# ============================================
data_queue = queue.Queue()
latest_readings = {}
active_sources = {}
processors = {}
processing_lock = threading.Lock()

# ============================================
# DATABASE CONNECTION
# ============================================
db_config = {
    'host': os.getenv('DB_HOST', 'localhost'),
    'user': os.getenv('DB_USER', 'root'),
    'password': os.getenv('DB_PASSWORD', ''),
    'database': os.getenv('DB_NAME', 'hydropower_cms'),
    'pool_name': 'hydropower_pool',
    'pool_size': 10
}

def get_db():
    try:
        return mysql.connector.connect(**db_config)
    except mysql.connector.Error as err:
        print(f"Database error: {err}")
        return None

def hash_password(password):
    return hashlib.sha256(password.encode()).hexdigest()

def create_default_users():
    """Create default users and all required tables"""
    conn = get_db()
    if conn:
        cursor = conn.cursor()
        try:
            # Users table
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS users (
                    id INT PRIMARY KEY AUTO_INCREMENT,
                    username VARCHAR(50) UNIQUE,
                    password_hash VARCHAR(255),
                    email VARCHAR(100),
                    role VARCHAR(20) DEFAULT 'Operator',
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    last_login TIMESTAMP NULL,
                    is_active BOOLEAN DEFAULT TRUE
                )
            """)
            
            # Sensor data table
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS sensor_data (
                    id BIGINT PRIMARY KEY AUTO_INCREMENT,
                    turbine_id INT, timestamp DATETIME,
                    vibration_mm_s DECIMAL(8,3), bearing_temperature_c DECIMAL(6,2),
                    generator_active_power_mw DECIMAL(8,2), turbine_speed_rpm DECIMAL(7,2),
                    turbine_efficiency DECIMAL(5,4), guide_vane_opening_percent DECIMAL(5,2),
                    water_flow_index DECIMAL(7,2), operating_mode VARCHAR(50),
                    source_type VARCHAR(20), confidence_score DECIMAL(5,4),
                    is_anomaly BOOLEAN, anomaly_score DECIMAL(5,4), processed BOOLEAN DEFAULT 0
                )
            """)
            
            # Anomaly detections table
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS anomaly_detections (
                    id BIGINT PRIMARY KEY AUTO_INCREMENT,
                    sensor_data_id BIGINT, turbine_id INT, timestamp DATETIME,
                    ensemble_confidence DECIMAL(5,4), is_anomaly BOOLEAN,
                    anomaly_type VARCHAR(50), created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            """)
            
            # Alerts table
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS alerts (
                    id BIGINT PRIMARY KEY AUTO_INCREMENT, turbine_id INT,
                    alert_type VARCHAR(50), severity VARCHAR(20), message TEXT,
                    detected_value DECIMAL(10,3), threshold_value DECIMAL(10,3),
                    status VARCHAR(20) DEFAULT 'New', created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    acknowledged_by INT, acknowledged_at TIMESTAMP NULL,
                    resolved_by INT, resolved_at TIMESTAMP NULL
                )
            """)
            
            # Maintenance schedules table
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS maintenance_schedules (
                    id INT PRIMARY KEY AUTO_INCREMENT,
                    turbine_id INT NOT NULL,
                    title VARCHAR(200) NOT NULL,
                    description TEXT,
                    maintenance_type VARCHAR(50) DEFAULT 'Preventive',
                    priority VARCHAR(20) DEFAULT 'Medium',
                    assigned_team VARCHAR(100),
                    scheduled_date DATE NOT NULL,
                    estimated_duration_hours DECIMAL(5,2) DEFAULT 4,
                    status VARCHAR(20) DEFAULT 'Scheduled',
                    created_by INT,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    completed_at TIMESTAMP NULL,
                    recommendation_id INT
                )
            """)
            
            # Maintenance recommendations table
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS maintenance_recommendations (
                    id INT PRIMARY KEY AUTO_INCREMENT,
                    turbine_id INT,
                    recommendation_text TEXT,
                    reason VARCHAR(255),
                    confidence_score DECIMAL(5,4),
                    priority VARCHAR(20),
                    suggested_action VARCHAR(100),
                    estimated_cost_usd DECIMAL(10,2),
                    status VARCHAR(20) DEFAULT 'Pending',
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            """)
            
            # Historical reports table
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS historical_reports (
                    id INT PRIMARY KEY AUTO_INCREMENT,
                    report_name VARCHAR(200),
                    report_type VARCHAR(50),
                    turbine_id INT,
                    date_range_start DATE,
                    date_range_end DATE,
                    generated_by INT,
                    file_path VARCHAR(500),
                    generated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            """)
            
            # Upload history table
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS upload_history (
                    id INT PRIMARY KEY AUTO_INCREMENT,
                    filename VARCHAR(255),
                    upload_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    records INT,
                    status VARCHAR(20),
                    uploaded_by INT,
                    file_size_mb DECIMAL(10,2)
                )
            """)
            
            # User activity table
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS user_activity (
                    id INT PRIMARY KEY AUTO_INCREMENT,
                    user_id INT,
                    username VARCHAR(50),
                    action VARCHAR(50),
                    ip_address VARCHAR(45),
                    timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            """)
            
            # Alert timeline table
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS alert_timeline (
                    id BIGINT PRIMARY KEY AUTO_INCREMENT,
                    alert_id BIGINT,
                    action VARCHAR(50),
                    user_id INT,
                    notes TEXT,
                    timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            """)
            
            # Create default users
            cursor.execute("SELECT * FROM users WHERE username='admin'")
            if not cursor.fetchone():
                users = [
                    ('admin', 'admin123', 'admin@hydropower.com', 'Admin'),
                    ('engineer1', 'admin123', 'engineer@hydropower.com', 'Engineer'),
                    ('supervisor1', 'admin123', 'supervisor@hydropower.com', 'Supervisor'),
                    ('manager1', 'admin123', 'manager@hydropower.com', 'Manager'),
                    ('operator1', 'admin123', 'operator@hydropower.com', 'Operator')
                ]
                for username, password, email, role in users:
                    password_hash = hash_password(password)
                    cursor.execute("""
                        INSERT INTO users (username, password_hash, email, role, is_active)
                        VALUES (%s, %s, %s, %s, 1)
                    """, (username, password_hash, email, role))
                conn.commit()
                print("[OK] Default users created")
            else:
                print("[OK] Users already exist")
        except Exception as e:
            print(f"Table creation error: {e}")
        finally:
            cursor.close()
            conn.close()

# ============================================
# AUTHENTICATION DECORATORS
# ============================================

def login_required(f):
    @wraps(f)
    def decorated_function(*args, **kwargs):
        if 'user_id' not in session:
            flash('Please login to access this page', 'warning')
            return redirect(url_for('login'))
        return f(*args, **kwargs)
    return decorated_function

def role_required(*allowed_roles):
    def decorator(f):
        @wraps(f)
        def decorated_function(*args, **kwargs):
            if 'user_id' not in session:
                flash('Please login first', 'warning')
                return redirect(url_for('login'))
            if session.get('role') not in allowed_roles and session.get('role') != 'Admin':
                flash('Access denied. Insufficient permissions.', 'danger')
                return redirect(url_for('dashboard'))
            return f(*args, **kwargs)
        return decorated_function
    return decorator

# ============================================
# TRAINED AI MODEL MANAGER
# ============================================
class TrainedAIModel:
    def __init__(self):
        self.isolation_forest = None
        self.random_forest = None
        self.linear_regression = None
        self.scaler = None
        self.feature_columns = None
        self.anomaly_threshold = None
        self.loaded = False
    
    def load_models(self):
        try:
            self.isolation_forest = joblib.load('models/isolation_forest.pkl')
            self.random_forest = joblib.load('models/random_forest.pkl')
            self.linear_regression = joblib.load('models/linear_regression.pkl')
            self.scaler = joblib.load('models/scaler.pkl')
            self.feature_columns = joblib.load('models/feature_columns.pkl')
            self.anomaly_threshold = joblib.load('models/anomaly_threshold.pkl')
            self.loaded = True
            print("[OK] Trained AI models loaded")
            return True
        except Exception as e:
            print(f"[WARN] Could not load trained models: {e}")
            print("   Using fallback rule-based detection")
            self.loaded = False
            return False
    
    def predict(self, data):
        if not self.loaded:
            return self._rule_based_predict(data)
        
        try:
            features = []
            for col in self.feature_columns:
                if col in data:
                    features.append(float(data[col]))
                else:
                    features.append(0)
            
            X = np.array([features])
            X_scaled = self.scaler.transform(X)
            
            if_score = self.isolation_forest.score_samples(X_scaled)[0]
            if_anomaly = if_score < self.anomaly_threshold
            
            health_score = self.random_forest.predict(X_scaled)[0]
            anomaly_score = 1 - (if_score + 1) / 2
            is_anomaly = anomaly_score > 0.35 or if_anomaly
            
            fault_type = None
            vib = data.get('vibration_mm_s', 0)
            temp = data.get('bearing_temperature_c', 0)
            
            if vib > 4.5:
                fault_type = 'Bearing_Fault'
            elif temp > 85:
                fault_type = 'Overheating_Fault'
            elif vib > 3.5 and anomaly_score > 0.3:
                fault_type = 'Cavitation_Fault'
            elif is_anomaly:
                fault_type = 'General_Anomaly'
            
            return {
                'is_anomaly': is_anomaly,
                'confidence': round(1 - anomaly_score, 3),
                'score': round(anomaly_score, 3),
                'fault_type': fault_type,
                'health_score': round(health_score, 1)
            }
        except Exception as e:
            print(f"Prediction error: {e}")
            return self._rule_based_predict(data)
    
    def _rule_based_predict(self, data):
        vib = data.get('vibration_mm_s', 0)
        temp = data.get('bearing_temperature_c', 0)
        
        anomaly_score = 0
        if vib > 4.5:
            anomaly_score = 0.7
            fault_type = 'Bearing_Fault'
        elif vib > 3.5:
            anomaly_score = 0.4
            fault_type = 'General_Anomaly'
        elif temp > 85:
            anomaly_score = 0.6
            fault_type = 'Overheating_Fault'
        elif temp > 75:
            anomaly_score = 0.3
            fault_type = None
        else:
            fault_type = None
        
        return {
            'is_anomaly': anomaly_score > 0.35,
            'confidence': round(1 - anomaly_score, 3),
            'score': round(anomaly_score, 3),
            'fault_type': fault_type,
            'health_score': 100 - (anomaly_score * 50)
        }

ai_model = TrainedAIModel()
ai_model.load_models()

# ============================================
# REAL-TIME PROCESSOR
# ============================================
class RealtimeProcessor:
    def __init__(self, turbine_id):
        self.turbine_id = turbine_id
        self.lookback_buffer = []
        self.max_buffer_size = 10
        self.last_alert_time = {}
        self.alert_cooldown = 60
        self.last_status = 'normal'
        self.last_message = ''
    
    def calculate_trend(self, record, key):
        current_value = float(record.get(key, 0))
        if len(self.lookback_buffer) < 3:
            return 'stable', False
        
        history = []
        for item in self.lookback_buffer[-5:]:
            try:
                history.append(float(item.get(key, 0)))
            except:
                history.append(0)
        
        if len(history) < 3:
            return 'stable', False
        
        avg_prev = sum(history[:-2]) / len(history[:-2]) if history[:-2] else current_value
        if current_value > avg_prev * 1.08:
            return 'increasing', True
        elif current_value < avg_prev * 0.92:
            return 'decreasing', True
        return 'stable', False
    
    def should_alert(self, alert_key):
        now = time.time()
        if alert_key in self.last_alert_time:
            if now - self.last_alert_time[alert_key] < self.alert_cooldown:
                return False
        self.last_alert_time[alert_key] = now
        return True
    
    def process(self, record, prediction):
        clean_record = {}
        for k, v in record.items():
            try:
                clean_record[k] = float(v) if v is not None else 0
            except:
                clean_record[k] = 0
        
        self.lookback_buffer.append(clean_record)
        if len(self.lookback_buffer) > self.max_buffer_size:
            self.lookback_buffer.pop(0)
        
        vib_trend, vib_alert = self.calculate_trend(clean_record, 'vibration_mm_s')
        temp_trend, temp_alert = self.calculate_trend(clean_record, 'bearing_temperature_c')
        
        is_anomaly = prediction.get('is_anomaly', False)
        anomaly_score = prediction.get('score', 0)
        fault_type = prediction.get('fault_type')
        confidence = prediction.get('confidence', 0)
        
        alert_key = f"{self.turbine_id}_{fault_type or 'anomaly'}"
        
        if fault_type and anomaly_score > 0.7 and self.should_alert(alert_key):
            final_status = 'critical'
            final_message = f"🔴 {fault_type} CONFIRMED! Confidence: {confidence:.0%}. Immediate maintenance required."
        elif is_anomaly and anomaly_score > 0.5 and self.should_alert(alert_key):
            final_status = 'anomaly'
            final_message = f"🟠 ANOMALY detected. Possible {fault_type or 'Unknown'}. Score: {anomaly_score:.3f}"
        elif (vib_alert or temp_alert) and self.should_alert(alert_key):
            final_status = 'warning'
            final_message = f"🟡 WARNING: {vib_trend} vibration trend detected"
        else:
            final_status = 'normal'
            final_message = "🟢 System operating normally"
        
        return {
            'anomaly_score': anomaly_score,
            'is_anomaly': is_anomaly,
            'fault_type': fault_type,
            'confidence': confidence,
            'final_status': final_status,
            'final_message': final_message,
            'vibration_trend': vib_trend,
            'temperature_trend': temp_trend
        }
# ============================================
# RISK ENGINE - Smart Alert Prioritization
# ============================================

class RiskEngine:
    def __init__(self):
        # Weight factors for risk calculation
        self.weights = {
            'probability': 0.40,      # Failure probability
            'urgency': 0.30,          # Time to failure
            'asset_criticality': 0.20, # Turbine importance
            'trend': 0.10             # Degradation trend
        }
        
        # Asset criticality based on MW capacity (higher MW = more critical)
        self.asset_criticality = {
            1: {'mw': 50, 'name': 'Unit 1', 'criticality': 50},
            2: {'mw': 100, 'name': 'Unit 2', 'criticality': 75},
            3: {'mw': 75, 'name': 'Unit 3', 'criticality': 60},
            4: {'mw': 120, 'name': 'Unit 4', 'criticality': 90},
            5: {'mw': 60, 'name': 'Unit 5', 'criticality': 55},
            6: {'mw': 90, 'name': 'Unit 6', 'criticality': 70}
        }
        
        # Cost estimates per fault type
        self.cost_estimates = {
            'Bearing_Fault': {'repair': 8500, 'failure': 45000, 'downtime_hours': 12},
            'Overheating_Fault': {'repair': 5200, 'failure': 28000, 'downtime_hours': 8},
            'Cavitation_Fault': {'repair': 12000, 'failure': 65000, 'downtime_hours': 24},
            'General_Anomaly': {'repair': 3500, 'failure': 15000, 'downtime_hours': 6},
            'Anomaly': {'repair': 3500, 'failure': 15000, 'downtime_hours': 6}
        }
    
    def calculate_risk(self, anomaly_score, fault_probability, time_to_failure, 
                       turbine_id, trend_direction):
        """
        Calculate comprehensive risk score (0-100)
        
        Parameters:
        - anomaly_score: 0-1 from isolation forest
        - fault_probability: 0-1 from random forest
        - time_to_failure: estimated days until critical (lower = higher risk)
        - turbine_id: 1-6
        - trend_direction: 'increasing', 'decreasing', 'stable'
        """
        
        # 1. Probability component (0-100)
        probability_score = (fault_probability or anomaly_score) * 100
        
        # 2. Urgency component (inverse of time to failure)
        if time_to_failure and time_to_failure > 0:
            urgency = max(0, min(100, (60 - time_to_failure) / 60 * 100))
        else:
            urgency = 50  # Default medium urgency
        
        # 3. Asset criticality (0-100 based on MW)
        criticality = self.asset_criticality.get(turbine_id, {}).get('criticality', 50)
        
        # 4. Trend component
        if trend_direction == 'increasing':
            trend_score = 80
        elif trend_direction == 'decreasing':
            trend_score = 30
        else:
            trend_score = 50
        
        # Weighted calculation
        risk = (
            self.weights['probability'] * probability_score +
            self.weights['urgency'] * urgency +
            self.weights['asset_criticality'] * criticality +
            self.weights['trend'] * trend_score
        )
        
        return round(min(100, max(0, risk)), 1)
    
    def get_risk_level(self, risk_score):
        """Categorize risk score into levels"""
        if risk_score >= 80:
            return ('Critical', 'Immediate intervention required', '#dc2626')
        elif risk_score >= 60:
            return ('High', 'Maintenance required within 7 days', '#f59e0b')
        elif risk_score >= 40:
            return ('Medium', 'Schedule inspection within 30 days', '#eab308')
        else:
            return ('Low', 'Monitor only', '#10b981')
    
    def get_time_to_failure(self, trend_rate, current_value, threshold, max_days=90):
        """Estimate days until failure based on trend"""
        if trend_rate <= 0.01:
            return None  # No clear trend
        
        if threshold <= current_value:
            return 1  # Already at or above threshold
        
        days = (threshold - current_value) / trend_rate
        return min(max_days, max(1, int(days)))
    
    def get_recommended_action(self, fault_type, risk_score, time_to_failure):
        """Generate prescriptive recommendation based on risk"""
        risk_level = self.get_risk_level(risk_score)[0]
        
        base_actions = {
            'Bearing_Fault': 'Inspect and lubricate bearings',
            'Overheating_Fault': 'Check cooling system and heat exchangers',
            'Cavitation_Fault': 'Inspect runner blades and adjust water flow',
            'General_Anomaly': 'Run full turbine diagnostics'
        }
        
        action = base_actions.get(fault_type, 'Schedule maintenance inspection')
        
        if risk_level == 'Critical':
            action = f"URGENT: {action} - Schedule within 24 hours"
        elif risk_level == 'High':
            action = f"{action} - Schedule within 7 days"
        elif risk_level == 'Medium':
            action = f"{action} - Plan within 30 days"
        
        if time_to_failure and time_to_failure < 14:
            action += f" (Estimated {time_to_failure} days until critical)"
        
        return action
    
    def get_costs(self, fault_type):
        """Get estimated repair and failure costs"""
        return self.cost_estimates.get(fault_type, self.cost_estimates['General_Anomaly'])
    
    def calculate_trend_rate(self, lookback_buffer, key='vibration_mm_s'):
        """Calculate rate of change from lookback buffer"""
        if len(lookback_buffer) < 5:
            return 0
        
        values = []
        for item in lookback_buffer[-10:]:
            try:
                values.append(float(item.get(key, 0)))
            except:
                values.append(0)
        
        if len(values) < 3:
            return 0
        
        # Simple linear trend
        x = list(range(len(values)))
        n = len(x)
        sum_x = sum(x)
        sum_y = sum(values)
        sum_xy = sum([x[i] * values[i] for i in range(n)])
        sum_x2 = sum([x[i]**2 for i in range(n)])
        
        try:
            slope = (n * sum_xy - sum_x * sum_y) / (n * sum_x2 - sum_x**2)
            return slope
        except:
            return 0

# Initialize risk engine
risk_engine = RiskEngine()
    
# ============================================
# CSV REPLAY SERVICE
# ============================================
class CSVReplayService:
    def __init__(self, csv_path, turbine_id, speed_multiplier=1.0):
        self.csv_path = csv_path
        self.turbine_id = turbine_id
        self.speed_multiplier = speed_multiplier
        self.df = None
        self.index = 0
        self.total_records = 0
        self.processed_records = 0
    
    def load(self):
        try:
            self.df = pd.read_csv(self.csv_path)
            self.total_records = len(self.df)
            
            # Map column names
            column_map = {
                'Vibration_mm_s': 'vibration_mm_s',
                'vibration_mm_s': 'vibration_mm_s',
                'Bearing_Temperature_C': 'bearing_temperature_c',
                'bearing_temperature_c': 'bearing_temperature_c',
                'Generator_Active_Power_MW': 'generator_active_power_mw',
                'generator_active_power_mw': 'generator_active_power_mw',
                'Turbine_Speed_RPM': 'turbine_speed_rpm',
                'turbine_speed_rpm': 'turbine_speed_rpm',
                'Turbine_Efficiency': 'turbine_efficiency',
                'turbine_efficiency': 'turbine_efficiency',
                'Operating_Mode': 'operating_mode',
                'operating_mode': 'operating_mode'
            }
            self.df = self.df.rename(columns=column_map)
            
            # Ensure required columns exist
            required = ['vibration_mm_s', 'bearing_temperature_c']
            for col in required:
                if col not in self.df.columns:
                    self.df[col] = 0
            
            self.df = self.df.fillna(0)
            print(f"[CSV] Loaded {self.total_records} records for Turbine {self.turbine_id}")
            return True
        except Exception as e:
            print(f"[CSV] Load error: {e}")
            return False
    
    def get_next_record(self):
        if self.df is None or self.index >= len(self.df):
            self.index = 0
            print(f"[CSV] Looping - restarting for Turbine {self.turbine_id}")
        
        row = self.df.iloc[self.index]
        self.index += 1
        self.processed_records += 1
        
        return {
            'vibration_mm_s': float(row.get('vibration_mm_s', 2.5)),
            'bearing_temperature_c': float(row.get('bearing_temperature_c', 65)),
            'generator_active_power_mw': float(row.get('generator_active_power_mw', 85)),
            'turbine_speed_rpm': float(row.get('turbine_speed_rpm', 150)),
            'turbine_efficiency': float(row.get('turbine_efficiency', 0.92)),
            'guide_vane_opening_percent': float(row.get('guide_vane_opening_percent', 70)),
            'water_flow_index': float(row.get('water_flow_index', 50)),
            'operating_mode': str(row.get('operating_mode', 'Normal'))
        }

# ============================================
# SIMULATED DATA GENERATOR - DRAMATIC VARIATIONS
# ============================================
class SimulatedDataGenerator:
    def __init__(self, turbine_id=1):
        self.turbine_id = turbine_id
        self.step = 0
        self.fault_step = 0
        
        # ============================================
        # UNIQUE BASE VALUES PER TURBINE (Dramatic differences)
        # ============================================
        base_values = {
            1: {
                'vib': 2.4, 'temp': 64, 'power': 86, 'eff': 0.93, 'speed': 150,
                'name': 'Newer unit, good condition',
                'health_desc': 'Excellent'
            },
            2: {
                'vib': 3.0, 'temp': 68, 'power': 80, 'eff': 0.87, 'speed': 147,
                'name': 'Older unit, higher wear',
                'health_desc': 'Degraded'
            },
            3: {
                'vib': 2.2, 'temp': 62, 'power': 92, 'eff': 0.96, 'speed': 153,
                'name': 'Premium unit, best efficiency',
                'health_desc': 'Excellent+'
            },
            4: {
                'vib': 3.3, 'temp': 70, 'power': 76, 'eff': 0.85, 'speed': 146,
                'name': 'High wear unit, needs attention',
                'health_desc': 'Poor'
            },
            5: {
                'vib': 2.7, 'temp': 66, 'power': 85, 'eff': 0.91, 'speed': 149,
                'name': 'Balanced unit, average',
                'health_desc': 'Good'
            },
            6: {
                'vib': 2.3, 'temp': 63, 'power': 89, 'eff': 0.94, 'speed': 152,
                'name': 'Upgraded unit, good efficiency',
                'health_desc': 'Very Good'
            }
        }
        
        b = base_values.get(turbine_id, base_values[1])
        self.base_vib = b['vib']
        self.base_temp = b['temp']
        self.base_power = b['power']
        self.base_eff = b['eff']
        self.base_speed = b['speed']
        self.unit_name = b['name']
        self.health_desc = b['health_desc']
        
        print(f"[Sim] Unit {turbine_id} initialized: {self.unit_name} (Health: {self.health_desc})")
        
        # ============================================
        # VARIATION AMPLITUDES (How much they fluctuate)
        # ============================================
        variation_patterns = {
            1: {'vib_amp': 0.12, 'temp_amp': 0.18, 'power_amp': 2.0, 'noise_level': 'Low'},
            2: {'vib_amp': 0.28, 'temp_amp': 0.32, 'power_amp': 3.2, 'noise_level': 'High'},
            3: {'vib_amp': 0.08, 'temp_amp': 0.12, 'power_amp': 1.5, 'noise_level': 'Very Low'},
            4: {'vib_amp': 0.35, 'temp_amp': 0.40, 'power_amp': 4.0, 'noise_level': 'Very High'},
            5: {'vib_amp': 0.20, 'temp_amp': 0.25, 'power_amp': 2.8, 'noise_level': 'Medium'},
            6: {'vib_amp': 0.10, 'temp_amp': 0.15, 'power_amp': 1.8, 'noise_level': 'Low'}
        }
        pattern = variation_patterns.get(turbine_id, variation_patterns[1])
        self.vib_amp = pattern['vib_amp']
        self.temp_amp = pattern['temp_amp']
        self.power_amp = pattern['power_amp']
        
        # ============================================
        # FAULT SCHEDULES (Different times, different intensities)
        # ============================================
        fault_schedules = {
            1: {'type': 'bearing', 'start_step': 180, 'duration': 70, 'intensity': 'Medium'},
            2: {'type': 'overheating', 'start_step': 150, 'duration': 80, 'intensity': 'High'},
            3: {'type': 'cavitation', 'start_step': 300, 'duration': 50, 'intensity': 'Low'},
            4: {'type': 'bearing', 'start_step': 80, 'duration': 120, 'intensity': 'Severe'},
            5: {'type': 'overheating', 'start_step': 220, 'duration': 65, 'intensity': 'Medium'},
            6: {'type': 'cavitation', 'start_step': 350, 'duration': 45, 'intensity': 'Low'}
        }
        self.fault_config = fault_schedules.get(turbine_id, fault_schedules[1])
        self.fault_active = False
        self.fault_start_step = 0
        
        # ============================================
        # RANDOM SPIKE PROBABILITIES
        # ============================================
        self.spike_probs = {
            1: 0.003,  # 0.3% - Rare
            2: 0.012,  # 1.2% - Frequent
            3: 0.002,  # 0.2% - Very rare
            4: 0.020,  # 2.0% - Very frequent
            5: 0.008,  # 0.8% - Moderate
            6: 0.004   # 0.4% - Rare
        }
        
        # ============================================
        # DEGRADATION RATES (How fast they wear out)
        # ============================================
        self.degradation_rates = {
            1: 0.0005,  # Slow degradation
            2: 0.0020,  # Fast degradation
            3: 0.0003,  # Very slow
            4: 0.0030,  # Very fast
            5: 0.0012,  # Moderate
            6: 0.0008   # Slow-moderate
        }
        
        # Track degradation level
        self.degradation_level = 0
        
        # Track fault severity for progressive effects
        self.fault_severity = 0
    
    def generate(self):
        self.step += 1
        
        # ============================================
        # NATURAL DEGRADATION (Increases over time)
        # ============================================
        degradation_rate = self.degradation_rates.get(self.turbine_id, 0.001)
        self.degradation_level = min(0.5, self.step * degradation_rate)
        
        # Apply degradation to base values
        vib_degradation = self.degradation_level * 2.5
        temp_degradation = self.degradation_level * 5
        eff_degradation = self.degradation_level * 0.08
        
        # ============================================
        # NORMAL VARIATION (Unique per turbine)
        # ============================================
        vib = self.base_vib + random.uniform(-self.vib_amp, self.vib_amp) + vib_degradation
        temp = self.base_temp + random.uniform(-self.temp_amp, self.temp_amp) + temp_degradation
        power = self.base_power + random.uniform(-self.power_amp, self.power_amp)
        eff = self.base_eff + random.uniform(-0.015, 0.015) - eff_degradation
        speed = self.base_speed + random.uniform(-1.2, 1.2)
        
        # ============================================
        # CHECK FOR FAULT START
        # ============================================
        if not self.fault_active and self.step >= self.fault_config['start_step']:
            self.fault_active = True
            self.fault_start_step = self.step
            fault_type = self.fault_config['type']
            intensity = self.fault_config['intensity']
            print(f"[SIM] ⚠️ Unit {self.turbine_id} - {fault_type.upper()} FAULT STARTED! (Intensity: {intensity})")
        
        # ============================================
        # APPLY FAULT EFFECTS (Dramatic differences)
        # ============================================
        if self.fault_active:
            fault_duration = self.step - self.fault_start_step
            fault_type = self.fault_config['type']
            max_duration = self.fault_config['duration']
            
            # Calculate progress (0 to 1)
            progress = min(1.0, fault_duration / max_duration)
            
            # Fault intensity multiplier
            intensity_multiplier = {
                'Low': 0.7,
                'Medium': 1.0,
                'High': 1.5,
                'Severe': 2.0
            }.get(self.fault_config['intensity'], 1.0)
            
            if fault_type == 'bearing':
                # Bearing fault: Vibration spikes dramatically, temperature rises
                vib += 4.5 * intensity_multiplier * progress
                temp += 7.0 * intensity_multiplier * progress
                eff -= 0.20 * intensity_multiplier * progress
                
                # Additional effects based on severity
                if self.fault_config['intensity'] == 'Severe':
                    vib += random.uniform(0.5, 1.5)
                    temp += random.uniform(0.5, 2.0)
                
            elif fault_type == 'overheating':
                # Overheating fault: Temperature spikes dramatically
                temp += 14.0 * intensity_multiplier * progress
                vib += 2.0 * intensity_multiplier * progress
                eff -= 0.12 * intensity_multiplier * progress
                
                # Efficiency drops faster
                if progress > 0.5:
                    eff -= 0.05 * intensity_multiplier
                
            elif fault_type == 'cavitation':
                # Cavitation fault: Random spikes, power loss
                if random.random() < 0.25:
                    vib += random.uniform(3.0, 6.0) * intensity_multiplier
                power -= 10.0 * intensity_multiplier * progress
                eff -= 0.10 * intensity_multiplier * progress
                
                # Acoustic effect simulation
                if random.random() < 0.1:
                    vib += random.uniform(1.0, 2.0)
            
            # End fault after duration
            if fault_duration >= max_duration:
                self.fault_active = False
                print(f"[SIM] ✅ Unit {self.turbine_id} - FAULT RESOLVED (Duration: {fault_duration} steps)")
        
        # ============================================
        # RANDOM SPIKES (Different probabilities per turbine)
        # ============================================
        spike_prob = self.spike_probs.get(self.turbine_id, 0.005)
        if random.random() < spike_prob:
            spike_magnitude = random.uniform(1.0, 3.5)
            vib += spike_magnitude
            print(f"[SIM] ⚡ Unit {self.turbine_id} - Random spike! +{spike_magnitude:.1f} mm/s")
        
        # ============================================
        # OPERATING MODE VARIATIONS
        # ============================================
        mode_weights = ['Normal', 'Normal', 'Normal', 'Normal', 'High_Load', 'Rainy_Season']
        if self.turbine_id == 4:
            mode_weights = ['Normal', 'Normal', 'High_Load', 'High_Load', 'High_Load', 'Rainy_Season']
        elif self.turbine_id == 3:
            mode_weights = ['Normal', 'Normal', 'Normal', 'Normal', 'Normal', 'Dry_Season']
        
        operating_mode = random.choice(mode_weights)
        
        # ============================================
        # CLAMP TO REALISTIC RANGES
        # ============================================
        vib = max(0.5, min(15.0, vib))
        temp = max(50, min(110, temp))
        power = max(40, min(160, power))
        speed = max(140, min(160, speed))
        eff = max(0.65, min(0.99, eff))
        
        # Calculate current health status for logging
        health_status = "HEALTHY"
        if vib > 7.0 or temp > 95:
            health_status = "CRITICAL"
        elif vib > 5.0 or temp > 88:
            health_status = "WARNING"
        elif self.fault_active:
            health_status = "FAULT ACTIVE"
        
        # Log significant changes
        if self.step % 50 == 0:
            print(f"[SIM] Unit {self.turbine_id} Status: Vib={vib:.2f}, Temp={temp:.1f}, "
                  f"Health={health_status}, Fault={self.fault_config['type'] if self.fault_active else 'None'}")
        
        return {
            'vibration_mm_s': round(vib, 3),
            'bearing_temperature_c': round(temp, 2),
            'generator_active_power_mw': round(power, 2),
            'turbine_speed_rpm': round(speed, 2),
            'turbine_efficiency': round(eff, 4),
            'guide_vane_opening_percent': round(65 + (power/160)*30 + random.uniform(-3, 3), 2),
            'water_flow_index': round(power / 1.8 + random.uniform(-4, 4), 2),
            'operating_mode': operating_mode
        }
# ============================================
# BACKGROUND WORKER - WITH RISK ENGINE
# ============================================
def background_worker():
    print("[Worker] Started - waiting for data...")
    while True:
        try:
            data = data_queue.get(timeout=2)
            if data is None:
                continue
            
            turbine_id = data['turbine_id']
            record = data['record']
            timestamp = data.get('timestamp', datetime.now())
            source_type = data.get('source_type', 'simulated')
            
            if turbine_id not in processors:
                processors[turbine_id] = RealtimeProcessor(turbine_id)
            
            processor = processors[turbine_id]
            prediction = ai_model.predict(record)
            result = processor.process(record, prediction)
            
            # Clean data for JSON
            clean_record = {
                'vibration_mm_s': float(record.get('vibration_mm_s', 0)),
                'bearing_temperature_c': float(record.get('bearing_temperature_c', 0)),
                'generator_active_power_mw': float(record.get('generator_active_power_mw', 0)),
                'turbine_speed_rpm': float(record.get('turbine_speed_rpm', 0)),
                'turbine_efficiency': float(record.get('turbine_efficiency', 0)),
                'guide_vane_opening_percent': float(record.get('guide_vane_opening_percent', 0)),
                'water_flow_index': float(record.get('water_flow_index', 0)),
                'operating_mode': str(record.get('operating_mode', 'Normal'))
            }
            
            clean_prediction = {
                'is_anomaly': bool(prediction.get('is_anomaly', False)),
                'confidence': float(prediction.get('confidence', 0.95)),
                'score': float(prediction.get('score', 0)),
                'fault_type': str(prediction.get('fault_type')) if prediction.get('fault_type') else None,
                'health_score': float(prediction.get('health_score', 85))
            }
            
            clean_result = {
                'anomaly_score': float(result.get('anomaly_score', 0)),
                'is_anomaly': bool(result.get('is_anomaly', False)),
                'fault_type': str(result.get('fault_type')) if result.get('fault_type') else None,
                'confidence': float(result.get('confidence', 0)),
                'final_status': str(result.get('final_status', 'normal')),
                'final_message': str(result.get('final_message', '')),
                'vibration_trend': str(result.get('vibration_trend', 'stable'))
            }
            
            with processing_lock:
                latest_readings[turbine_id] = {
                    'record': clean_record,
                    'prediction': clean_prediction,
                    'result': clean_result,
                    'timestamp': timestamp.isoformat()
                }
            
            # Store in database
            conn = get_db()
            if conn:
                cursor = conn.cursor()
                try:
                    cursor.execute("""
                        INSERT INTO sensor_data (turbine_id, timestamp, vibration_mm_s, bearing_temperature_c,
                         generator_active_power_mw, turbine_speed_rpm, turbine_efficiency,
                         guide_vane_opening_percent, water_flow_index, operating_mode, source_type,
                         confidence_score, is_anomaly, anomaly_score, processed)
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 1)
                    """, (turbine_id, timestamp, clean_record['vibration_mm_s'], clean_record['bearing_temperature_c'],
                          clean_record['generator_active_power_mw'], clean_record['turbine_speed_rpm'],
                          clean_record['turbine_efficiency'], clean_record['guide_vane_opening_percent'],
                          clean_record['water_flow_index'], clean_record['operating_mode'], source_type,
                          clean_prediction['confidence'], 1 if clean_prediction['is_anomaly'] else 0,
                          clean_prediction['score']))
                    sensor_id = cursor.lastrowid
                    
                    cursor.execute("""
                        INSERT INTO anomaly_detections (sensor_data_id, turbine_id, timestamp,
                         ensemble_confidence, is_anomaly, anomaly_type)
                        VALUES (%s, %s, %s, %s, %s, %s)
                    """, (sensor_id, turbine_id, timestamp, clean_prediction['confidence'],
                          1 if clean_prediction['is_anomaly'] else 0, clean_prediction['fault_type']))
                    
                    if clean_prediction['is_anomaly']:
                        severity = 'Critical' if clean_prediction['score'] > 0.7 else 'Warning'
                        fault_type = clean_prediction['fault_type'] or 'Anomaly'
                        
                        # Get risk values (with defaults if columns missing)
                        risk_score = 0
                        risk_level = 'Low'
                        time_to_failure = None
                        recommended_action = risk_engine.get_recommended_action(fault_type, 0, None)
                        estimated_repair_cost = None
                        potential_failure_cost = None
                        
                        # Only calculate risk if RiskEngine is available
                        if risk_engine:
                            trend_direction = clean_result.get('vibration_trend', 'stable')
                            trend_rate = risk_engine.calculate_trend_rate(processor.lookback_buffer, 'vibration_mm_s')
                            current_vib = clean_record.get('vibration_mm_s', 2.5)
                            vib_threshold = 7.0
                            time_to_failure = risk_engine.get_time_to_failure(trend_rate, current_vib, vib_threshold)
                            risk_score = risk_engine.calculate_risk(
                                clean_prediction['score'],
                                clean_prediction['confidence'],
                                time_to_failure,
                                turbine_id,
                                trend_direction
                            )
                            risk_level = risk_engine.get_risk_level(risk_score)[0]
                            recommended_action = risk_engine.get_recommended_action(fault_type, risk_score, time_to_failure)
                            costs = risk_engine.get_costs(fault_type)
                            estimated_repair_cost = costs['repair']
                            potential_failure_cost = costs['failure']
                        
                        cursor.execute("""
                            INSERT INTO alerts (
                                turbine_id, alert_type, severity, message, 
                                detected_value, threshold_value, status,
                                risk_score, risk_level, time_to_failure_days,
                                recommended_action, estimated_repair_cost, potential_failure_cost
                            ) VALUES (%s, %s, %s, %s, %s, %s, 'New', %s, %s, %s, %s, %s, %s)
                        """, (
                            turbine_id, fault_type, severity, 
                            f"{fault_type} detected by AI analysis",
                            clean_prediction['score'], 0.35,
                            risk_score, risk_level, time_to_failure,
                            recommended_action, estimated_repair_cost, potential_failure_cost
                        ))
                        
                        # ============================================
                        # RISK ENGINE CALCULATIONS
                        # ============================================
                        
                        # Get trend direction
                        trend_direction = clean_result.get('vibration_trend', 'stable')
                        
                        # Calculate trend rate from lookback buffer
                        trend_rate = risk_engine.calculate_trend_rate(processor.lookback_buffer, 'vibration_mm_s')
                        
                        # Estimate time to failure
                        current_vib = clean_record.get('vibration_mm_s', 2.5)
                        vib_threshold = 7.0  # Critical vibration threshold (mm/s)
                        time_to_failure = risk_engine.get_time_to_failure(trend_rate, current_vib, vib_threshold)
                        
                        # Calculate risk score
                        risk_score = risk_engine.calculate_risk(
                            clean_prediction['score'],
                            clean_prediction['confidence'],
                            time_to_failure,
                            turbine_id,
                            trend_direction
                        )
                        
                        # Get risk level
                        risk_level, risk_message, risk_color = risk_engine.get_risk_level(risk_score)
                        
                        # Get recommended action
                        recommended_action = risk_engine.get_recommended_action(
                            fault_type, risk_score, time_to_failure
                        )
                        
                        # Get cost estimates
                        costs = risk_engine.get_costs(fault_type)
                        
                        # Create smart alert message
                        smart_message = f"""
                        SMART ALERT: {fault_type} detected on Unit {turbine_id}
                        Confidence: {clean_prediction['confidence']:.0%}
                        Risk Level: {risk_level} ({risk_score:.0f}%)
                        Time to Failure: {time_to_failure if time_to_failure else 'Unknown'} days
                        Recommended Action: {recommended_action}
                        """
                        
                        cursor.execute("""
                            INSERT INTO alerts (
                                turbine_id, alert_type, severity, message, 
                                detected_value, threshold_value, status,
                                risk_score, risk_level, time_to_failure_days,
                                recommended_action, estimated_repair_cost, potential_failure_cost
                            ) VALUES (%s, %s, %s, %s, %s, %s, 'New', %s, %s, %s, %s, %s, %s)
                        """, (
                            turbine_id, fault_type, severity, smart_message,
                            clean_prediction['score'], 0.35,
                            risk_score, risk_level, time_to_failure,
                            recommended_action, costs['repair'], costs['failure']
                        ))
                        
                        print(f"[RISK] Unit {turbine_id}: {fault_type} - Risk: {risk_level} ({risk_score:.0f}%) - TTF: {time_to_failure if time_to_failure else 'N/A'} days")
                    
                    conn.commit()
                except Exception as e:
                    print(f"DB Error: {e}")
                finally:
                    cursor.close()
                    conn.close()
            
            # Send WebSocket updates
            ws_data = {
                'turbine_id': turbine_id,
                'record': clean_record,
                'prediction': clean_prediction,
                'result': clean_result,
                'timestamp': timestamp.isoformat(),
                'source_type': source_type
            }
            
            socketio.emit('sensor_update', ws_data, room=f'turbine_{turbine_id}')
            socketio.emit('dashboard_update', {
                'turbine_id': turbine_id,
                'health_score': clean_prediction['health_score'],
                'anomaly_score': clean_prediction['score'],
                'status': clean_result['final_status']
            }, room='dashboard')
            
        except queue.Empty:
            pass
        except Exception as e:
            print(f"Worker error: {e}")

threading.Thread(target=background_worker, daemon=True).start()
print("[Worker] Thread started")

# ============================================
# WEBSOCKET HANDLERS
# ============================================
@socketio.on('connect')
def handle_connect():
    print(f"[WS] Client connected: {request.sid}")

@socketio.on('subscribe_turbine')
def handle_subscribe_turbine(data):
    try:
        if isinstance(data, dict):
            turbine_id = data.get('turbine_id')
        else:
            turbine_id = data
        
        if turbine_id:
            turbine_id = int(turbine_id)
            join_room(f'turbine_{turbine_id}')
            if turbine_id in latest_readings:
                emit('sensor_update', latest_readings[turbine_id])
    except Exception as e:
        print(f"[WS] Subscribe error: {e}")

@socketio.on('subscribe_dashboard')
def handle_subscribe_dashboard():
    join_room('dashboard')

# ============================================
# API ENDPOINTS
# ============================================
@app.route('/api/alerts')
@login_required
def api_get_alerts():
    """Get recent active alerts for dashboard"""
    conn = get_db()
    alerts = []
    if conn:
        try:
            cursor = conn.cursor(dictionary=True)
            cursor.execute("""
                SELECT 
                    id, 
                    turbine_id, 
                    alert_type, 
                    severity, 
                    message, 
                    status, 
                    created_at,
                    risk_score,
                    risk_level,
                    time_to_failure_days,
                    recommended_action
                FROM alerts 
                WHERE status IN ('New', 'Acknowledged', 'Investigating')
                ORDER BY 
                    CASE risk_level
                        WHEN 'Critical' THEN 1
                        WHEN 'High' THEN 2
                        WHEN 'Medium' THEN 3
                        WHEN 'Low' THEN 4
                        ELSE 5
                    END,
                    created_at DESC
                LIMIT 50
            """)
            alerts = cursor.fetchall()
            
            # Convert datetime to string
            for alert in alerts:
                if alert.get('created_at'):
                    alert['created_at'] = alert['created_at'].isoformat()
            
            cursor.close()
        except Exception as e:
            print(f"Alerts API error: {e}")
        finally:
            conn.close()
    
    return jsonify(alerts)

@app.route('/api/alert/<int:alert_id>/details')
@login_required
def api_alert_details(alert_id):
    """Get detailed alert information"""
    conn = get_db()
    if conn:
        cursor = conn.cursor(dictionary=True)
        cursor.execute("""
            SELECT a.*, u1.username as acknowledged_by_name, u2.username as resolved_by_name
            FROM alerts a
            LEFT JOIN users u1 ON a.acknowledged_by = u1.id
            LEFT JOIN users u2 ON a.resolved_by = u2.id
            WHERE a.id = %s
        """, (alert_id,))
        alert = cursor.fetchone()
        cursor.close()
        conn.close()
        return jsonify(alert)
    return jsonify({})
@app.route('/api/alerts/history')
@login_required
def api_alerts_history():
    """Get archived alerts with filtering"""
    conn = get_db()
    if not conn:
        return jsonify({'alerts': [], 'total': 0, 'page': 1, 'total_pages': 1})
    
    try:
        # Get parameters
        page = int(request.args.get('page', 1))
        per_page = int(request.args.get('per_page', 25))
        start_date = request.args.get('start_date')
        end_date = request.args.get('end_date')
        turbine_id = request.args.get('turbine_id')
        risk_level = request.args.get('risk_level')
        status = request.args.get('status')
        
        offset = (page - 1) * per_page
        
        # Build query - FIXED: Use proper column names
        query = """
            SELECT 
                a.id,
                a.turbine_id,
                a.alert_type,
                a.severity,
                a.message,
                a.status,
                a.created_at,
                a.risk_score,
                a.risk_level,
                a.time_to_failure_days,
                a.recommended_action,
                a.detected_value,
                a.threshold_value,
                a.resolution_notes,
                u.username as acknowledged_by_name
            FROM alerts a
            LEFT JOIN users u ON a.acknowledged_by = u.id
            WHERE 1=1
        """
        count_query = "SELECT COUNT(*) as total FROM alerts WHERE 1=1"
        params = []
        
        # Add date filters - use created_at column
        if start_date:
            query += " AND DATE(a.created_at) >= %s"
            count_query += " AND DATE(created_at) >= %s"
            params.append(start_date)
        
        if end_date:
            query += " AND DATE(a.created_at) <= %s"
            count_query += " AND DATE(created_at) <= %s"
            params.append(end_date)
        
        # Add turbine filter
        if turbine_id and turbine_id != 'all':
            query += " AND a.turbine_id = %s"
            count_query += " AND turbine_id = %s"
            params.append(int(turbine_id))
        
        # Add risk level filter
        if risk_level and risk_level != 'all':
            query += " AND a.risk_level = %s"
            count_query += " AND risk_level = %s"
            params.append(risk_level)
        
        # Add status filter
        if status and status != 'all':
            query += " AND a.status = %s"
            count_query += " AND status = %s"
            params.append(status)
        
        # Add ordering
        query += " ORDER BY a.created_at DESC LIMIT %s OFFSET %s"
        
        # Execute count query
        cursor = conn.cursor(dictionary=True)
        cursor.execute(count_query, params)
        total = cursor.fetchone()['total']
        total_pages = (total + per_page - 1) // per_page if total > 0 else 1
        
        # Execute main query with pagination
        cursor.execute(query, params + [per_page, offset])
        alerts = cursor.fetchall()
        
        cursor.close()
        conn.close()
        
        # Convert datetime objects to strings for JSON serialization
        for alert in alerts:
            if alert.get('created_at'):
                alert['created_at'] = alert['created_at'].isoformat()
        
        return jsonify({
            'alerts': alerts,
            'total': total,
            'page': page,
            'per_page': per_page,
            'total_pages': total_pages
        })
        
    except Exception as e:
        print(f"Alerts history error: {e}")
        import traceback
        traceback.print_exc()
        return jsonify({
            'alerts': [],
            'total': 0,
            'page': 1,
            'per_page': per_page,
            'total_pages': 1,
            'error': str(e)
        }), 500

@app.route('/api/alerts/clear/<int:alert_id>', methods=['POST'])
@login_required
@role_required('Admin')
def api_clear_alert(alert_id):
    """Admin can clear/archive alerts"""
    conn = get_db()
    if conn:
        cursor = conn.cursor()
        cursor.execute("""
            UPDATE alerts 
            SET status = 'Resolved', 
                resolved_by = %s, 
                resolved_at = NOW(),
                resolution_notes = 'Cleared by admin'
            WHERE id = %s
        """, (session.get('user_id'), alert_id))
        conn.commit()
        cursor.close()
        conn.close()
        return jsonify({'success': True})
    return jsonify({'success': False})

@app.route('/api/alert/<int:alert_id>/acknowledge', methods=['POST'])
@login_required
def api_acknowledge_alert(alert_id):
    conn = get_db()
    if conn:
        cursor = conn.cursor()
        cursor.execute("""
            UPDATE alerts SET status = 'Acknowledged', acknowledged_by = %s, acknowledged_at = NOW()
            WHERE id = %s AND status = 'New'
        """, (session.get('user_id'), alert_id))
        conn.commit()
        cursor.close()
        conn.close()
        return jsonify({'success': True})
    return jsonify({'success': False})

@app.route('/alerts/history')
@login_required
def alerts_history():
    """Page to view archived alerts"""
    return render_template('alerts_history.html')

@app.route('/api/maintenance/schedules')
@login_required
def api_get_maintenance_schedules():
    """Get all maintenance schedules with proper formatting"""
    conn = get_db()
    schedules = []
    if conn:
        cursor = conn.cursor(dictionary=True)
        cursor.execute("""
            SELECT 
                ms.id,
                ms.turbine_id,
                ms.title,
                ms.description,
                ms.maintenance_type,
                ms.priority,
                ms.assigned_team,
                DATE_FORMAT(ms.scheduled_date, '%Y-%m-%d') as scheduled_date,
                ms.estimated_duration_hours,
                ms.status,
                DATE_FORMAT(ms.created_at, '%Y-%m-%d %H:%i') as created_at,
                u.username as created_by_name
            FROM maintenance_schedules ms
            LEFT JOIN users u ON ms.created_by = u.id
            ORDER BY 
                CASE ms.priority
                    WHEN 'Critical' THEN 1
                    WHEN 'High' THEN 2
                    WHEN 'Medium' THEN 3
                    WHEN 'Low' THEN 4
                END,
                ms.scheduled_date ASC
        """)
        schedules = cursor.fetchall()
        cursor.close()
        conn.close()
    
    # Ensure assigned_team has a value
    for s in schedules:
        if not s.get('assigned_team') or s['assigned_team'] == '':
            s['assigned_team'] = 'Not Assigned'
        if not s.get('created_by_name'):
            s['created_by_name'] = 'System'
    
    return jsonify(schedules)

@app.route('/api/upload/history')
@login_required
def upload_history():
    conn = get_db()
    if conn:
        cursor = conn.cursor(dictionary=True)
        cursor.execute("SELECT filename, upload_date, records, status FROM upload_history ORDER BY upload_date DESC LIMIT 20")
        history = cursor.fetchall()
        cursor.close()
        conn.close()
        return jsonify(history)
    return jsonify([])

@app.route('/api/activity/recent')
@login_required
@role_required('Admin')
def api_recent_activity():
    conn = get_db()
    if conn:
        cursor = conn.cursor(dictionary=True)
        cursor.execute("SELECT username, action, timestamp FROM user_activity ORDER BY timestamp DESC LIMIT 20")
        activity = cursor.fetchall()
        cursor.close()
        conn.close()
        return jsonify(activity)
    return jsonify([])

@app.route('/api/realtime/start_simulated/<int:turbine_id>', methods=['POST'])
def api_start_simulated(turbine_id):
    if turbine_id in active_sources:
        active_sources[turbine_id]['running'] = False
        time.sleep(0.5)
    
    generator = SimulatedDataGenerator(turbine_id)
    
    def run():
        active_sources[turbine_id] = {'running': True, 'generator': generator}
        while active_sources[turbine_id].get('running', False):
            data_queue.put({
                'turbine_id': turbine_id,
                'record': generator.generate(),
                'timestamp': datetime.now(),
                'source_type': 'simulated'
            })
            time.sleep(5)
    
    threading.Thread(target=run, daemon=True).start()
    return jsonify({'success': True, 'message': f'Simulation started for Unit {turbine_id}'})

@app.route('/api/realtime/stop/<int:turbine_id>', methods=['POST'])
def api_stop_source(turbine_id):
    if turbine_id in active_sources:
        active_sources[turbine_id]['running'] = False
        del active_sources[turbine_id]
        return jsonify({'success': True})
    return jsonify({'success': False})

@app.route('/api/realtime/upload_and_replay', methods=['POST'])
@login_required
@role_required('Admin', 'Engineer')
def api_upload_and_replay():
    try:
        if 'file' not in request.files:
            return jsonify({'success': False, 'message': 'No file uploaded'})
        
        file = request.files['file']
        turbine_id = int(request.form.get('turbine_id', 1))
        speed = float(request.form.get('speed_multiplier', 1))
        
        if not file.filename.endswith('.csv'):
            return jsonify({'success': False, 'message': 'Please upload CSV file'})
        
        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
        filename = f"replay_{turbine_id}_{timestamp}_{file.filename}"
        filepath = os.path.join(app.config['UPLOAD_FOLDER'], filename)
        file.save(filepath)
        
        replay = CSVReplayService(filepath, turbine_id, speed)
        if not replay.load():
            return jsonify({'success': False, 'message': 'Failed to load CSV'})
        
        def run():
            active_sources[turbine_id] = {'running': True, 'type': 'csv_replay'}
            while active_sources[turbine_id].get('running', False):
                record = replay.get_next_record()
                data_queue.put({
                    'turbine_id': turbine_id,
                    'record': record,
                    'timestamp': datetime.now(),
                    'source_type': 'csv_replay'
                })
                time.sleep(5 / max(0.1, speed))
        
        threading.Thread(target=run, daemon=True).start()
        return jsonify({'success': True, 'message': f'CSV Replay started for Unit {turbine_id}'})
    except Exception as e:
        return jsonify({'success': False, 'message': str(e)})

# ============================================
# ANOMALY DETECTION ROUTES
# ============================================
@app.route('/api/anomalies/<int:turbine_id>')
@login_required
def api_get_anomalies(turbine_id):
    """Get anomalies for specific turbine with alert info"""
    conn = get_db()
    anomalies = []
    if conn:
        cursor = conn.cursor(dictionary=True)
        cursor.execute("""
            SELECT ad.*, a.id as alert_id, a.severity, a.status as alert_status,
                   a.risk_score, a.risk_level, a.recommended_action
            FROM anomaly_detections ad
            LEFT JOIN alerts a ON ad.id = a.anomaly_detection_id
            WHERE ad.turbine_id = %s
            ORDER BY ad.timestamp DESC
            LIMIT 500
        """, (turbine_id,))
        anomalies = cursor.fetchall()
        cursor.close()
        conn.close()
    return jsonify(anomalies)

@app.route('/api/anomalies/<int:anomaly_id>/acknowledge', methods=['POST'])
@login_required
def api_acknowledge_anomaly(anomaly_id):
    conn = get_db()
    if conn:
        cursor = conn.cursor()
        cursor.execute("""
            UPDATE alerts a
            JOIN anomaly_detections ad ON a.anomaly_detection_id = ad.id
            SET a.status = 'Acknowledged', a.acknowledged_by = %s, a.acknowledged_at = NOW()
            WHERE ad.id = %s AND a.status = 'New'
        """, (session.get('user_id'), anomaly_id))
        conn.commit()
        cursor.close()
        conn.close()
        return jsonify({'success': True})
    return jsonify({'success': False})

@app.route('/api/anomalies/clear-acknowledged', methods=['POST'])
@login_required
@role_required('Admin', 'Engineer')
def api_clear_acknowledged_anomalies():
    """Clear acknowledged anomalies (soft delete) - Admin/Engineer only"""
    try:
        data = request.get_json()
        turbine_id = data.get('turbine_id')
        
        if not turbine_id:
            return jsonify({'success': False, 'error': 'turbine_id required'}), 400
        
        conn = get_db()
        if not conn:
            return jsonify({'success': False, 'error': 'Database connection failed'}), 500
        
        cursor = conn.cursor()
        
        # Update alerts to Resolved for acknowledged anomalies
        cursor.execute("""
            UPDATE alerts a
            JOIN anomaly_detections ad ON a.anomaly_detection_id = ad.id
            SET a.status = 'Resolved', 
                a.resolved_by = %s, 
                a.resolved_at = NOW(),
                a.resolution_notes = 'Cleared by user'
            WHERE a.status = 'Acknowledged' 
            AND ad.turbine_id = %s
        """, (session.get('user_id'), turbine_id))
        
        affected_rows = cursor.rowcount
        conn.commit()
        cursor.close()
        conn.close()
        
        return jsonify({
            'success': True, 
            'message': f'Cleared {affected_rows} acknowledged anomalies'
        })
        
    except Exception as e:
        print(f"Error clearing anomalies: {e}")
        return jsonify({'success': False, 'error': str(e)}), 500

# ============================================
# RECOMMENDATIONS ROUTES
# ============================================
@app.route('/api/recommendations')
@login_required
def api_get_recommendations():
    conn = get_db()
    recs = []
    if conn:
        cursor = conn.cursor(dictionary=True)
        cursor.execute("""
            SELECT * FROM maintenance_recommendations
            WHERE status = 'Pending'
            ORDER BY 
                CASE priority
                    WHEN 'Critical' THEN 1 WHEN 'High' THEN 2
                    WHEN 'Medium' THEN 3 ELSE 4
                END,
                confidence_score DESC
        """)
        recs = cursor.fetchall()
        cursor.close()
        conn.close()
    return jsonify(recs)

@app.route('/api/recommendation/<int:rec_id>/approve', methods=['POST'])
@login_required
def approve_recommendation(rec_id):
    conn = get_db()
    if conn:
        cursor = conn.cursor()
        cursor.execute("UPDATE maintenance_recommendations SET status = 'Approved' WHERE id = %s", (rec_id,))
        conn.commit()
        cursor.close()
        conn.close()
        return jsonify({'success': True})
    return jsonify({'success': False})

@app.route('/api/recommendation/<int:rec_id>/reject', methods=['POST'])
@login_required
def reject_recommendation(rec_id):
    conn = get_db()
    if conn:
        cursor = conn.cursor()
        cursor.execute("UPDATE maintenance_recommendations SET status = 'Rejected' WHERE id = %s", (rec_id,))
        conn.commit()
        cursor.close()
        conn.close()
        return jsonify({'success': True})

# ============================================
# PAGE ROUTES
# ============================================
@app.route('/')
def index():
    return redirect(url_for('login'))

@app.route('/login', methods=['GET', 'POST'])
def login():
    if request.method == 'POST':
        create_default_users()
        username = request.form.get('username', '').strip()
        password = hash_password(request.form.get('password', ''))
        
        conn = get_db()
        if conn:
            cursor = conn.cursor(dictionary=True)
            cursor.execute("SELECT * FROM users WHERE username=%s AND is_active=1", (username,))
            user = cursor.fetchone()
            cursor.close()
            conn.close()
            
            if user and user['password_hash'] == password:
                session['user_id'] = user['id']
                session['username'] = user['username']
                session['role'] = user['role']
                flash(f'Welcome {username}!', 'success')
                return redirect(url_for('dashboard'))
            else:
                flash('Invalid credentials', 'danger')
    return render_template('login.html')

@app.route('/logout')
def logout():
    session.clear()
    flash('Logged out', 'info')
    return redirect(url_for('login'))

@app.route('/dashboard')
@login_required
def dashboard():
    return render_template('dashboard.html', pending_maintenance=0)

@app.route('/anomalies/<int:turbine_id>')
@login_required
def view_anomalies(turbine_id):
    return render_template('anomaly_detection.html', turbine_id=turbine_id, anomalies=[])

@app.route('/health')
@login_required
def health_monitoring():
    return render_template('health_monitoring.html', health_data=[], trend_data=[])

@app.route('/compare')
@login_required
def compare_turbines():
    return render_template('multi_turbine.html', comparison=[])

@app.route('/recommendations')
@login_required
def recommendations():
    conn = get_db()
    recs = []
    if conn:
        cursor = conn.cursor(dictionary=True)
        cursor.execute("""
            SELECT * FROM maintenance_recommendations
            WHERE status = 'Pending'
            ORDER BY 
                CASE priority
                    WHEN 'Critical' THEN 1 WHEN 'High' THEN 2
                    WHEN 'Medium' THEN 3 ELSE 4
                END,
                confidence_score DESC
        """)
        recs = cursor.fetchall()
        cursor.close()
        conn.close()
    return render_template('recommendations.html', recommendations=recs)

@app.route('/generate-recommendations', methods=['POST'])
@login_required
@role_required('Admin', 'Engineer')
def generate_recommendations():
    conn = get_db()
    generated = 0
    if conn:
        cursor = conn.cursor(dictionary=True)
        cursor.execute("""
            SELECT turbine_id, anomaly_type, COUNT(*) as cnt, AVG(ensemble_confidence) as avg_conf
            FROM anomaly_detections
            WHERE is_anomaly=1 AND timestamp >= DATE_SUB(NOW(), INTERVAL 14 DAY)
            GROUP BY turbine_id, anomaly_type
            HAVING COUNT(*) >= 2
        """)
        grouped = cursor.fetchall()
        
        for row in grouped:
            if row['anomaly_type'] == 'Bearing_Fault':
                text = f"Turbine {row['turbine_id']}: Bearing inspection required. {row['cnt']} anomalies detected."
                action = "Inspect Bearings"
                priority = "High"
            elif row['anomaly_type'] == 'Overheating_Fault':
                text = f"Turbine {row['turbine_id']}: Cooling system check needed."
                action = "Check Cooling System"
                priority = "High"
            elif row['anomaly_type'] == 'Cavitation_Fault':
                text = f"Turbine {row['turbine_id']}: Cavitation detected. Inspect runner blades."
                action = "Inspect Runner Blades"
                priority = "Medium"
            else:
                text = f"Turbine {row['turbine_id']}: General anomaly pattern detected. Run diagnostics."
                action = "Run Diagnostics"
                priority = "Medium"
            
            cursor.execute("""
                INSERT INTO maintenance_recommendations
                (turbine_id, recommendation_text, reason, confidence_score, priority, suggested_action, status)
                VALUES (%s, %s, %s, %s, %s, %s, 'Pending')
            """, (row['turbine_id'], text, f"{row['cnt']} anomalies detected", row['avg_conf'], priority, action))
            generated += 1
        
        conn.commit()
        cursor.close()
        conn.close()
    
    flash(f'Generated {generated} recommendations', 'success')
    return redirect(url_for('recommendations'))

@app.route('/maintenance', methods=['GET', 'POST'])
@login_required
def maintenance_scheduling():
    if request.method == 'POST':
        if session.get('role') not in ['Admin', 'Supervisor', 'Engineer']:
            flash('Permission denied', 'danger')
            return redirect(url_for('maintenance_scheduling'))
        
        conn = get_db()
        if conn:
            cursor = conn.cursor()
            try:
                cursor.execute("""
                    INSERT INTO maintenance_schedules
                    (turbine_id, title, description, maintenance_type, priority,
                     assigned_team, scheduled_date, estimated_duration_hours, created_by, status)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, 'Scheduled')
                """, (
                    request.form.get('turbine_id'),
                    request.form.get('title'),
                    request.form.get('description', ''),
                    request.form.get('maintenance_type', 'Preventive'),
                    request.form.get('priority', 'Medium'),
                    request.form.get('assigned_team', 'Not Assigned'),  # Default if empty
                    request.form.get('scheduled_date'),
                    request.form.get('estimated_duration', 4),
                    session.get('user_id')
                ))
                conn.commit()
                flash('Maintenance scheduled successfully!', 'success')
            except Exception as e:
                print(f"Error creating maintenance: {e}")
                flash(f'Error: {str(e)}', 'danger')
            finally:
                cursor.close()
                conn.close()
        return redirect(url_for('maintenance_scheduling'))
    
    # GET - Display schedules
    conn = get_db()
    schedules = []
    if conn:
        cursor = conn.cursor(dictionary=True)
        cursor.execute("""
            SELECT ms.*, u.username as created_by_name
            FROM maintenance_schedules ms
            LEFT JOIN users u ON ms.created_by = u.id
            ORDER BY 
                CASE priority
                    WHEN 'Critical' THEN 1
                    WHEN 'High' THEN 2
                    WHEN 'Medium' THEN 3
                    WHEN 'Low' THEN 4
                END,
                scheduled_date ASC
        """)
        schedules = cursor.fetchall()
        cursor.close()
        conn.close()
    
    return render_template('maintenance.html', schedules=schedules)

@app.route('/maintenance/<int:schedule_id>/<action>', methods=['POST'])
@login_required
def update_maintenance_status(schedule_id, action):
    status_map = {'start': 'In_Progress', 'complete': 'Completed', 'cancel': 'Cancelled'}
    if action not in status_map:
        return jsonify({'success': False}), 400
    
    conn = get_db()
    if conn:
        cursor = conn.cursor()
        if action == 'delete':
            cursor.execute("DELETE FROM maintenance_schedules WHERE id = %s", (schedule_id,))
        else:
            cursor.execute("UPDATE maintenance_schedules SET status = %s WHERE id = %s", (status_map[action], schedule_id))
        conn.commit()
        cursor.close()
        conn.close()
        return jsonify({'success': True})
    return jsonify({'success': False})
@app.route('/maintenance/<int:schedule_id>/delete', methods=['POST'])
@login_required
def delete_maintenance(schedule_id):
    """Delete a maintenance schedule - Admin only"""
    # Check if user is Admin
    if session.get('role') != 'Admin':
        return jsonify({'success': False, 'error': 'Admin permission required'}), 403
    
    conn = get_db()
    if not conn:
        return jsonify({'success': False, 'error': 'Database connection failed'}), 500
    
    cursor = conn.cursor()
    try:
        # First check if the schedule exists
        cursor.execute("SELECT id FROM maintenance_schedules WHERE id = %s", (schedule_id,))
        if not cursor.fetchone():
            return jsonify({'success': False, 'error': 'Schedule not found'}), 404
        
        # Delete the schedule
        cursor.execute("DELETE FROM maintenance_schedules WHERE id = %s", (schedule_id,))
        conn.commit()
        
        # Notify WebSocket clients
        socketio.emit('maintenance_update', {'action': 'delete', 'schedule_id': schedule_id})
        
        return jsonify({'success': True})
    except Exception as e:
        print(f"Delete error: {e}")
        return jsonify({'success': False, 'error': str(e)})
    finally:
        cursor.close()
        conn.close()

@app.route('/reports')
@login_required
def reports():
    conn = get_db()
    reports_list = []
    summary = {'turbines': 6, 'total_anomalies': 0, 'avg_health': 85}
    if conn:
        cursor = conn.cursor(dictionary=True)
        cursor.execute("SELECT COUNT(*) as total FROM anomaly_detections WHERE timestamp >= DATE_SUB(NOW(), INTERVAL 30 DAY)")
        result = cursor.fetchone()
        summary['total_anomalies'] = result['total'] if result else 0
        cursor.execute("SELECT AVG(ensemble_confidence) as avg FROM anomaly_detections WHERE timestamp >= DATE_SUB(NOW(), INTERVAL 30 DAY)")
        result = cursor.fetchone()
        summary['avg_health'] = round((result['avg'] or 0.85) * 100, 1)
        cursor.execute("SELECT * FROM historical_reports ORDER BY generated_at DESC LIMIT 30")
        reports_list = cursor.fetchall()
        cursor.close()
        conn.close()
    return render_template('reports.html', reports=reports_list, summary=summary)

@app.route('/generate-report', methods=['POST'])
@login_required
def generate_report():
    report_type = request.form.get('report_type')
    turbine_id = request.form.get('turbine_id', 'all')
    start_date = request.form.get('start_date')
    end_date = request.form.get('end_date')
    file_format = request.form.get('format', 'csv')
    
    conn = get_db()
    if not conn:
        flash('Database error', 'danger')
        return redirect(url_for('reports'))
    
    try:
        if report_type == 'anomaly':
            query = "SELECT * FROM anomaly_detections WHERE 1=1"
        elif report_type == 'health':
            query = "SELECT * FROM health_metrics WHERE 1=1"
        elif report_type == 'maintenance':
            query = "SELECT * FROM maintenance_schedules WHERE 1=1"
        elif report_type == 'alerts':
            query = "SELECT * FROM alerts WHERE 1=1"
        else:
            flash('Invalid report type', 'danger')
            return redirect(url_for('reports'))
        
        params = []
        if turbine_id != 'all':
            query += " AND turbine_id = %s"
            params.append(int(turbine_id))
        if start_date:
            query += " AND DATE(timestamp) >= %s"
            params.append(start_date)
        if end_date:
            query += " AND DATE(timestamp) <= %s"
            params.append(end_date)
        
        query += " ORDER BY timestamp DESC LIMIT 50000"
        
        df = pd.read_sql(query, conn, params=params)
        conn.close()
        
        if df.empty:
            flash('No data found', 'warning')
            return redirect(url_for('reports'))
        
        filename = f"{report_type}_report_{datetime.now().strftime('%Y%m%d_%H%M%S')}.{file_format}"
        filepath = os.path.join(app.config['REPORT_FOLDER'], filename)
        
        if file_format == 'csv':
            df.to_csv(filepath, index=False)
        else:
            df.to_json(filepath, orient='records', indent=2)
        
        conn2 = get_db()
        if conn2:
            cursor = conn2.cursor()
            cursor.execute("""
                INSERT INTO historical_reports (report_name, report_type, turbine_id, date_range_start, date_range_end, generated_by, file_path)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
            """, (filename, report_type, None if turbine_id == 'all' else int(turbine_id), start_date, end_date, session.get('user_id'), filepath))
            conn2.commit()
            cursor.close()
            conn2.close()
        
        flash(f'Report generated: {filename}', 'success')
    except Exception as e:
        flash(f'Error: {str(e)}', 'danger')
    
    return redirect(url_for('reports'))

@app.route('/download-report/<filename>')
@login_required
def download_report(filename):
    filepath = os.path.join(app.config['REPORT_FOLDER'], filename)
    if os.path.exists(filepath):
        return send_file(filepath, as_attachment=True, download_name=filename)
    flash('File not found', 'danger')
    return redirect(url_for('reports'))

@app.route('/export/<export_type>')
@login_required
def quick_export(export_type):
    conn = get_db()
    if not conn:
        flash('Database error', 'danger')
        return redirect(url_for('reports'))
    
    if export_type == 'anomalies':
        query = "SELECT * FROM anomaly_detections ORDER BY timestamp DESC LIMIT 10000"
    elif export_type == 'maintenance':
        query = "SELECT * FROM maintenance_schedules ORDER BY created_at DESC LIMIT 10000"
    elif export_type == 'alerts':
        query = "SELECT * FROM alerts ORDER BY created_at DESC LIMIT 10000"
    else:
        flash('Invalid export type', 'danger')
        return redirect(url_for('reports'))
    
    try:
        df = pd.read_sql(query, conn)
        conn.close()
        filename = f"{export_type}_export_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
        filepath = os.path.join(app.config['REPORT_FOLDER'], filename)
        df.to_csv(filepath, index=False)
        return send_file(filepath, as_attachment=True, download_name=filename)
    except Exception as e:
        flash(f'Export failed: {str(e)}', 'danger')
        return redirect(url_for('reports'))

@app.route('/upload', methods=['GET', 'POST'])
@login_required
@role_required('Admin', 'Engineer')
def upload_data():
    if request.method == 'POST':
        if 'file' not in request.files:
            return jsonify({'success': False, 'message': 'No file uploaded'})
        
        file = request.files['file']
        if file.filename == '':
            return jsonify({'success': False, 'message': 'No file selected'})
        
        if not (file.filename.endswith('.csv') or file.filename.endswith('.xlsx')):
            return jsonify({'success': False, 'message': 'Please upload CSV or Excel file'})
        
        try:
            if file.filename.endswith('.csv'):
                df = pd.read_csv(file)
            else:
                df = pd.read_excel(file)
            
            required_cols = ['Turbine_Unit_ID', 'Timestamp', 'Vibration_mm_s', 'Bearing_Temperature_C']
            missing_cols = [col for col in required_cols if col not in df.columns]
            if missing_cols:
                return jsonify({'success': False, 'message': f'Missing columns: {missing_cols}'})
            
            conn = get_db()
            cursor = conn.cursor()
            inserted = 0
            
            for _, row in df.iterrows():
                cursor.execute("""
                    INSERT INTO sensor_data (turbine_id, timestamp, vibration_mm_s, bearing_temperature_c,
                     generator_active_power_mw, turbine_speed_rpm, turbine_efficiency,
                     guide_vane_opening_percent, water_flow_index, operating_mode, source_type, processed)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 'upload', 0)
                """, (
                    int(row.get('Turbine_Unit_ID', 1)), pd.to_datetime(row.get('Timestamp', datetime.now())),
                    float(row.get('Vibration_mm_s', 0)), float(row.get('Bearing_Temperature_C', 0)),
                    float(row.get('Generator_Active_Power_MW', 0)), float(row.get('Turbine_Speed_RPM', 0)),
                    float(row.get('Turbine_Efficiency', 0)), float(row.get('Guide_Vane_Opening_%', 0)),
                    float(row.get('Water_Flow_Index', 0)), row.get('Operating_Mode', 'Normal')
                ))
                inserted += 1
            
            cursor.execute("""
                INSERT INTO upload_history (filename, records, status, uploaded_by)
                VALUES (%s, %s, 'completed', %s)
            """, (file.filename, inserted, session.get('user_id')))
            
            conn.commit()
            cursor.close()
            conn.close()
            
            threading.Thread(target=process_pending_uploads, daemon=True).start()
            return jsonify({'success': True, 'message': f'Uploaded {inserted} records'})
        except Exception as e:
            return jsonify({'success': False, 'message': str(e)})
    
    return render_template('upload.html')

@app.route('/admin/users')
@login_required
@role_required('Admin')
def admin_users():
    conn = get_db()
    users = []
    if conn:
        cursor = conn.cursor(dictionary=True)
        cursor.execute("SELECT id, username, email, role, created_at, last_login, is_active FROM users")
        users = cursor.fetchall()
        cursor.close()
        conn.close()
    return render_template('admin_users.html', users=users)

@app.route('/admin/users/add', methods=['POST'])
@login_required
@role_required('Admin')
def admin_add_user():
    username = request.form.get('username')
    password = request.form.get('password')
    email = request.form.get('email')
    role = request.form.get('role')
    
    if not username or len(username) < 3:
        flash('Username must be at least 3 characters', 'danger')
        return redirect(url_for('admin_users'))
    if not password or len(password) < 4:
        flash('Password must be at least 4 characters', 'danger')
        return redirect(url_for('admin_users'))
    
    conn = get_db()
    if conn:
        cursor = conn.cursor()
        try:
            cursor.execute("""
                INSERT INTO users (username, password_hash, email, role, is_active)
                VALUES (%s, %s, %s, %s, 1)
            """, (username, hash_password(password), email, role))
            conn.commit()
            flash(f'User {username} created', 'success')
        except Exception as e:
            flash(f'Error: {str(e)}', 'danger')
        finally:
            cursor.close()
            conn.close()
    return redirect(url_for('admin_users'))

@app.route('/admin/users/<int:user_id>/reset-password', methods=['POST'])
@login_required
@role_required('Admin')
def admin_reset_password(user_id):
    data = request.get_json()
    new_password = data.get('password', '')
    if len(new_password) < 4:
        return jsonify({'success': False, 'error': 'Password too short'}), 400
    
    conn = get_db()
    if conn:
        cursor = conn.cursor()
        cursor.execute("UPDATE users SET password_hash = %s WHERE id = %s AND username != 'admin'", (hash_password(new_password), user_id))
        conn.commit()
        cursor.close()
        conn.close()
        return jsonify({'success': True})
    return jsonify({'success': False})

@app.route('/admin/users/<int:user_id>/deactivate', methods=['POST'])
@login_required
@role_required('Admin')
def admin_deactivate_user(user_id):
    conn = get_db()
    if conn:
        cursor = conn.cursor()
        cursor.execute("UPDATE users SET is_active = 0 WHERE id = %s AND username != 'admin'", (user_id,))
        conn.commit()
        cursor.close()
        conn.close()
        return jsonify({'success': True})
    return jsonify({'success': False})

@app.route('/admin/users/<int:user_id>/activate', methods=['POST'])
@login_required
@role_required('Admin')
def admin_activate_user(user_id):
    conn = get_db()
    if conn:
        cursor = conn.cursor()
        cursor.execute("UPDATE users SET is_active = 1 WHERE id = %s", (user_id,))
        conn.commit()
        cursor.close()
        conn.close()
        return jsonify({'success': True})
    return jsonify({'success': False})

@app.route('/admin/users/<int:user_id>/delete', methods=['POST'])
@login_required
@role_required('Admin')
def admin_delete_user(user_id):
    conn = get_db()
    if conn:
        cursor = conn.cursor()
        cursor.execute("DELETE FROM users WHERE id = %s AND username != 'admin'", (user_id,))
        conn.commit()
        cursor.close()
        conn.close()
        return jsonify({'success': True})
    return jsonify({'success': False})

def process_pending_uploads():
    """Process unprocessed sensor data with AI"""
    conn = get_db()
    if conn:
        cursor = conn.cursor(dictionary=True)
        cursor.execute("SELECT * FROM sensor_data WHERE processed = 0 LIMIT 500")
        pending = cursor.fetchall()
        for row in pending:
            prediction = ai_model.predict(row)
            cursor.execute("UPDATE sensor_data SET processed = 1 WHERE id = %s", (row['id'],))
            cursor.execute("""
                INSERT INTO anomaly_detections (sensor_data_id, turbine_id, timestamp, ensemble_confidence, is_anomaly, anomaly_type)
                VALUES (%s, %s, %s, %s, %s, %s)
            """, (row['id'], row['turbine_id'], row['timestamp'], prediction['confidence'],
                  1 if prediction['is_anomaly'] else 0, prediction.get('fault_type')))
            
            if prediction.get('is_anomaly'):
                severity = 'Critical' if prediction.get('score', 0) > 0.7 else 'Warning'
                cursor.execute("""
                    INSERT INTO alerts (turbine_id, alert_type, severity, message, detected_value, threshold_value, status)
                    VALUES (%s, %s, %s, %s, %s, %s, 'New')
                """, (row['turbine_id'], prediction.get('fault_type') or 'Anomaly', severity,
                      f"{prediction.get('fault_type', 'Anomaly')} detected", prediction.get('score', 0), 0.35))
        conn.commit()
        cursor.close()
        conn.close()
@app.route('/api/retrain', methods=['POST'])
@login_required
@role_required('Admin')
def api_retrain_models():
    """Trigger model retraining using uploaded data"""
    import subprocess
    import sys
    
    try:
        # Run retraining script in background
        result = subprocess.run(
            [sys.executable, 'retrain_models.py'],
            capture_output=True,
            text=True,
            timeout=300
        )
        
        if result.returncode == 0:
            # Reload models
            ai_model.load_models()
            return jsonify({
                'success': True,
                'message': 'Models retrained successfully',
                'output': result.stdout
            })
        else:
            return jsonify({
                'success': False,
                'message': 'Retraining failed',
                'error': result.stderr
            })
    except Exception as e:
        return jsonify({'success': False, 'message': str(e)})


# ============================================
# RUN THE APPLICATION
# ============================================
if __name__ == '__main__':
    print("=" * 60)
    print("🚀 Hydropower CMS - Complete Production System")
    print("=" * 60)
    create_default_users()
    print("📍 http://localhost:5000")
    print("🔐 admin / admin123")
    print("📡 WebSocket active | Real-time data ready")
    print("💡 Click 'Start Simulation' on dashboard to begin")
    print("=" * 60)
    socketio.run(app, host='0.0.0.0', port=5000, debug=False, allow_unsafe_werkzeug=True)