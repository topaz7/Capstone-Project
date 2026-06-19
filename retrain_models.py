# retrain_models.py - Retrain AI models using uploaded data
import pandas as pd
import numpy as np
import mysql.connector
from sklearn.ensemble import IsolationForest, RandomForestRegressor
from sklearn.linear_model import LinearRegression
from sklearn.preprocessing import StandardScaler
from sklearn.model_selection import train_test_split
import joblib
import os
from datetime import datetime

os.makedirs('models', exist_ok=True)

print("=" * 60)
print("🔄 RETRAINING AI MODELS FROM DATABASE DATA")
print("=" * 60)

# Connect to database
conn = mysql.connector.connect(
    host='localhost',
    user='root',
    password='',
    database='hydropower_cms'
)

# Load all uploaded sensor data
print("\n📂 Loading data from database...")
query = """
    SELECT 
        turbine_id, vibration_mm_s, bearing_temperature_c,
        generator_active_power_mw, turbine_speed_rpm, turbine_efficiency,
        guide_vane_opening_percent, water_flow_index, operating_mode,
        is_anomaly, anomaly_score
    FROM sensor_data 
    WHERE processed = 1
    ORDER BY timestamp DESC
    LIMIT 100000
"""
df = pd.read_sql(query, conn)
conn.close()

print(f"   Loaded {len(df):,} records")

if len(df) < 1000:
    print("   ⚠️ Not enough data for retraining. Need at least 1000 records.")
    exit()

# Prepare features
feature_columns = [
    'vibration_mm_s', 'bearing_temperature_c', 'generator_active_power_mw',
    'turbine_speed_rpm', 'turbine_efficiency', 'guide_vane_opening_percent',
    'water_flow_index'
]

available_features = [col for col in feature_columns if col in df.columns]
X = df[available_features].fillna(0).values

# Create health scores from data
vib = df['vibration_mm_s'].values
temp = df['bearing_temperature_c'].values
eff = df['turbine_efficiency'].values

health_scores = 100 - (
    (vib / 10 * 30) +
    ((temp - 60) / 40 * 30) +
    ((1 - eff) * 40)
)
health_scores = np.clip(health_scores, 0, 100)

# Scale features
scaler = StandardScaler()
X_scaled = scaler.fit_transform(X)

# Split data
X_train, X_test, y_train, y_test = train_test_split(
    X_scaled, health_scores, test_size=0.2, random_state=42
)

print(f"   Train: {len(X_train):,} samples")
print(f"   Test: {len(X_test):,} samples")

# Train Isolation Forest
print("\n🌲 Training Isolation Forest...")
iso_forest = IsolationForest(contamination=0.05, random_state=42, n_estimators=100)
iso_forest.fit(X_train)

# Train Random Forest
print("\n🌳 Training Random Forest...")
rf_model = RandomForestRegressor(n_estimators=100, max_depth=15, random_state=42, n_jobs=-1)
rf_model.fit(X_train, y_train)

# Train Linear Regression
print("\n📈 Training Linear Regression...")
next_vibration = np.roll(vib, -1)[:-1]
X_lr = X_scaled[:-1]
lr_model = LinearRegression()
lr_model.fit(X_lr, next_vibration)

# Calculate anomaly threshold
train_scores = iso_forest.score_samples(X_train)
anomaly_threshold = np.percentile(train_scores, 5)

# Save new models
print("\n💾 Saving updated models...")
joblib.dump(iso_forest, 'models/isolation_forest.pkl')
joblib.dump(rf_model, 'models/random_forest.pkl')
joblib.dump(lr_model, 'models/linear_regression.pkl')
joblib.dump(scaler, 'models/scaler.pkl')
joblib.dump(available_features, 'models/feature_columns.pkl')
joblib.dump(anomaly_threshold, 'models/anomaly_threshold.pkl')

print("\n" + "=" * 60)
print("✅ MODELS RETRAINED SUCCESSFULLY!")
print("=" * 60)
print(f"   Training data: {len(X_train):,} records")
print(f"   Models saved to: /models/")
print("   Restart the app to use new models")
print("=" * 60)