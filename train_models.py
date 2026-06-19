# train_models.py - Fixed for pandas 2.x
import pandas as pd
import numpy as np
from sklearn.ensemble import IsolationForest, RandomForestRegressor
from sklearn.linear_model import LinearRegression
from sklearn.preprocessing import StandardScaler
from sklearn.metrics import mean_squared_error, r2_score
import joblib
import os
import warnings
warnings.filterwarnings('ignore')

os.makedirs('models', exist_ok=True)

print("=" * 70)
print("🚀 AI MODEL TRAINING FOR HYDROPOWER CMS")
print("=" * 70)

# ============================================
# STEP 1: LOAD DATA
# ============================================
print("\n📂 STEP 1: Loading data...")
# CHANGE THIS TO YOUR FILE NAME
df = pd.read_csv('scada.csv')  # <-- UPDATE THIS

print(f"   Total records: {len(df):,}")
print(f"   Columns: {len(df.columns)}")
print(f"   Turbines: {sorted(df['Turbine_Unit_ID'].unique())}")

# ============================================
# STEP 2: FEATURE SELECTION
# ============================================
print("\n🔧 STEP 2: Selecting features...")

# Raw sensor features
raw_features = [
    'Turbine_Speed_RPM', 'Guide_Vane_Opening_%', 'Water_Flow_Index',
    'Turbine_Efficiency', 'Generator_Active_Power_MW', 'Voltage_kV',
    'Current_A', 'Power_Factor', 'Bearing_Temperature_C',
    'Generator_Winding_Temperature_C', 'Oil_Temperature_C',
    'Hydraulic_System_Pressure_bar', 'Oil_Pressure_bar',
    'Cooling_Water_Pressure_bar', 'Vibration_mm_s'
]

# Engineered features (from your CSV)
engineered_features = [
    'Turbine_Speed_RPM_rate', 'Turbine_Speed_RPM_rolling_mean_5',
    'Guide_Vane_Opening_%_rate', 'Generator_Active_Power_MW_rate',
    'Bearing_Temperature_C_rate', 'Vibration_mm_s_rate'
]

# Use all available features
all_features = raw_features + engineered_features
available_features = [col for col in all_features if col in df.columns]

print(f"   Raw features: {len([c for c in raw_features if c in df.columns])}")
print(f"   Engineered features: {len([c for c in engineered_features if c in df.columns])}")
print(f"   Total features: {len(available_features)}")

# ============================================
# STEP 3: PREPARE FEATURE MATRIX
# ============================================
print("\n📊 STEP 3: Preparing feature matrix...")

X = df[available_features].copy()

# Handle missing values (FIXED: use ffill/bfill as methods)
X = X.ffill().bfill().fillna(0)
print(f"   Feature matrix shape: {X.shape}")

# Scale features for better model performance
scaler = StandardScaler()
X_scaled = scaler.fit_transform(X)
print(f"   Features scaled (mean=0, std=1)")

# ============================================
# STEP 4: SPLIT DATA BY TURBINE (No data leakage!)
# ============================================
print("\n✂️ STEP 4: Splitting data by turbine...")

# Training: Units 1, 2, 3, 4
train_mask = df['Turbine_Unit_ID'].isin([1, 2, 3, 4])
# Validation: Unit 5
val_mask = df['Turbine_Unit_ID'] == 5
# Test: Unit 6
test_mask = df['Turbine_Unit_ID'] == 6

X_train = X_scaled[train_mask]
X_val = X_scaled[val_mask]
X_test = X_scaled[test_mask]

print(f"   TRAIN (Units 1-4): {len(X_train):,} samples")
print(f"   VALIDATION (Unit 5): {len(X_val):,} samples")
print(f"   TEST (Unit 6): {len(X_test):,} samples")

# ============================================
# STEP 5: CREATE TARGET VARIABLES
# ============================================
print("\n🎯 STEP 5: Creating target variables...")

# Target 1: Health Score (for Random Forest)
vib = df['Vibration_mm_s'].values
temp = df['Bearing_Temperature_C'].values
eff = df['Turbine_Efficiency'].values

health_scores = 100 - (
    (vib / 10 * 30) +
    ((temp - 60) / 40 * 30) +
    ((1 - eff) * 40)
)
health_scores = np.clip(health_scores, 0, 100)

# Target 2: Next vibration value (for Linear Regression forecasting)
next_vibration = np.roll(vib, -1)
next_vibration[-1] = next_vibration[-2]

print(f"   Health scores: min={health_scores.min():.1f}, max={health_scores.max():.1f}, mean={health_scores.mean():.1f}")

# Split targets
y_train_health = health_scores[train_mask]
y_val_health = health_scores[val_mask]
y_test_health = health_scores[test_mask]

# For Linear Regression (predict next vibration)
y_train_lr = next_vibration[train_mask][:-1]
X_train_lr = X_scaled[train_mask][:-1]

# ============================================
# STEP 6: TRAIN ISOLATION FOREST
# ============================================
print("\n🌲 STEP 6: Training Isolation Forest...")
iso_forest = IsolationForest(
    contamination=0.05,
    random_state=42,
    n_estimators=100
)
iso_forest.fit(X_train)

# Predict on validation set
val_pred = iso_forest.predict(X_val)
val_anomaly_rate = (val_pred == -1).mean()
print(f"   Validation anomaly rate: {val_anomaly_rate:.2%}")

# Predict on test set
test_pred = iso_forest.predict(X_test)
test_anomaly_rate = (test_pred == -1).mean()
print(f"   Test anomaly rate: {test_anomaly_rate:.2%}")

# ============================================
# STEP 7: TRAIN RANDOM FOREST
# ============================================
print("\n🌳 STEP 7: Training Random Forest...")
rf_model = RandomForestRegressor(
    n_estimators=100,
    max_depth=15,
    min_samples_split=10,
    random_state=42,
    n_jobs=-1
)
rf_model.fit(X_train, y_train_health)

# Evaluate on validation
y_val_pred = rf_model.predict(X_val)
val_rmse = np.sqrt(mean_squared_error(y_val_health, y_val_pred))
val_r2 = r2_score(y_val_health, y_val_pred)
print(f"   Validation - RMSE: {val_rmse:.2f}, R²: {val_r2:.3f}")

# Evaluate on test
y_test_pred = rf_model.predict(X_test)
test_rmse = np.sqrt(mean_squared_error(y_test_health, y_test_pred))
test_r2 = r2_score(y_test_health, y_test_pred)
print(f"   Test - RMSE: {test_rmse:.2f}, R²: {test_r2:.3f}")

# ============================================
# STEP 8: TRAIN LINEAR REGRESSION
# ============================================
print("\n📈 STEP 8: Training Linear Regression...")
lr_model = LinearRegression()
lr_model.fit(X_train_lr, y_train_lr)

# Test forecasting performance
if len(X_val) > 1:
    y_val_lr_pred = lr_model.predict(X_val[:-1])
    val_lr_rmse = np.sqrt(mean_squared_error(next_vibration[val_mask][1:], y_val_lr_pred))
    print(f"   Validation forecast RMSE: {val_lr_rmse:.4f}")

# ============================================
# STEP 9: CALCULATE ANOMALY THRESHOLD
# ============================================
print("\n⚙️ STEP 9: Calculating anomaly threshold...")

train_scores = iso_forest.score_samples(X_train)
anomaly_threshold = np.percentile(train_scores, 5)
print(f"   Anomaly threshold: {anomaly_threshold:.4f}")

# ============================================
# STEP 10: SAVE MODELS
# ============================================
print("\n💾 STEP 10: Saving models...")

joblib.dump(iso_forest, 'models/isolation_forest.pkl')
joblib.dump(rf_model, 'models/random_forest.pkl')
joblib.dump(lr_model, 'models/linear_regression.pkl')
joblib.dump(scaler, 'models/scaler.pkl')
joblib.dump(available_features, 'models/feature_columns.pkl')
joblib.dump(anomaly_threshold, 'models/anomaly_threshold.pkl')

print("   ✅ Isolation Forest saved")
print("   ✅ Random Forest saved")
print("   ✅ Linear Regression saved")
print("   ✅ Scaler saved")
print("   ✅ Features saved")

# ============================================
# STEP 11: FINAL SUMMARY
# ============================================
print("\n" + "=" * 70)
print("📊 TRAINING SUMMARY")
print("=" * 70)
print(f"""
┌─────────────────────────────────────────────────────────────────┐
│                      DATA SPLIT                                  │
├─────────────────────────────────────────────────────────────────┤
│  TRAIN (Units 1-4):     {len(X_train):,} samples                │
│  VALIDATION (Unit 5):   {len(X_val):,} samples                  │
│  TEST (Unit 6):         {len(X_test):,} samples                 │
├─────────────────────────────────────────────────────────────────┤
│                      MODEL PERFORMANCE                           │
├─────────────────────────────────────────────────────────────────┤
│  Isolation Forest (Test):     Anomaly rate: {test_anomaly_rate:.2%}
│  Random Forest (Test):        RMSE: {test_rmse:.2f}, R²: {test_r2:.3f}
└─────────────────────────────────────────────────────────────────┘
""")

print("🎉 TRAINING COMPLETE! Run: python app.py")
print("=" * 70)