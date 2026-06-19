# test_ai.py - Test that AI models are working
import joblib
import numpy as np

print("Testing AI Models...")

# Load models
try:
    iso = joblib.load('models/isolation_forest.pkl')
    rf = joblib.load('models/random_forest.pkl')
    lr = joblib.load('models/linear_regression.pkl')
    scaler = joblib.load('models/scaler.pkl')
    features = joblib.load('models/feature_columns.pkl')
    
    print("✅ Models loaded successfully")
    print(f"   Features: {len(features)}")
    
    # Test with sample data
    sample = np.zeros((1, len(features)))
    sample_scaled = scaler.transform(sample)
    
    anomaly_score = iso.score_samples(sample_scaled)[0]
    health = rf.predict(sample_scaled)[0]
    
    print(f"   Sample anomaly score: {anomaly_score:.3f}")
    print(f"   Sample health score: {health:.1f}")
    print("\n✅ AI System Ready!")
    
except Exception as e:
    print(f"❌ Error: {e}")
    print("   Please run 'python train_models.py' first")