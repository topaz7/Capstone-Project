-- =====================================================
-- DATABASE: hydropower_cms
-- DESCRIPTION: AI-Assisted Condition Monitoring System
-- =====================================================

CREATE DATABASE IF NOT EXISTS hydropower_cms;
USE hydropower_cms;

-- =====================================================
-- TABLE 1: users (Authentication & Role Management)
-- =====================================================
CREATE TABLE users (
    id INT PRIMARY KEY AUTO_INCREMENT,
    username VARCHAR(50) UNIQUE NOT NULL,
    password_hash VARCHAR(255) NOT NULL,
    email VARCHAR(100),
    role ENUM('Admin', 'Engineer', 'Supervisor', 'Manager', 'Operator') NOT NULL DEFAULT 'Operator',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    last_login TIMESTAMP NULL,
    is_active BOOLEAN DEFAULT TRUE,
    
    INDEX idx_role (role),
    INDEX idx_active (is_active)
);

-- =====================================================
-- TABLE 2: sensor_data (Main sensor readings - 120k records)
-- =====================================================
CREATE TABLE sensor_data (
    id BIGINT PRIMARY KEY AUTO_INCREMENT,
    turbine_id TINYINT NOT NULL CHECK (turbine_id BETWEEN 1 AND 6),
    timestamp DATETIME NOT NULL,
    
    -- Raw sensor parameters (16 columns)
    vibration_mm_s DECIMAL(8,3),
    bearing_temperature_c DECIMAL(6,2),
    generator_active_power_mw DECIMAL(8,2),
    turbine_speed_rpm DECIMAL(7,2),
    turbine_efficiency DECIMAL(5,4),
    guide_vane_opening_percent DECIMAL(5,2),
    water_flow_index DECIMAL(7,2),
    voltage_kv DECIMAL(6,2),
    current_a DECIMAL(8,2),
    power_factor DECIMAL(4,3),
    generator_winding_temperature_c DECIMAL(6,2),
    oil_temperature_c DECIMAL(6,2),
    hydraulic_system_pressure_bar DECIMAL(6,2),
    oil_pressure_bar DECIMAL(6,2),
    cooling_water_pressure_bar DECIMAL(6,2),
    
    -- Metadata
    operating_mode ENUM('Normal', 'High_Load', 'Shutdown', 'Startup', 'Dry_Season', 'Rainy_Season'),
    processed BOOLEAN DEFAULT FALSE,
    
    -- Indexes for performance
    INDEX idx_turbine_time (turbine_id, timestamp),
    INDEX idx_processed (processed),
    INDEX idx_timestamp (timestamp),
    INDEX idx_operating_mode (operating_mode)
    
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- =====================================================
-- TABLE 3: anomaly_detections (AI Model Outputs)
-- =====================================================
CREATE TABLE anomaly_detections (
    id BIGINT PRIMARY KEY AUTO_INCREMENT,
    sensor_data_id BIGINT UNIQUE,
    turbine_id TINYINT NOT NULL,
    timestamp DATETIME NOT NULL,
    
    -- 3 model outputs
    isolation_forest_score DECIMAL(8,4),
    isolation_forest_anomaly BOOLEAN,
    random_forest_confidence DECIMAL(5,4),
    linear_regression_rmse DECIMAL(8,4),
    
    -- Ensemble results
    ensemble_confidence DECIMAL(5,4),
    is_anomaly BOOLEAN DEFAULT FALSE,
    anomaly_type VARCHAR(50), -- 'Bearing_Fault', 'Cavitation_Fault', 'Overheating_Fault'
    
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    
    FOREIGN KEY (sensor_data_id) REFERENCES sensor_data(id) ON DELETE CASCADE,
    INDEX idx_turbine_anomaly (turbine_id, timestamp, is_anomaly),
    INDEX idx_anomaly_type (anomaly_type),
    INDEX idx_confidence (ensemble_confidence)
);

-- =====================================================
-- TABLE 4: alerts (Alert lifecycle management)
-- =====================================================
CREATE TABLE alerts (
    id BIGINT PRIMARY KEY AUTO_INCREMENT,
    turbine_id TINYINT NOT NULL,
    anomaly_detection_id BIGINT UNIQUE,
    
    alert_type VARCHAR(50) NOT NULL,
    severity ENUM('Info', 'Warning', 'Critical', 'Emergency') NOT NULL,
    message TEXT NOT NULL,
    detected_value DECIMAL(10,3),
    threshold_value DECIMAL(10,3),
    
    -- Status lifecycle
    status ENUM('New', 'Acknowledged', 'Investigating', 'Resolved', 'False_Positive') DEFAULT 'New',
    
    -- Audit fields
    acknowledged_by INT,
    acknowledged_at TIMESTAMP NULL,
    resolved_by INT,
    resolved_at TIMESTAMP NULL,
    resolution_notes TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    
    FOREIGN KEY (anomaly_detection_id) REFERENCES anomaly_detections(id) ON DELETE CASCADE,
    FOREIGN KEY (acknowledged_by) REFERENCES users(id) ON DELETE SET NULL,
    FOREIGN KEY (resolved_by) REFERENCES users(id) ON DELETE SET NULL,
    
    INDEX idx_status_severity (status, severity),
    INDEX idx_turbine_alert (turbine_id, created_at),
    INDEX idx_alert_type (alert_type)
);

-- =====================================================
-- TABLE 5: alert_timeline (Audit trail for alerts)
-- =====================================================
CREATE TABLE alert_timeline (
    id BIGINT PRIMARY KEY AUTO_INCREMENT,
    alert_id BIGINT NOT NULL,
    action VARCHAR(50) NOT NULL,
    user_id INT,
    notes TEXT,
    timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    
    FOREIGN KEY (alert_id) REFERENCES alerts(id) ON DELETE CASCADE,
    FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE SET NULL,
    
    INDEX idx_alert_timeline (alert_id, timestamp)
);

-- =====================================================
-- TABLE 6: health_metrics (Aggregated hourly health scores)
-- =====================================================
CREATE TABLE health_metrics (
    id BIGINT PRIMARY KEY AUTO_INCREMENT,
    turbine_id TINYINT NOT NULL,
    hour_timestamp DATETIME NOT NULL,
    
    -- Health scores (0-100)
    health_score DECIMAL(5,2),
    vibration_health DECIMAL(5,2),
    temperature_health DECIMAL(5,2),
    efficiency_health DECIMAL(5,2),
    pressure_health DECIMAL(5,2),
    
    -- Alert counts
    alert_count INT DEFAULT 0,
    critical_alert_count INT DEFAULT 0,
    
    UNIQUE KEY uk_turbine_hour (turbine_id, hour_timestamp),
    INDEX idx_health_score (health_score),
    INDEX idx_hour (hour_timestamp)
);

-- =====================================================
-- TABLE 7: maintenance_recommendations (AI-generated)
-- =====================================================
CREATE TABLE maintenance_recommendations (
    id INT PRIMARY KEY AUTO_INCREMENT,
    turbine_id TINYINT NOT NULL,
    recommendation_text TEXT NOT NULL,
    reason VARCHAR(255),
    confidence_score DECIMAL(5,4),
    
    priority ENUM('Low', 'Medium', 'High', 'Critical') NOT NULL,
    suggested_action VARCHAR(100),
    estimated_cost_usd DECIMAL(10,2),
    
    status ENUM('Pending', 'Approved', 'Rejected', 'Implemented') DEFAULT 'Pending',
    
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    implemented_at TIMESTAMP NULL,
    implemented_by INT,
    
    FOREIGN KEY (implemented_by) REFERENCES users(id) ON DELETE SET NULL,
    INDEX idx_status_priority (status, priority),
    INDEX idx_turbine (turbine_id)
);

-- =====================================================
-- TABLE 8: maintenance_schedules
-- =====================================================
CREATE TABLE maintenance_schedules (
    id INT PRIMARY KEY AUTO_INCREMENT,
    turbine_id TINYINT NOT NULL,
    recommendation_id INT,  -- Optional link to recommendation
    
    title VARCHAR(200) NOT NULL,
    description TEXT,
    maintenance_type ENUM('Preventive', 'Corrective', 'Predictive', 'Emergency') NOT NULL,
    priority ENUM('Low', 'Medium', 'High', 'Critical') NOT NULL,
    
    assigned_team VARCHAR(100),
    assigned_engineer_id INT,
    scheduled_date DATE NOT NULL,
    estimated_duration_hours DECIMAL(5,2),
    
    status ENUM('Scheduled', 'In_Progress', 'Completed', 'Cancelled', 'Overdue') DEFAULT 'Scheduled',
    
    created_by INT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    completed_at TIMESTAMP NULL,
    notes TEXT,
    
    FOREIGN KEY (assigned_engineer_id) REFERENCES users(id) ON DELETE SET NULL,
    FOREIGN KEY (created_by) REFERENCES users(id) ON DELETE SET NULL,
    FOREIGN KEY (recommendation_id) REFERENCES maintenance_recommendations(id) ON DELETE SET NULL,
    
    INDEX idx_turbine_status (turbine_id, status),
    INDEX idx_scheduled_date (scheduled_date),
    INDEX idx_priority (priority)
);

-- =====================================================
-- TABLE 9: historical_reports
-- =====================================================
CREATE TABLE historical_reports (
    id INT PRIMARY KEY AUTO_INCREMENT,
    report_name VARCHAR(200),
    report_type ENUM('Trend', 'Fault_History', 'Performance_Summary', 'Maintenance_Report') NOT NULL,
    turbine_id TINYINT NULL,
    date_range_start DATE,
    date_range_end DATE,
    
    generated_by INT,
    file_path VARCHAR(500),
    parameters JSON,  -- Store report parameters as JSON
    
    generated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    
    FOREIGN KEY (generated_by) REFERENCES users(id) ON DELETE SET NULL,
    INDEX idx_report_type (report_type),
    INDEX idx_generated_at (generated_at)
);

-- =====================================================
-- TABLE 10: user_activity (Audit log)
-- =====================================================
CREATE TABLE user_activity (
    id BIGINT PRIMARY KEY AUTO_INCREMENT,
    user_id INT,
    action VARCHAR(100),
    details JSON,
    ip_address VARCHAR(45),
    timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    
    FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE SET NULL,
    INDEX idx_user_activity (user_id, timestamp),
    INDEX idx_action (action)
);

-- =====================================================
-- PERFORMANCE INDEXES (Additional for large queries)
-- =====================================================

-- Composite indexes for common query patterns
CREATE INDEX idx_sensor_data_analysis ON sensor_data(turbine_id, timestamp, vibration_mm_s, bearing_temperature_c);
CREATE INDEX idx_anomaly_detection_query ON anomaly_detections(turbine_id, timestamp, is_anomaly, ensemble_confidence);
CREATE INDEX idx_alert_resolution ON alerts(status, severity, created_at);
CREATE INDEX idx_maintenance_dates ON maintenance_schedules(scheduled_date, status, priority);

-- =====================================================
-- INITIAL DATA (Default Users)
-- =====================================================
-- Password: 'admin123' (will be hashed in application)
INSERT INTO users (username, password_hash, email, role, is_active) VALUES
('admin', 'placeholder_hash_change_me', 'admin@hydropower.com', 'Admin', TRUE),
('engineer1', 'placeholder_hash_change_me', 'engineer@hydropower.com', 'Engineer', TRUE),
('supervisor1', 'placeholder_hash_change_me', 'supervisor@hydropower.com', 'Supervisor', TRUE),
('manager1', 'placeholder_hash_change_me', 'manager@hydropower.com', 'Manager', TRUE),
('operator1', 'placeholder_hash_change_me', 'operator@hydropower.com', 'Operator', TRUE);