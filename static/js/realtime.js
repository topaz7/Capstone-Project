// static/js/realtime.js - Centralized Real-time WebSocket Handlers
// This file can be included in any page that needs real-time updates

class RealtimeManager {
    constructor() {
        this.socket = null;
        this.isConnected = false;
        this.subscribers = {
            turbine: {},  // {turbine_id: [callbacks]}
            dashboard: []  // [callbacks]
        };
        this.reconnectAttempts = 0;
        this.maxReconnectAttempts = 10;
        this.reconnectDelay = 1000;
    }
    
    // Initialize WebSocket connection
    connect() {
        this.socket = io({
            reconnection: true,
            reconnectionAttempts: this.maxReconnectAttempts,
            reconnectionDelay: this.reconnectDelay
        });
        
        this.socket.on('connect', () => {
            console.log('[Realtime] WebSocket connected');
            this.isConnected = true;
            this.reconnectAttempts = 0;
            this.emit('realtime_status', { status: 'connected' });
        });
        
        this.socket.on('disconnect', () => {
            console.log('[Realtime] WebSocket disconnected');
            this.isConnected = false;
            this.emit('realtime_status', { status: 'disconnected' });
        });
        
        this.socket.on('sensor_update', (data) => {
            // Notify all subscribers for this turbine
            if (this.subscribers.turbine[data.turbine_id]) {
                this.subscribers.turbine[data.turbine_id].forEach(cb => cb(data));
            }
            // Also notify dashboard subscribers
            this.subscribers.dashboard.forEach(cb => cb(data));
        });
        
        this.socket.on('dashboard_update', (data) => {
            this.subscribers.dashboard.forEach(cb => cb(data));
        });
        
        this.socket.on('alert_update', (data) => {
            this.subscribers.dashboard.forEach(cb => cb(data));
        });
    }
    
    // Subscribe to a turbine's real-time updates
    subscribeTurbine(turbineId, callback) {
        if (!this.subscribers.turbine[turbineId]) {
            this.subscribers.turbine[turbineId] = [];
            this.socket.emit('subscribe_turbine', { turbine_id: turbineId });
        }
        this.subscribers.turbine[turbineId].push(callback);
        
        // Return unsubscribe function
        return () => {
            const index = this.subscribers.turbine[turbineId].indexOf(callback);
            if (index !== -1) this.subscribers.turbine[turbineId].splice(index, 1);
        };
    }
    
    // Subscribe to dashboard-wide updates
    subscribeDashboard(callback) {
        if (this.subscribers.dashboard.length === 0) {
            this.socket.emit('subscribe_dashboard');
        }
        this.subscribers.dashboard.push(callback);
        
        return () => {
            const index = this.subscribers.dashboard.indexOf(callback);
            if (index !== -1) this.subscribers.dashboard.splice(index, 1);
        };
    }
    
    // Start simulated data source
    startSimulated(turbineId, faultType = null) {
        return this._apiCall(`/api/realtime/start_simulated/${turbineId}`, 'POST', { fault_type: faultType });
    }
    
    // Start CSV replay
    startCsvReplay(turbineId, csvPath) {
        return this._apiCall(`/api/realtime/start_csv/${turbineId}`, 'POST', { csv_path: csvPath });
    }
    
    // Stop data source
    stopSource(turbineId) {
        return this._apiCall(`/api/realtime/stop/${turbineId}`, 'POST');
    }
    
    // Inject fault
    injectFault(turbineId, faultType) {
        return this._apiCall(`/api/realtime/inject_fault/${turbineId}`, 'POST', { fault_type: faultType });
    }
    
    // Clear fault
    clearFault(turbineId) {
        return this._apiCall(`/api/realtime/clear_fault/${turbineId}`, 'POST');
    }
    
    // Get real-time status
    getStatus(turbineId) {
        return this._apiCall(`/api/realtime/status/${turbineId}`, 'GET');
    }
    
    // Acknowledge alert
    acknowledgeAlert(alertId) {
        return this._apiCall(`/api/alert/${alertId}/acknowledge`, 'POST');
    }
    
    // Internal API call helper
    async _apiCall(url, method, body = null) {
        const options = {
            method: method,
            headers: { 'Content-Type': 'application/json' }
        };
        if (body) options.body = JSON.stringify(body);
        
        const response = await fetch(url, options);
        return response.json();
    }
    
    // Emit custom event
    emit(event, data) {
        if (this.socket && this.isConnected) {
            this.socket.emit(event, data);
        }
    }
    
    // Disconnect
    disconnect() {
        if (this.socket) {
            this.socket.disconnect();
            this.isConnected = false;
        }
    }
}

// Global instance
const realtime = new RealtimeManager();

// Auto-connect when page loads
document.addEventListener('DOMContentLoaded', () => {
    realtime.connect();
});

// Export for use in other modules
if (typeof module !== 'undefined' && module.exports) {
    module.exports = { realtime, RealtimeManager };
}