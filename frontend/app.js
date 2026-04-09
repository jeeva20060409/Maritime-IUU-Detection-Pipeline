// Initialize Map
const map = L.map('map', {
    center: [34.3, -117.6],
    zoom: 9,
    zoomControl: false
});

L.control.zoom({ position: 'bottomright' }).addTo(map);

// Add Dark Mode Tiles (CartoDB Dark Matter)
L.tileLayer('https://{s}.basemaps.cartocdn.com/dark_all/{z}/{x}/{y}{r}.png', {
    attribution: '&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a> contributors &copy; <a href="https://carto.com/attributions">CARTO</a>',
    subdomains: 'abcd',
    maxZoom: 20
}).addTo(map);

// Remove the initializing overlay after a short delay
setTimeout(() => {
    document.querySelector('.map-overlay').style.display = 'none';
}, 1500);

// Icons
const normalIcon = L.divIcon({
    className: 'custom-icon',
    html: `<div style="background-color: var(--neon-blue); width: 10px; height: 10px; border-radius: 50%; box-shadow: 0 0 10px var(--neon-blue);"></div>`,
    iconSize: [10, 10],
    iconAnchor: [5, 5]
});

const alertIcon = L.divIcon({
    className: 'custom-icon',
    html: `<div style="background-color: var(--neon-red); width: 14px; height: 14px; border-radius: 50%; box-shadow: 0 0 15px var(--neon-red);"></div>`,
    iconSize: [14, 14],
    iconAnchor: [7, 7]
});

// State definitions
let vesselMarkers = {};
let renderedAlertIds = new Set();

function updateStats(stats) {
    document.getElementById('active-vessels-count').innerText = stats.active;
    document.getElementById('anomaly-count').innerText = stats.anomaly;
    document.getElementById('dark-count').innerText = stats.dark;
}

function processAlerts(alerts) {
    const feed = document.getElementById('alert-feed');
    // Traverse backwards to render the oldest first so they stack correctly
    for (let i = alerts.length - 1; i >= 0; i--) {
        const alert = alerts[i];
        if (!renderedAlertIds.has(alert.id)) {
            renderedAlertIds.add(alert.id);
            
            let cssClass = "info";
            if (alert.type === 'DANGER') cssClass = "danger";
            if (alert.type === 'WARNING') cssClass = "warning";

            const html = `
                <div class="alert-card ${cssClass}">
                    <span class="time">${alert.time}</span>
                    <strong>${alert.type}:</strong> ${alert.message}
                </div>
            `;
            feed.insertAdjacentHTML('afterbegin', html);
        }
    }
}

function processVessels(vessels) {
    vessels.forEach(v => {
        let icon = v.status.includes('ANOMALY') ? alertIcon : normalIcon;
        
        if (!vesselMarkers[v.mmsi]) {
            vesselMarkers[v.mmsi] = L.marker([v.lat, v.lon], {icon: icon})
                .bindPopup(`MMSI: ${v.mmsi} <br>Status: ${v.status}`);
        }
        
        let marker = vesselMarkers[v.mmsi];
        marker.setLatLng([v.lat, v.lon]);
        marker.setIcon(icon); // Update icon dynamically
        marker.getPopup().setContent(`MMSI: ${v.mmsi} <br>Status: ${v.status}`);

        if (v.visible) {
            if (!map.hasLayer(marker)) marker.addTo(map);
        } else {
            if (map.hasLayer(marker)) map.removeLayer(marker);
        }
    });
}

// Security & Auto-Reconnect Implementation
let ws;
let reconnectDelay = 1000;
const MAX_RECONNECT_DELAY = 16000;
const SECURITY_TOKEN = "maritime_secure_2026"; // In production, this would be injected or fetched securely

function connectWebSocket() {
    const wsProtocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
    // Append Token for Authenticaton
    ws = new WebSocket(`${wsProtocol}//${window.location.host}/ws?token=${SECURITY_TOKEN}`);

    ws.onopen = () => {
        console.log("Secure connection established.");
        reconnectDelay = 1000; // Reset backoff strategy on success
    };

    ws.onmessage = (event) => {
        const data = JSON.parse(event.data);
        updateStats(data.stats);
        processVessels(data.vessels);
        processAlerts(data.alerts);
    };

    ws.onclose = (event) => {
        console.warn(`[SOCKET CLOSED] Code: ${event.code}. Attempting recovery in ${reconnectDelay}ms...`);
        // Exponential Backoff Reconnection Logic
        setTimeout(() => {
            reconnectDelay = Math.min(reconnectDelay * 2, MAX_RECONNECT_DELAY);
            connectWebSocket();
        }, reconnectDelay);
    };

    ws.onerror = (error) => {
        console.error("WebSocket encountered an error. It will trigger onclose and attempt reconnect.");
        ws.close();
    };
}

// Initial Kickoff
connectWebSocket();
