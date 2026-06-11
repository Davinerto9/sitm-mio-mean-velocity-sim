import csv
import json
import os
from datetime import datetime

HTML_TEMPLATE = """<!DOCTYPE html>
<html>
<head>
    <title>Simulación SITM-MIO - Cali</title>
    <meta charset="utf-8" />
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <link rel="stylesheet" href="https://unpkg.com/leaflet@1.9.4/dist/leaflet.css" />
    <script src="https://unpkg.com/leaflet@1.9.4/dist/leaflet.js"></script>
    <style>
        body { margin: 0; padding: 0; font-family: 'Segoe UI', Tahoma, Geneva, Verdana, sans-serif; }
        #map { height: 100vh; width: 100vw; }
        .control-panel {
            position: absolute;
            bottom: 30px;
            left: 50%;
            transform: translateX(-50%);
            z-index: 1000;
            background: rgba(255, 255, 255, 0.9);
            padding: 15px 25px;
            border-radius: 30px;
            box-shadow: 0 4px 15px rgba(0,0,0,0.3);
            display: flex;
            align-items: center;
            gap: 20px;
            min-width: 400px;
        }
        .info-panel {
            position: absolute;
            top: 10px;
            right: 10px;
            z-index: 1000;
            background: white;
            padding: 15px;
            border-radius: 8px;
            box-shadow: 0 2px 10px rgba(0,0,0,0.2);
            width: 250px;
        }
        button {
            padding: 8px 15px;
            border-radius: 20px;
            border: none;
            background: #007bff;
            color: white;
            cursor: pointer;
            font-weight: bold;
        }
        button:hover { background: #0056b3; }
        #time-display { font-family: monospace; font-size: 1.2em; font-weight: bold; }
        input[type=range] { width: 200px; }
    </style>
</head>
<body>

<div id="map"></div>

<div class="info-panel">
    <h3>Simulación MIO</h3>
    <div id="stats">Cargando datos...</div>
    <hr>
    <div id="active-buses">Buses activos: 0</div>
</div>

<div class="control-panel">
    <button id="play-btn">Iniciar</button>
    <div id="time-display">00:00:00</div>
    <input type="range" id="time-slider" min="0" max="100" value="0">
    <select id="speed-select">
        <option value="1">1x</option>
        <option value="5">5x</option>
        <option value="10" selected>10x</option>
        <option value="30">30x</option>
    </select>
</div>

<script>
    const map = L.map('map').setView([3.43722, -76.5225], 13);
    L.tileLayer('https://{s}.tile.basemaps.cartocdn.com/light_all/{z}/{x}/{y}{r}.png', {
        attribution: '&copy; OpenStreetMap &copy; CARTO'
    }).addTo(map);

    const simulationData = [DATA_PLACEHOLDER];
    const routeNames = [ROUTES_PLACEHOLDER][0];

    let currentTimeIndex = 0;
    let isPlaying = false;
    let timer = null;
    let playbackSpeed = 10;

    // timeline: Array de timestamps únicos ordenados
    const timestamps = [...new Set(simulationData.flatMap(b => b.points.map(p => p.t)))].sort((a,b) => a-b);
    const startTime = timestamps[0];
    const endTime = timestamps[timestamps.length - 1];
    
    document.getElementById('time-slider').max = timestamps.length - 1;

    const busMarkers = {}; // busId -> marker

    function updateMarkers(timeIndex) {
        const targetTs = timestamps[timeIndex];
        const date = new Date(targetTs);
        document.getElementById('time-display').innerText = date.toTimeString().split(' ')[0];
        document.getElementById('time-slider').value = timeIndex;

        let activeCount = 0;

        simulationData.forEach(bus => {
            // Encontrar el punto más cercano o exacto para este timestamp
            const point = bus.points.find(p => p.t === targetTs);
            
            if (point) {
                activeCount++;
                if (!busMarkers[bus.id]) {
                    busMarkers[bus.id] = L.circleMarker([point.lat, point.lon], {
                        radius: 6,
                        fillColor: "#e67e22",
                        color: "#fff",
                        weight: 2,
                        opacity: 1,
                        fillOpacity: 0.9
                    }).addTo(map);
                    
                    const name = routeNames[bus.line] || bus.line;
                    busMarkers[bus.id].bindTooltip(`<b>Bus: ${bus.id}</b><br>Ruta: ${name}`, { permanent: false, direction: 'top' });
                } else {
                    busMarkers[bus.id].setLatLng([point.lat, point.lon]);
                }
            } else {
                // Si el bus no tiene datos en este segundo, podríamos ocultarlo o dejarlo donde estaba
                // Para simplificar, lo dejamos si tuvo un dato previo en la ventana de tiempo
            }
        });

        document.getElementById('active-buses').innerText = `Buses activos: ${activeCount}`;
    }

    function step() {
        if (currentTimeIndex < timestamps.length - 1) {
            currentTimeIndex++;
            updateMarkers(currentTimeIndex);
            timer = setTimeout(step, 1000 / playbackSpeed);
        } else {
            isPlaying = false;
            document.getElementById('play-btn').innerText = "Reiniciar";
        }
    }

    document.getElementById('play-btn').onclick = () => {
        if (isPlaying) {
            isPlaying = false;
            clearTimeout(timer);
            document.getElementById('play-btn').innerText = "Continuar";
        } else {
            if (currentTimeIndex >= timestamps.length - 1) currentTimeIndex = 0;
            isPlaying = true;
            document.getElementById('play-btn').innerText = "Pausar";
            step();
        }
    };

    document.getElementById('time-slider').oninput = (e) => {
        currentTimeIndex = parseInt(e.target.value);
        updateMarkers(currentTimeIndex);
    };

    document.getElementById('speed-select').onchange = (e) => {
        playbackSpeed = parseInt(e.target.value);
    };

    // Inicializar
    document.getElementById('stats').innerText = `Total Buses: ${simulationData.length}`;
    updateMarkers(0);

</script>

</body>
</html>
"""

def generate_simulation(datagrams_csv, routes_csv, output_html, max_lines=50000):
    route_map = {}
    try:
        with open(routes_csv, 'r', encoding='utf-8') as f:
            reader = csv.DictReader(f)
            for row in reader:
                # El archivo tiene cabeceras en mayúsculas
                line_id = row.get('LINEID') or row.get('lineId')
                short_name = row.get('SHORTNAME') or row.get('shortName')
                if line_id:
                    route_map[line_id] = short_name
    except Exception as e:
        print(f"Warning: Could not load routes: {e}")

    buses = {} # bus_id -> { id, line, points: [] }
    
    try:
        with open(datagrams_csv, 'r', encoding='utf-8') as f:
            reader = csv.reader(f)
            count = 0
            for row in reader:
                if len(row) < 12: continue
                try:
                    lat = float(row[4]) / 1e7
                    lon = float(row[5]) / 1e7
                    line_id = row[7]
                    # Parse timestamp "2019-05-27 20:14:43"
                    ts_str = row[10]
                    dt = datetime.strptime(ts_str, "%Y-%m-%d %H:%M:%S")
                    ts = int(dt.timestamp() * 1000)
                    bus_id = row[11]

                    if 3.3 < lat < 3.6 and -76.6 < lon < -76.4:
                        if bus_id not in buses:
                            buses[bus_id] = {'id': bus_id, 'line': line_id, 'points': []}
                        
                        buses[bus_id]['points'].append({'lat': lat, 'lon': lon, 't': ts})
                        count += 1
                except:
                    continue
                
                if count >= max_lines: break

        # Limpiar buses con pocos puntos y ordenar cronológicamente
        sim_data = []
        for b_id, b_data in buses.items():
            if len(b_data['points']) > 1:
                b_data['points'].sort(key=lambda x: x['t'])
                sim_data.append(b_data)

        html_content = HTML_TEMPLATE.replace("[DATA_PLACEHOLDER]", json.dumps(sim_data))
        html_content = html_content.replace("[ROUTES_PLACEHOLDER]", json.dumps([route_map]))
        
        with open(output_html, 'w', encoding='utf-8') as f:
            f.write(html_content)
        print(f"Generated simulation with {len(sim_data)} buses to {output_html}")

    except Exception as e:
        print(f"Error: {e}")

if __name__ == "__main__":
    datagrams = r"D:\FP RING\sitm-mio\datagrams-MiniPilot\datagrams-MiniPilot.csv"
    routes = r"D:\FP RING\sitm-mio\lines-241-ActiveGT.csv"
    output = "bus_sim.html"
    generate_simulation(datagrams, routes, output)
