package co.sitm.visualizer;

import MIO.MasterCoordinatorPrx;
import MIO.TrajectoryQueuePrx;
import javafx.application.Platform;
import javafx.embed.swing.JFXPanel;
import javafx.scene.Scene;
import javafx.scene.web.WebEngine;
import javafx.scene.web.WebView;

import javax.swing.*;
import java.awt.*;
import java.io.BufferedReader;
import java.io.FileReader;
import java.net.URL;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;

/**
 * «component» BusSimulationApp  —  Estación del operador CCO
 *
 * Responsabilidades:
 *  1. Construir la UI Swing + WebView (map.html).
 *  2. Recibir la petición del operador ("Cargar recorridos T31, P10B")
 *     y lanzar una QueryState + ConsumerThread por cada ruta.
 *  3. Arrancar el RenderPump que proyecta el modelo al mapa.
 *  4. Gestionar la reproducción de la simulación (animación de buses).
 *
 * Lo que esta clase NO hace:
 *  - NO hace dequeue() directamente. Eso es ConsumerThread.
 *  - NO escribe en el DOM de Leaflet directamente. Eso es RenderPump.
 *
 * El diagrama de deployment muestra:
 *   BusSimulationApp → (crea) → ConsumerThread → (drena) → TrajectoryQueueServant
 *   BusSimulationApp → (crea) → RenderPump     → (lee)   → QueryState → Leaflet
 */
public class BusSimulationApp extends JFrame {

    static final String[] PALETTE = {"#e74c3c", "#8e44ad", "#1d9e75", "#d35400", "#0c447c"};
    static final double LAT_TO_M = 110_574.0;
    static final double LON_TO_M = 111_320.0 * Math.cos(Math.toRadians(3.42));

    // ── dependencias externas ───────────────────────────────────────────
    private final MasterCoordinatorPrx coordinator;
    private final TrajectoryQueuePrx queue;
    private final String linesCsvPath;

    // ── catálogo de rutas ────────────────────────────────────────────────
    private final Map<Integer, String> routeNames = new HashMap<>();
    private final Map<String, Integer> routeIds   = new HashMap<>();

    // ── modelo compartido entre ConsumerThread y RenderPump ─────────────
    private final ConcurrentHashMap<String, QueryState> activeQueries = new ConcurrentHashMap<>();

    // ── componentes internos ─────────────────────────────────────────────
    private WebEngine webEngine;
    private RenderPump renderPump;
    private final JFXPanel jfxPanel = new JFXPanel();
    private boolean isMapLoaded = false;

    // ── estado de reproducción (simulación de buses) ─────────────────────
    private final Map<Integer, List<QueryState.DataPoint>> busTrajectories = new HashMap<>();
    private final List<Long> timeline = new ArrayList<>();
    private int currentTimeIndex = 0;
    private boolean isPlaying = false;
    private Integer selectedBusId = null;
    private final JButton playBtn = new JButton("Reproducir simulación");

    private static final List<Station> STATIONS = List.of(
            new Station("Paso del Comercio", 3.4887, -76.4936),
            new Station("Universidades",     3.3670, -76.5291),
            new Station("Andrés Sanín",      3.4438, -76.4834),
            new Station("Menga",             3.4895, -76.5084),
            new Station("Unidad Deportiva",  3.4143, -76.5482),
            new Station("Cañaveralejo",      3.4147, -76.5491),
            new Station("Manzana del Saber", 3.4350, -76.5409),
            new Station("Centro",            3.448353, -76.530064),
            new Station("Flora Industrial",  3.478416, -76.502034),
            new Station("Chiminangos",       3.481719, -76.497999),
            new Station("Caldas",            3.394013, -76.545927),
            new Station("Santa Librada",     3.439801, -76.537028),
            new Station("San Bosco",         3.442294, -76.532464),
            new Station("CAM",               3.454100, -76.533100));

    public BusSimulationApp(MasterCoordinatorPrx coordinator, TrajectoryQueuePrx queue, String linesCsvPath) {
        this.coordinator  = coordinator;
        this.queue        = queue;
        this.linesCsvPath = linesCsvPath;

        setTitle("SITM-MIO — Visualización distribuida (Asynchronous Queuing)");
        setSize(1300, 900);
        setDefaultCloseOperation(EXIT_ON_CLOSE);
        setLocationRelativeTo(null);
        System.setProperty("prism.order", "d3d,sw");
        System.setProperty("prism.vsync", "false");

        loadRoutes();
        buildUi();
        Platform.runLater(this::initWebView);

        // Reproducción animada de buses (igual que la versión monolítica)
        new Timer(300, e -> { if (isPlaying && !timeline.isEmpty()
                && currentTimeIndex < timeline.size() - 1) {
            currentTimeIndex++;
            refreshPlayback();
        }}).start();
    }

    // ── lanzamiento de consultas distribuidas ────────────────────────────

    public void launchQueries(String routesText, String fromText, String toText) {
        long fromTs = parseDate(fromText, false);
        long toTs   = parseDate(toText, true);

        // Resetear estado
        if (renderPump != null) renderPump.stop();
        activeQueries.clear();
        busTrajectories.clear();
        timeline.clear();
        currentTimeIndex = 0;
        isPlaying = false;
        playBtn.setEnabled(false);
        playBtn.setText("Reproducir simulación");
        Platform.runLater(() -> webEngine.executeScript("clearRoutes(); clearMap();"));

        String[] names = routesText.toUpperCase().split(",");
        int launched = 0;
        for (String raw : names) {
            String name = raw.trim();
            if (name.isEmpty() || launched >= 5) continue;
            Integer lineId = routeIds.get(name);
            if (lineId == null) { System.err.println("Ruta desconocida: " + name); continue; }

            String queryId = coordinator.requestTrajectory(lineId, fromTs, toTs);
            if (queryId == null || queryId.isEmpty()) {
                System.err.println("Maestro sin workers; consulta rechazada.");
                return;
            }
            QueryState qs = new QueryState(queryId, name, PALETTE[launched % PALETTE.length]);
            activeQueries.put(queryId, qs);

            // Un ConsumerThread por consulta
            new ConsumerThread(queue, qs, this::onQueryFinished).start();
            launched++;
        }

        // Un RenderPump compartido para todas las consultas activas
        renderPump = new RenderPump(activeQueries, webEngine, this::onAllQueriesDone);
        renderPump.start();
    }

    // ── callbacks de ciclo de vida ────────────────────────────────────────

    /** Llamado en el hilo del ConsumerThread al terminar CADA consulta. */
    private void onQueryFinished() {
        // ¿Terminaron todas?  La comprobación la hace el RenderPump en su tick.
    }

    /**
     * Llamado en el hilo del Timer de RenderPump cuando ALL queries are done.
     * Se ejecuta en el EDT de Swing (Timer Swing).
     */
    private void onAllQueriesDone() {
        if (renderPump != null) renderPump.stop();

        TreeSet<Long> tsSet = new TreeSet<>();
        busTrajectories.clear();
        for (QueryState qs : activeQueries.values()) {
            synchronized (qs) {
                for (Map.Entry<Integer, List<QueryState.DataPoint>> e : qs.busPoints.entrySet()) {
                    List<QueryState.DataPoint> sorted = new ArrayList<>(e.getValue());
                    sorted.sort(Comparator.comparingLong(p -> p.ts));
                    busTrajectories.put(e.getKey(), sorted);
                    for (QueryState.DataPoint p : sorted) tsSet.add(p.ts);
                }
            }
        }
        timeline.clear();
        timeline.addAll(tsSet);
        currentTimeIndex = 0;
        SwingUtilities.invokeLater(() -> playBtn.setEnabled(!timeline.isEmpty()));
    }

    // ── reproducción (simulación de movimiento de buses) ─────────────────

    private void refreshPlayback() {
        if (webEngine == null || !isMapLoaded || timeline.isEmpty()) return;
        long ts = timeline.get(currentTimeIndex);
        String timeStr = LocalDateTime.ofEpochSecond(ts / 1000, 0, ZoneOffset.UTC)
                .format(DateTimeFormatter.ofPattern("HH:mm:ss"));
        StringBuilder batch = new StringBuilder();
        for (Map.Entry<Integer, List<QueryState.DataPoint>> entry : busTrajectories.entrySet()) {
            QueryState.DataPoint p = findPositionAt(entry.getValue(), ts);
            if (p == null) continue;
            boolean isSel = entry.getKey().equals(selectedBusId);
            double speed  = calculateSpeed(entry.getValue(), ts);
            String route  = "?";
            for (QueryState qs : activeQueries.values()) {
                if (qs.busPoints.containsKey(entry.getKey())) { route = qs.routeName; break; }
            }
            batch.append(String.format(Locale.US,
                    "updateBus(%d,%f,%f,'%s','%s',%b,%.1f);",
                    entry.getKey(), p.lat, p.lon, route, timeStr, isSel, speed));
        }
        if (batch.length() > 0) {
            String script = batch.toString();
            Platform.runLater(() -> { try { webEngine.executeScript(script); } catch (Exception ignored) { } });
        }
    }

    private QueryState.DataPoint findPositionAt(List<QueryState.DataPoint> path, long ts) {
        QueryState.DataPoint last = null;
        for (QueryState.DataPoint dp : path) {
            if (dp.ts <= ts) last = dp;
            else if (last != null) {
                double r = (double)(ts - last.ts) / (dp.ts - last.ts);
                return new QueryState.DataPoint(last.lat + (dp.lat - last.lat) * r,
                        last.lon + (dp.lon - last.lon) * r, ts);
            } else break;
        }
        return (last != null && ts - last.ts < 60_000) ? last : null;
    }

    private double calculateSpeed(List<QueryState.DataPoint> path, long ts) {
        for (int i = 0; i < path.size() - 1; i++) {
            if (path.get(i).ts <= ts && path.get(i+1).ts > ts) {
                QueryState.DataPoint p1 = path.get(i), p2 = path.get(i+1);
                double dy = (p2.lat - p1.lat) * LAT_TO_M;
                double dx = (p2.lon - p1.lon) * LON_TO_M;
                double dtSec = (p2.ts - p1.ts) / 1000.0;
                return dtSec > 0 ? Math.sqrt(dy*dy + dx*dx) / dtSec * 3.6 : 0.0;
            }
        }
        return 0.0;
    }

    // ── construcción de UI ────────────────────────────────────────────────

    private void buildUi() {
        setLayout(new BorderLayout());
        add(jfxPanel, BorderLayout.CENTER);

        JPanel bar = new JPanel(new BorderLayout());
        bar.setBackground(new Color(30, 30, 30));

        playBtn.setEnabled(false);
        playBtn.addActionListener(e -> {
            isPlaying = !isPlaying;
            playBtn.setText(isPlaying ? "Pausar simulación" : "Reproducir simulación");
        });

        JCheckBox followCb = new JCheckBox("Seguir selección");
        followCb.setForeground(Color.WHITE); followCb.setOpaque(false);
        followCb.addActionListener(e -> Platform.runLater(() ->
                webEngine.executeScript("setFollow(" + followCb.isSelected() + ")")));

        JPanel left = new JPanel(new FlowLayout(FlowLayout.LEFT)); left.setOpaque(false);
        left.add(playBtn); left.add(followCb);

        JTextField routesField = new JTextField("T31", 14);
        JTextField fromField   = new JTextField(10);
        JTextField toField     = new JTextField(10);
        JButton loadBtn = new JButton("Cargar recorridos");
        loadBtn.addActionListener(e ->
                launchQueries(routesField.getText(), fromField.getText(), toField.getText()));

        JPanel right = new JPanel(new FlowLayout(FlowLayout.RIGHT)); right.setOpaque(false);
        addLabel(right, "Rutas (máx 5, coma):"); right.add(routesField);
        addLabel(right, "Desde yyyy-MM-dd:");    right.add(fromField);
        addLabel(right, "Hasta:");               right.add(toField);
        right.add(loadBtn);

        bar.add(left, BorderLayout.WEST);
        bar.add(right, BorderLayout.EAST);
        add(bar, BorderLayout.SOUTH);
    }

    private void initWebView() {
        WebView webView = new WebView();
        webEngine = webView.getEngine();
        URL url = getClass().getResource("/map.html");
        if (url != null) {
            webEngine.getLoadWorker().stateProperty().addListener((obs, o, n) -> {
                if (n == javafx.concurrent.Worker.State.SUCCEEDED) {
                    isMapLoaded = true;
                    sendStationsToJS();
                }
            });
            webEngine.load(url.toExternalForm());
        }
        webEngine.locationProperty().addListener((obs, old, loc) -> {
            if (loc != null && loc.contains("bus-select:")) {
                try {
                    selectedBusId = Integer.parseInt(loc.split(":")[1]);
                    List<QueryState.DataPoint> path = busTrajectories.get(selectedBusId);
                    if (path != null) sendSelectedTrajectory(path);
                    refreshPlayback();
                } catch (Exception ignored) { }
            }
        });
        jfxPanel.setScene(new Scene(webView));
    }

    private void sendStationsToJS() {
        StringBuilder sb = new StringBuilder("drawStations([");
        for (int i = 0; i < STATIONS.size(); i++) {
            Station s = STATIONS.get(i);
            sb.append(String.format(Locale.US, "{name:'%s',lat:%f,lon:%f}", s.name, s.lat, s.lon));
            if (i < STATIONS.size() - 1) sb.append(",");
        }
        sb.append("])");
        webEngine.executeScript(sb.toString());
    }

    private void sendSelectedTrajectory(List<QueryState.DataPoint> path) {
        int stride = Math.max(1, path.size() / RenderPump.MAX_POINTS_PER_POLYLINE);
        StringBuilder sb = new StringBuilder("setSelectedTrajectory([");
        for (int i = 0; i < path.size(); i += stride) {
            QueryState.DataPoint p = path.get(i);
            sb.append(String.format(Locale.US, "[%.5f,%.5f],", p.lat, p.lon));
        }
        if (sb.charAt(sb.length() - 1) == ',') sb.setLength(sb.length() - 1);
        sb.append("])");
        String script = sb.toString();
        Platform.runLater(() -> webEngine.executeScript(script));
    }

    private void loadRoutes() {
        try (BufferedReader br = new BufferedReader(new FileReader(linesCsvPath))) {
            br.readLine();
            String line;
            while ((line = br.readLine()) != null) {
                String[] cols = line.split(",");
                if (cols.length < 3) continue;
                try {
                    int id = Integer.parseInt(cols[0].replace("\"", ""));
                    String name = cols[2].replace("\"", "").toUpperCase();
                    routeNames.put(id, name); routeIds.put(name, id);
                } catch (Exception ignored) { }
            }
            System.out.println("[app] rutas cargadas: " + routeNames.size());
        } catch (Exception e) { System.err.println("[app] error leyendo rutas: " + e); }
    }

    private long parseDate(String text, boolean endOfDay) {
        try {
            LocalDate d = LocalDate.parse(text.trim());
            return (endOfDay ? d.atTime(23,59,59) : d.atStartOfDay())
                    .toInstant(ZoneOffset.UTC).toEpochMilli();
        } catch (Exception e) { return 0; }
    }

    private void addLabel(JPanel panel, String text) {
        JLabel l = new JLabel(text); l.setForeground(Color.WHITE); panel.add(l);
    }

    private record Station(String name, double lat, double lon) {}
}
