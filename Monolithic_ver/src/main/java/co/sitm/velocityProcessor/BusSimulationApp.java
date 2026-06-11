package co.sitm.velocityProcessor;

import co.sitm.util.GeoConstants;
import javax.imageio.ImageIO;
import javax.swing.*;
import java.awt.*;
import java.awt.event.*;
import java.awt.image.BufferedImage;
import java.io.BufferedReader;
import java.io.File;
import java.io.FileReader;
import java.net.URL;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.List;
import java.util.Timer;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class BusSimulationApp extends JFrame {

    private static final String DATAGRAMS_CSV = "D:/FP RING/sitm-mio/datagrams-MiniPilot/datagrams-MiniPilot.csv";
    private static final String ROUTES_CSV = "D:/FP RING/sitm-mio/lines-241-ActiveGT.csv";
    private static final String BUS_ICON_PATH = "assets/symbole-de-bus-bleu.png";

    // Simulation State
    private Map<Integer, String> routeNames = new HashMap<>();
    private Map<Integer, List<DataPoint>> busTrajectories = new ConcurrentHashMap<>();
    private List<Long> timeline = new ArrayList<>();
    private int currentTimeIndex = 0;
    private boolean isPlaying = false;
    private BufferedImage busImage;
    private Integer selectedBusId = null;

    // Map State
    private double centerLat = 3.4215;
    private double centerLon = -76.5205;
    private int zoom = 14;
    private static final int TILE_SIZE = 256;

    private Map<String, BufferedImage> tileCache = new ConcurrentHashMap<>();
    private ExecutorService tileExecutor = Executors.newFixedThreadPool(8);

    private static class Station {
        String name; double lat, lon;
        Station(String name, double lat, double lon) { this.name = name; this.lat = lat; this.lon = lon; }
    }

    private final List<Station> stations = Arrays.asList(
        new Station("Paso del Comercio", 3.4887, -76.4936),
        new Station("Universidades", 3.3670, -76.5291),
        new Station("Andrés Sanín", 3.4438, -76.4834),
        new Station("Menga", 3.4895, -76.5084),
        new Station("Unidad Deportiva", 3.4143, -76.5482),
        new Station("Cañaveralejo", 3.4147, -76.5491),
        new Station("Manzana del Saber", 3.4350, -76.5409),
        new Station("Centro", 3.448353, -76.530064),
        new Station("Flora Industrial", 3.478416, -76.502034),
        new Station("Chiminangos", 3.481719, -76.497999),
        new Station("Caldas", 3.394013, -76.545927),
        new Station("Santa Librada", 3.439801, -76.537028),
        new Station("San Bosco", 3.442294, -76.532464),
        new Station("CAM", 3.454100, -76.533100)
    );

    public BusSimulationApp() {
        setTitle("MIO Simulation - Cali Interactive Map");
        setSize(1300, 900);
        setDefaultCloseOperation(EXIT_ON_CLOSE);
        setLocationRelativeTo(null);

        loadRoutes();
        loadData();
        loadBusIcon();

        SimulationPanel panel = new SimulationPanel();
        add(panel, BorderLayout.CENTER);

        // Control UI
        JPanel controls = new JPanel(new FlowLayout(FlowLayout.CENTER, 15, 10));
        controls.setBackground(new Color(45, 45, 45));
        
        JButton playBtn = new JButton("Iniciar");
        playBtn.setPreferredSize(new Dimension(100, 30));
        
        JTextField searchField = new JTextField(8);
        JButton searchBtn = new JButton("Buscar Ruta");
        
        JLabel timeLabel = new JLabel("00:00:00");
        timeLabel.setForeground(Color.WHITE);
        timeLabel.setFont(new Font("Monospaced", Font.BOLD, 18));
        
        playBtn.addActionListener(e -> {
            isPlaying = !isPlaying;
            playBtn.setText(isPlaying ? "Pausar" : "Continuar");
        });

        searchBtn.addActionListener(e -> {
            String query = searchField.getText().trim().toUpperCase();
            for (Map.Entry<Integer, List<DataPoint>> entry : busTrajectories.entrySet()) {
                String name = routeNames.get(entry.getValue().get(0).lineId);
                if (name != null && name.equalsIgnoreCase(query)) {
                    selectedBusId = entry.getKey();
                    DataPoint p = findPositionAt(entry.getValue(), timeline.get(currentTimeIndex));
                    if (p != null) {
                        centerLat = p.lat;
                        centerLon = p.lon;
                        zoom = 16;
                    }
                    panel.repaint();
                    return;
                }
            }
            JOptionPane.showMessageDialog(this, "Ruta no encontrada: " + query);
        });

        controls.add(playBtn);
        controls.add(new JLabel("  ")); // Spacer
        controls.add(searchField);
        controls.add(searchBtn);
        controls.add(timeLabel);
        add(controls, BorderLayout.SOUTH);

        new Timer().scheduleAtFixedRate(new TimerTask() {
            @Override
            public void run() {
                if (isPlaying && currentTimeIndex < timeline.size() - 1) {
                    currentTimeIndex++;
                    long ts = timeline.get(currentTimeIndex);
                    LocalDateTime dt = LocalDateTime.ofEpochSecond(ts / 1000, 0, ZoneOffset.UTC);
                    SwingUtilities.invokeLater(() -> {
                        timeLabel.setText(dt.format(DateTimeFormatter.ofPattern("HH:mm:ss")));
                        panel.repaint();
                    });
                }
            }
        }, 0, 100);
    }

    private void loadBusIcon() {
        try {
            busImage = ImageIO.read(new File(BUS_ICON_PATH));
        } catch (Exception e) {}
    }

    private void loadRoutes() {
        try (BufferedReader br = new BufferedReader(new FileReader(ROUTES_CSV))) {
            String line = br.readLine();
            while ((line = br.readLine()) != null) {
                String[] cols = line.split(",");
                if (cols.length >= 3) {
                    try {
                        int id = Integer.parseInt(cols[0].replace("\"", ""));
                        routeNames.put(id, cols[2].replace("\"", ""));
                    } catch (Exception ignored) {}
                }
            }
        } catch (Exception e) {}
    }

    private void loadData() {
        DateTimeFormatter dtf = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
        TreeSet<Long> tsSet = new TreeSet<>();
        Map<Integer, List<DataPoint>> allBuses = new HashMap<>();
        Map<Integer, Integer> busToRoute = new HashMap<>();

        try (BufferedReader br = new BufferedReader(new FileReader(DATAGRAMS_CSV))) {
            String line;
            int count = 0;
            while ((line = br.readLine()) != null && count < 300000) {
                String[] cols = line.split(",");
                if (cols.length < 12) continue;
                try {
                    int lineId = Integer.parseInt(cols[7]);
                    if (!routeNames.containsKey(lineId)) continue;
                    int busId = Integer.parseInt(cols[11]);
                    double lat = Long.parseLong(cols[4]) / GeoConstants.COORD_SCALE;
                    double lon = Long.parseLong(cols[5]) / GeoConstants.COORD_SCALE;
                    long ts = LocalDateTime.parse(cols[10], dtf).toInstant(ZoneOffset.UTC).toEpochMilli();
                    
                    if (lat > 3.2 && lat < 3.6 && lon > -76.7 && lon < -76.3) {
                        allBuses.computeIfAbsent(busId, k -> new ArrayList<>()).add(new DataPoint(lat, lon, ts, lineId));
                        busToRoute.put(busId, lineId);
                        tsSet.add(ts);
                        count++;
                    }
                } catch (Exception ignored) {}
            }
        } catch (Exception e) {}

        Map<Integer, Integer> routeToBestBus = new HashMap<>();
        Map<Integer, Integer> routeMaxPoints = new HashMap<>();
        for (Map.Entry<Integer, Integer> entry : busToRoute.entrySet()) {
            int bId = entry.getKey(); int rId = entry.getValue();
            int ptsCount = allBuses.get(bId).size();
            if (ptsCount > routeMaxPoints.getOrDefault(rId, 0)) {
                routeMaxPoints.put(rId, ptsCount); routeToBestBus.put(rId, bId);
            }
        }
        for (Integer bId : routeToBestBus.values()) {
            List<DataPoint> path = allBuses.get(bId);
            path.sort(Comparator.comparingLong(p -> p.ts));
            busTrajectories.put(bId, path);
        }
        timeline.addAll(tsSet);
    }

    private DataPoint findPositionAt(List<DataPoint> path, long ts) {
        DataPoint last = null;
        for (DataPoint dp : path) {
            if (dp.ts <= ts) last = dp;
            else if (last != null) {
                double ratio = (double)(ts - last.ts) / (dp.ts - last.ts);
                return new DataPoint(last.lat + (dp.lat - last.lat) * ratio, last.lon + (dp.lon - last.lon) * ratio, ts, last.lineId);
            } else break;
        }
        return (last != null && ts - last.ts < 60000) ? last : null;
    }

    private class SimulationPanel extends JPanel {
        private Point lastMousePos;

        public SimulationPanel() {
            setBackground(Color.WHITE);
            MouseAdapter mouseHandler = new MouseAdapter() {
                @Override public void mousePressed(MouseEvent e) { 
                    lastMousePos = e.getPoint();
                    selectBusAt(e.getPoint());
                }
                @Override public void mouseDragged(MouseEvent e) {
                    if (lastMousePos != null) {
                        int dx = e.getX() - lastMousePos.x;
                        int dy = e.getY() - lastMousePos.y;
                        double lonPerPixel = 360.0 / (Math.pow(2, zoom) * TILE_SIZE);
                        double latPerPixel = 180.0 / (Math.pow(2, zoom) * TILE_SIZE);
                        centerLon -= dx * lonPerPixel;
                        centerLat += dy * latPerPixel;
                        lastMousePos = e.getPoint();
                        repaint();
                    }
                }
                @Override public void mouseWheelMoved(MouseWheelEvent e) {
                    if (e.getWheelRotation() < 0) { if (zoom < 18) zoom++; }
                    else { if (zoom > 11) zoom--; }
                    repaint();
                }
            };
            addMouseListener(mouseHandler);
            addMouseMotionListener(mouseHandler);
            addMouseWheelListener(mouseHandler);
        }

        private void selectBusAt(Point p) {
            long ts = timeline.get(currentTimeIndex);
            for (Map.Entry<Integer, List<DataPoint>> entry : busTrajectories.entrySet()) {
                DataPoint dp = findPositionAt(entry.getValue(), ts);
                if (dp != null) {
                    int bx = getX(dp.lon);
                    int by = getY(dp.lat);
                    if (Math.abs(bx - p.x) < 20 && Math.abs(by - p.y) < 20) {
                        selectedBusId = entry.getKey();
                        repaint();
                        return;
                    }
                }
            }
            selectedBusId = null;
            repaint();
        }

        @Override
        protected void paintComponent(Graphics g) {
            super.paintComponent(g);
            Graphics2D g2 = (Graphics2D) g;
            g2.setRenderingHint(RenderingHints.KEY_ANTIALIASING, RenderingHints.VALUE_ANTIALIAS_ON);
            
            drawMap(g2);
            drawStations(g2);
            
            if (timeline.isEmpty()) return;
            long currentTs = timeline.get(currentTimeIndex);

            // Draw Trajectory if a bus is selected
            if (selectedBusId != null && busTrajectories.containsKey(selectedBusId)) {
                drawTrajectory(g2, busTrajectories.get(selectedBusId), currentTs);
            }

            for (Map.Entry<Integer, List<DataPoint>> entry : busTrajectories.entrySet()) {
                DataPoint p = findPositionAt(entry.getValue(), currentTs);
                if (p != null) drawBus(g2, p, entry.getKey().equals(selectedBusId));
            }
        }

        private void drawTrajectory(Graphics2D g2, List<DataPoint> path, long currentTs) {
            g2.setStroke(new BasicStroke(3f));
            g2.setColor(new Color(0, 122, 255, 150));
            int lastX = -1, lastY = -1;
            for (DataPoint p : path) {
                if (p.ts > currentTs) break;
                int x = getX(p.lon);
                int y = getY(p.lat);
                if (lastX != -1) g2.drawLine(lastX, lastY, x, y);
                lastX = x; lastY = y;
            }
        }

        private void drawMap(Graphics2D g2) {
            int centerX = getWidth() / 2;
            int centerY = getHeight() / 2;
            double centerTileX = lonToTile(centerLon, zoom);
            double centerTileY = latToTile(centerLat, zoom);
            int txStart = (int)Math.floor(centerTileX - (getWidth() / (double)TILE_SIZE) / 2.0) - 1;
            int txEnd = (int)Math.ceil(centerTileX + (getWidth() / (double)TILE_SIZE) / 2.0) + 1;
            int tyStart = (int)Math.floor(centerTileY - (getHeight() / (double)TILE_SIZE) / 2.0) - 1;
            int tyEnd = (int)Math.ceil(centerTileY + (getHeight() / (double)TILE_SIZE) / 2.0) + 1;

            for (int x = txStart; x <= txEnd; x++) {
                for (int y = tyStart; y <= tyEnd; y++) {
                    BufferedImage tile = getTile(x, y, zoom);
                    int px = (int)((x - centerTileX) * TILE_SIZE) + centerX;
                    int py = (int)((y - centerTileY) * TILE_SIZE) + centerY;
                    if (tile != null) g2.drawImage(tile, px, py, TILE_SIZE, TILE_SIZE, null);
                    else {
                        g2.setColor(new Color(245, 245, 245));
                        g2.fillRect(px, py, TILE_SIZE, TILE_SIZE);
                    }
                }
            }
        }

        private void drawStations(Graphics2D g2) {
            for (Station s : stations) {
                int px = getX(s.lon); int py = getY(s.lat);
                g2.setColor(new Color(0, 102, 204));
                g2.fillRect(px - 5, py - 5, 10, 10);
                g2.setColor(Color.BLACK);
                g2.drawRect(px - 5, py - 5, 10, 10);
                g2.setFont(new Font("Arial", Font.BOLD, 11));
                g2.drawString(s.name, px + 10, py + 5);
            }
        }

        private void drawBus(Graphics2D g2, DataPoint p, boolean isSelected) {
            int px = getX(p.lon); int py = getY(p.lat);
            if (isSelected) {
                g2.setColor(new Color(255, 0, 0, 50));
                g2.fillOval(px - 20, py - 20, 40, 40);
                g2.setColor(Color.RED);
                g2.drawOval(px - 20, py - 20, 40, 40);
            }
            if (busImage != null) g2.drawImage(busImage, px - 12, py - 12, 24, 24, null);
            else { g2.setColor(Color.RED); g2.fillOval(px - 6, py - 6, 12, 12); }
            g2.setColor(isSelected ? Color.RED : new Color(0, 0, 0, 220));
            g2.setFont(new Font("Arial", isSelected ? Font.BOLD : Font.PLAIN, 12));
            g2.drawString(routeNames.getOrDefault(p.lineId, ""), px + 14, py + 5);
        }

        private int getX(double lon) { return (int)((lonToTile(lon, zoom) - lonToTile(centerLon, zoom)) * TILE_SIZE) + getWidth() / 2; }
        private int getY(double lat) { return (int)((latToTile(lat, zoom) - latToTile(centerLat, zoom)) * TILE_SIZE) + getHeight() / 2; }
        private BufferedImage getTile(int x, int y, int z) {
            String key = z + "/" + x + "/" + y;
            if (tileCache.containsKey(key)) return tileCache.get(key);
            tileExecutor.execute(() -> {
                try {
                    BufferedImage img = ImageIO.read(new URL("https://basemaps.cartocdn.com/light_all/" + key + ".png"));
                    if (img != null) { tileCache.put(key, img); SwingUtilities.invokeLater(this::repaint); }
                } catch (Exception ignored) {}
            });
            return null;
        }

        private double lonToTile(double lon, int zoom) { return (lon + 180.0) / 360.0 * (1 << zoom); }
        private double latToTile(double lat, int zoom) {
            double rad = Math.toRadians(lat);
            return (1.0 - Math.log(Math.tan(rad) + 1.0 / Math.cos(rad)) / Math.PI) / 2.0 * (1 << zoom);
        }
    }

    private static class DataPoint {
        double lat, lon; long ts; int lineId;
        DataPoint(double lat, double lon, long ts, int lineId) { this.lat = lat; this.lon = lon; this.ts = ts; this.lineId = lineId; }
    }

    public static void main(String[] args) {
        SwingUtilities.invokeLater(() -> new BusSimulationApp().setVisible(true));
    }
}
