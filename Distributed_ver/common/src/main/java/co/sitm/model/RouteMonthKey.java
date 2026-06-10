package co.sitm.model;

/**
 * Clave para el mapa de resultados.
 * OPTIMIZADA: Evita Objects.hash() para prevenir allocación de arrays en hashCode().
 */
public final class RouteMonthKey {

    public final int    lineId;
    public final String yearMonth;

    public RouteMonthKey(int lineId, String yearMonth) {
        this.lineId    = lineId;
        this.yearMonth = yearMonth;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof RouteMonthKey)) return false;
        RouteMonthKey k = (RouteMonthKey) o;
        return lineId == k.lineId && yearMonth.equals(k.yearMonth);
    }

    @Override
    public int hashCode() {
        int result = lineId;
        result = 31 * result + (yearMonth != null ? yearMonth.hashCode() : 0);
        return result;
    }

    @Override
    public String toString() {
        return lineId + "_" + yearMonth;
    }
}
