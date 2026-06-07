package co.sitm.model;

import java.util.Objects;

/**
 * Clave compuesta para la agregación GROUP BY lzineId + mes.
 * Mes en formato "YYYY-MM" para ordenar lexicográficamente.
 */
public final class RouteMonthKey {

    public final int    lineId;
    public final String yearMonth; // ej: "2019-05"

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
        // Optimización: hash manual para evitar el varargs de Objects.hash
        int result = lineId;
        result = 31 * result + (yearMonth != null ? yearMonth.hashCode() : 0);
        return result;
    }

    @Override
    public String toString() {
        return "lineId=" + lineId + ", mes=" + yearMonth;
    }
}