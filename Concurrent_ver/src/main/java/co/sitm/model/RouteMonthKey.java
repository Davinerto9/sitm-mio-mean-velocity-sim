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
        return Objects.hash(lineId, yearMonth);
    }

    @Override
    public String toString() {
        return "lineId=" + lineId + ", mes=" + yearMonth;
    }
}