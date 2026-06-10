package co.sitm.model;

import java.util.Objects;

public class RouteMonthKey {
    public final int lineId;
    public final String yearMonth;

    public RouteMonthKey(int lineId, String yearMonth) {
        this.lineId = lineId;
        this.yearMonth = yearMonth;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        RouteMonthKey that = (RouteMonthKey) o;
        return lineId == that.lineId && Objects.equals(yearMonth, that.yearMonth);
    }

    @Override
    public int hashCode() {
        return Objects.hash(lineId, yearMonth);
    }

    @Override
    public String toString() {
        return lineId + "_" + yearMonth;
    }
}
