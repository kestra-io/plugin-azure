package io.kestra.plugin.azure.synapse;

import java.math.BigDecimal;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

import microsoft.sql.DateTimeOffset;

final class SynapseCellConverter {
    private SynapseCellConverter() {
    }

    static Map<String, Object> mapRow(ResultSet rs) throws SQLException {
        var metaData = rs.getMetaData();
        var columnCount = metaData.getColumnCount();
        var row = new LinkedHashMap<String, Object>(columnCount * 2);

        for (var i = 1; i <= columnCount; i++) {
            row.put(metaData.getColumnLabel(i), convert(rs, i));
        }

        return row;
    }

    static Object convert(ResultSet rs, int columnIndex) throws SQLException {
        var data = rs.getObject(columnIndex);

        if (data == null) {
            return null;
        }

        if (
            data instanceof String
                || data instanceof Boolean
                || data instanceof Short
                || data instanceof Integer
                || data instanceof Long
                || data instanceof Float
                || data instanceof Double
                || data instanceof BigDecimal
                || data instanceof byte[]
        ) {
            return data;
        }

        if (data instanceof Timestamp) {
            return rs.getObject(columnIndex, LocalDateTime.class);
        }

        if (data instanceof java.sql.Date) {
            return rs.getObject(columnIndex, LocalDate.class);
        }

        if (data instanceof Time) {
            return rs.getObject(columnIndex, LocalTime.class);
        }

        if (data instanceof DateTimeOffset offset) {
            return offset.getOffsetDateTime();
        }

        if (data instanceof UUID) {
            return data.toString();
        }

        var metaData = rs.getMetaData();
        throw new IllegalArgumentException(
            "Data of type '" + data.getClass().getName() + "' for column '" + metaData.getColumnLabel(columnIndex)
                + "' is not supported, the column type is '" + metaData.getColumnTypeName(columnIndex) + "'"
        );
    }
}