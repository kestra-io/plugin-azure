package io.kestra.plugin.azure.synapse;

import java.math.BigDecimal;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.util.UUID;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import microsoft.sql.DateTimeOffset;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class SynapseCellConverterTest {
    static Stream<Object> valuesReturnedAsIs() {
        return Stream.of("text", true, (short) 1, 2, 3L, 4.5f, 5.5d, new BigDecimal("12.3400"), new byte[] { 1, 2 });
    }

    @ParameterizedTest
    @MethodSource("valuesReturnedAsIs")
    void shouldReturnSimpleTypesAsIs(Object value) throws Exception {
        var rs = mock(ResultSet.class);
        when(rs.getObject(1)).thenReturn(value);

        assertThat(SynapseCellConverter.convert(rs, 1), is(sameInstance(value)));
    }

    @Test
    void shouldReturnNullForSqlNull() throws Exception {
        var rs = mock(ResultSet.class);
        when(rs.getObject(1)).thenReturn(null);

        assertThat(SynapseCellConverter.convert(rs, 1), is(nullValue()));
    }

    @Test
    void shouldConvertDatetimeToLocalDateTimeWithoutInventingATimeZone() throws Exception {
        var expected = LocalDateTime.of(2026, 3, 29, 2, 30, 0, 123_456_700);
        var rs = mock(ResultSet.class);
        when(rs.getObject(1)).thenReturn(Timestamp.valueOf("2026-01-01 00:00:00"));
        when(rs.getObject(1, LocalDateTime.class)).thenReturn(expected);

        assertThat(SynapseCellConverter.convert(rs, 1), is(expected));
    }

    @Test
    void shouldConvertDateToLocalDate() throws Exception {
        var expected = LocalDate.of(2026, 12, 18);
        var rs = mock(ResultSet.class);
        when(rs.getObject(1)).thenReturn(java.sql.Date.valueOf("2026-01-01"));
        when(rs.getObject(1, LocalDate.class)).thenReturn(expected);

        assertThat(SynapseCellConverter.convert(rs, 1), is(expected));
    }

    @Test
    void shouldConvertTimeToLocalTime() throws Exception {
        var expected = LocalTime.of(13, 45, 10, 500_000_000);
        var rs = mock(ResultSet.class);
        when(rs.getObject(1)).thenReturn(Time.valueOf("00:00:00"));
        when(rs.getObject(1, LocalTime.class)).thenReturn(expected);

        assertThat(SynapseCellConverter.convert(rs, 1), is(expected));
    }

    @Test
    void shouldConvertDatetimeOffsetToOffsetDateTimeKeepingTheOffset() throws Exception {
        var timestamp = Timestamp.valueOf("2026-06-01 10:00:00");
        var rs = mock(ResultSet.class);
        when(rs.getObject(1)).thenReturn(DateTimeOffset.valueOf(timestamp, 120));

        var result = (java.time.OffsetDateTime) SynapseCellConverter.convert(rs, 1);

        assertThat(result.getOffset(), is(ZoneOffset.ofHours(2)));
        assertThat(result.toInstant(), is(timestamp.toInstant()));
    }

    @Test
    void shouldConvertUuidToString() throws Exception {
        var uuid = UUID.fromString("123e4567-e89b-12d3-a456-426614174000");
        var rs = mock(ResultSet.class);
        when(rs.getObject(1)).thenReturn(uuid);

        assertThat(SynapseCellConverter.convert(rs, 1), is("123e4567-e89b-12d3-a456-426614174000"));
    }

    @Test
    void shouldFailWithColumnAndTypeInfoForUnsupportedTypes() throws Exception {
        var rs = mock(ResultSet.class);
        var metaData = mock(ResultSetMetaData.class);
        when(rs.getObject(2)).thenReturn(new StringBuilder("not supported"));
        when(rs.getMetaData()).thenReturn(metaData);
        when(metaData.getColumnLabel(2)).thenReturn("payload");
        when(metaData.getColumnTypeName(2)).thenReturn("xml");

        var exception = assertThrows(IllegalArgumentException.class, () -> SynapseCellConverter.convert(rs, 2));

        assertThat(exception.getMessage(), containsString("java.lang.StringBuilder"));
        assertThat(exception.getMessage(), containsString("'payload'"));
        assertThat(exception.getMessage(), containsString("'xml'"));
    }

    @Test
    void shouldMapRowKeepingColumnOrderAndLabels() throws Exception {
        var rs = mock(ResultSet.class);
        var metaData = mock(ResultSetMetaData.class);
        when(rs.getMetaData()).thenReturn(metaData);
        when(metaData.getColumnCount()).thenReturn(3);
        when(metaData.getColumnLabel(1)).thenReturn("id");
        when(metaData.getColumnLabel(2)).thenReturn("name");
        when(metaData.getColumnLabel(3)).thenReturn("amount");
        when(rs.getObject(1)).thenReturn(7);
        when(rs.getObject(2)).thenReturn("alice");
        when(rs.getObject(3)).thenReturn(null);

        var row = SynapseCellConverter.mapRow(rs);

        assertThat(row.keySet(), contains("id", "name", "amount"));
        assertThat(row.get("id"), is(7));
        assertThat(row.get("name"), is("alice"));
        assertThat(row.get("amount"), is(nullValue()));
    }

    @Test
    void shouldKeepAnUnnamedColumnUnderItsEmptyLabel() throws Exception {
        var rs = mock(ResultSet.class);
        var metaData = mock(ResultSetMetaData.class);
        when(rs.getMetaData()).thenReturn(metaData);
        when(metaData.getColumnCount()).thenReturn(1);
        when(metaData.getColumnLabel(1)).thenReturn("");
        when(rs.getObject(1)).thenReturn(1);

        assertThat(SynapseCellConverter.mapRow(rs).get(""), is(1));
    }
}