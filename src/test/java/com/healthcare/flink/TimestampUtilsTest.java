// src/test/java/com/healthcare/flink/TimestampUtilsTest.java
package com.healthcare.flink;

import com.healthcare.flink.utils.TimestampUtils;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for TimestampUtils.
 * Demonstrates how to test timestamp parsing logic.
 */
public class TimestampUtilsTest {
    
    @Test
    public void testParseIsoTimestamp() {
        // Test valid ISO timestamp
        String input = "2026-12-02T11:00:29.022363";
        LocalDateTime result = TimestampUtils.parseIsoTimestamp(input);
        
        assertNotNull(result);
        assertEquals(2026, result.getYear());
        assertEquals(12, result.getMonthValue());
        assertEquals(2, result.getDayOfMonth());
        assertEquals(11, result.getHour());
        assertEquals(0, result.getMinute());
        assertEquals(29, result.getSecond());
    }
    
    @Test
    public void testParseIsoTimestampWithoutMicroseconds() {
        // Test ISO timestamp without microseconds
        String input = "2026-12-02T11:00:29";
        LocalDateTime result = TimestampUtils.parseIsoTimestamp(input);
        
        assertNotNull(result);
        assertEquals(2026, result.getYear());
    }
    
    @Test
    public void testParseIsoTimestampNull() {
        // Test null input
        LocalDateTime result = TimestampUtils.parseIsoTimestamp(null);
        assertNull(result);
    }
    
    @Test
    public void testParseIsoTimestampInvalid() {
        // Test invalid input
        LocalDateTime result = TimestampUtils.parseIsoTimestamp("not-a-timestamp");
        assertNull(result);
    }
    
    @Test
    public void testToSqlTimestamp() {
        // Test conversion to SQL format
        LocalDateTime dateTime = LocalDateTime.of(2026, 12, 2, 11, 0, 29, 22363000);
        String result = TimestampUtils.toSqlTimestamp(dateTime);
        
        assertNotNull(result);
        assertTrue(result.startsWith("2026-12-02 11:00:29"));
    }
}