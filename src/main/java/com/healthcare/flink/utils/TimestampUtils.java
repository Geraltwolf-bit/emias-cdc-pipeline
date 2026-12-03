// src/main/java/com/healthcare/flink/utils/TimestampUtils.java
package com.healthcare.flink.utils;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;

/**
 * Utility class for parsing ISO 8601 timestamps from Kafka.
 * Handles the 'T' separator and microsecond precision.
 */
public class TimestampUtils {
    
    // Formatter for ISO 8601 with 'T' separator
    private static final DateTimeFormatter ISO_FORMATTER = 
        DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSSSS");
    
    // Formatter for standard SQL timestamp
    private static final DateTimeFormatter SQL_FORMATTER = 
        DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS");
    
    /**
     * Parses an ISO 8601 timestamp string to LocalDateTime.
     * 
     * @param timestampStr The timestamp string (e.g., "2026-12-02T11:00:29.022363")
     * @return LocalDateTime object, or null if parsing fails
     */
    public static LocalDateTime parseIsoTimestamp(String timestampStr) {
        if (timestampStr == null || timestampStr.isEmpty()) {
            return null;
        }
        
        try {
            return LocalDateTime.parse(timestampStr, ISO_FORMATTER);
        } catch (DateTimeParseException e) {
            // Try alternative format (without microseconds)
            try {
                DateTimeFormatter altFormatter = 
                    DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss");
                return LocalDateTime.parse(timestampStr, altFormatter);
            } catch (DateTimeParseException e2) {
                System.err.println("Failed to parse timestamp: " + timestampStr);
                return null;
            }
        }
    }
    
    /**
     * Converts a LocalDateTime to SQL timestamp string format.
     * 
     * @param dateTime The LocalDateTime object
     * @return Formatted string (e.g., "2026-12-02 11:00:29.022363")
     */
    public static String toSqlTimestamp(LocalDateTime dateTime) {
        if (dateTime == null) {
            return null;
        }
        return dateTime.format(SQL_FORMATTER);
    }
}