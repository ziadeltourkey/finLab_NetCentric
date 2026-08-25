-- Weather Monitoring System - Historical Weather Statuses Analysis
-- Net Centric Computing - Lab 4, Section 4(E)

-- =====================================================================
-- Query 1: Battery status distribution per station
-- Confirms the required 30% (low) / 40% (medium) / 30% (high) split.
-- =====================================================================
SELECT
    station_id,
    battery_status,
    COUNT(*) AS reading_count,
    ROUND(
        100.0 * COUNT(*) / SUM(COUNT(*)) OVER (PARTITION BY station_id),
        2
    ) AS percentage
FROM weather_readings
GROUP BY station_id, battery_status
ORDER BY station_id, battery_status;


-- =====================================================================
-- Query 2: Dropped messages per station
-- Compares the expected message count (based on the highest sequence_number
-- seen, since s_no increments even for dropped messages) against the
-- number of messages actually received and stored.
-- =====================================================================
SELECT
    station_id,
    MAX(sequence_number)                                   AS expected_messages,
    COUNT(*)                                                AS received_messages,
    MAX(sequence_number) - COUNT(*)                         AS dropped_messages,
    ROUND(
        100.0 * (MAX(sequence_number) - COUNT(*)) / MAX(sequence_number),
        2
    ) AS drop_rate_percent
FROM weather_readings
GROUP BY station_id
ORDER BY station_id;
