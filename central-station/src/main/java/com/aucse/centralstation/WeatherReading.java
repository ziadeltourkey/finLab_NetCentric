package com.aucse.centralstation;

public class WeatherReading {
    private final long stationId;
    private final long sequenceNumber;
    private final String batteryStatus;
    private final long timestamp;
    private final int humidity;
    private final int temperature;
    private final int windSpeed;

    public WeatherReading(long stationId, long sequenceNumber, String batteryStatus,
                           long timestamp, int humidity, int temperature, int windSpeed) {
        this.stationId = stationId;
        this.sequenceNumber = sequenceNumber;
        this.batteryStatus = batteryStatus;
        this.timestamp = timestamp;
        this.humidity = humidity;
        this.temperature = temperature;
        this.windSpeed = windSpeed;
    }

    public long getStationId() { return stationId; }
    public long getSequenceNumber() { return sequenceNumber; }
    public String getBatteryStatus() { return batteryStatus; }
    public long getTimestamp() { return timestamp; }
    public int getHumidity() { return humidity; }
    public int getTemperature() { return temperature; }
    public int getWindSpeed() { return windSpeed; }
}
