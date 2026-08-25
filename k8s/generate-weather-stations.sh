#!/bin/bash
mkdir -p k8s/weather-stations
for i in $(seq 1 10); do
cat > k8s/weather-stations/weather-station-$i.yaml <<INNEREOF
apiVersion: apps/v1
kind: Deployment
metadata:
  name: weather-station-$i
spec:
  replicas: 1
  selector:
    matchLabels: {app: weather-station-$i}
  template:
    metadata:
      labels: {app: weather-station-$i}
    spec:
      containers:
        - name: weather-station
          image: weather-station:latest
          imagePullPolicy: IfNotPresent
          env:
            - {name: STATION_ID, value: "$i"}
            - {name: KAFKA_BOOTSTRAP, value: "kafka:9092"}
            - {name: KAFKA_TOPIC, value: "weather-readings"}
            - {name: EMIT_INTERVAL_MS, value: "1000"}
INNEREOF
done
echo "Generated 10 weather-station manifests in k8s/weather-stations/"
