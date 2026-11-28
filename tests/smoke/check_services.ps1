param(
    [string]$ComposeFile = "docker-compose.yml"
)

$ErrorActionPreference = "Stop"
docker compose -f $ComposeFile ps
$checks = @(
    @{ Name = "Spark master"; Url = "http://localhost:8080" },
    @{ Name = "Spark worker"; Url = "http://localhost:8081" },
    @{ Name = "Kafka Connect"; Url = "http://localhost:8083/connectors" },
    @{ Name = "MLflow"; Url = "http://localhost:5000/version" },
    @{ Name = "Airflow"; Url = "http://localhost:8088/health" },
    @{ Name = "Superset"; Url = "http://localhost:8089/health" },
    @{ Name = "MinIO"; Url = "http://localhost:9000/minio/health/live" },
    @{ Name = "Kafka JMX"; Url = "http://localhost:9404/metrics" },
    @{ Name = "Prometheus"; Url = "http://localhost:9090/-/ready" },
    @{ Name = "Grafana"; Url = "http://localhost:3000/api/health" }
)
foreach ($check in $checks) {
    try { Invoke-WebRequest -Uri $check.Url -UseBasicParsing -TimeoutSec 5 | Out-Null; Write-Host "OK $($check.Name)" }
    catch { Write-Warning "NOT CHECKED $($check.Name): $($_.Exception.Message)" }
}
