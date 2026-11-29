param([string]$BuildCaFile = '',[switch]$WithKafka)
$ErrorActionPreference = 'Stop'
$repo = Split-Path -Parent $PSScriptRoot
$variables = @('TEST_POSTGRES_URL','TEST_POSTGRES_USER','TEST_POSTGRES_PASSWORD','TEST_CERTS','TEST_KAFKA_BROKERS','KAFKA_TEST_CONTROL_DIR')
$previous = @{}
foreach ($variable in $variables) { $previous[$variable] = [Environment]::GetEnvironmentVariable($variable,'Process') }
Push-Location -LiteralPath $repo
$compose = @('-f','compose.test.yaml')
$runner = $null
if ($WithKafka) { $compose += @('-f','compose.kafka-test.yaml') }
try {
    $env:TEST_POSTGRES_PASSWORD = [Guid]::NewGuid().ToString('N') + [Guid]::NewGuid().ToString('N')
    $env:TEST_POSTGRES_USER = 'notificaciones_test'
    $env:TEST_POSTGRES_URL = 'jdbc:postgresql://postgres-test:5432/notificaciones_test'
    $certs = Join-Path $repo ('target/test-certs/' + [Guid]::NewGuid().ToString('N'))
    & (Join-Path $PSScriptRoot 'dev-certs.ps1') -Directory $certs
    $buildOptions = @('--target','test','-t','billetera-ms-notificaciones:test')
    if ($BuildCaFile) { $buildOptions += @('--secret',"id=maven_ca,src=$BuildCaFile") }
    & docker --context desktop-linux build @buildOptions .
    if ($LASTEXITCODE -ne 0) { throw 'Docker build failed' }
    & docker --context desktop-linux compose @compose up -d --wait
    if ($LASTEXITCODE -ne 0) { throw 'Test PostgreSQL startup failed' }
    $env:TEST_CERTS = '/certs'
    $reports = Join-Path $repo 'target/docker-reports'
    New-Item -ItemType Directory -Force -Path $reports | Out-Null
    $options = @('--network','billetera-notificaciones-test_default','--env','TEST_POSTGRES_URL','--env','TEST_POSTGRES_USER','--env','TEST_POSTGRES_PASSWORD','--env','TEST_CERTS','--mount',"type=bind,source=$certs,target=/certs,readonly",'--mount',"type=bind,source=$reports,target=/app/target/surefire-reports")
    if (-not $WithKafka) {
        & docker --context desktop-linux run --rm @options billetera-ms-notificaciones:test
        if ($LASTEXITCODE -ne 0) { throw 'Docker tests failed' }
    } else {
        $env:TEST_KAFKA_BROKERS = 'kafka:9092'; $env:KAFKA_TEST_CONTROL_DIR = '/control'
        $control = Join-Path $repo ('target/kafka-control/' + [Guid]::NewGuid().ToString('N'))
        New-Item -ItemType Directory -Force -Path $control | Out-Null
        $runner = & docker --context desktop-linux run -d @options --env TEST_KAFKA_BROKERS --env KAFKA_TEST_CONTROL_DIR --mount "type=bind,source=$control,target=/control" billetera-ms-notificaciones:test
        if ($LASTEXITCODE -ne 0) { throw 'Kafka test runner failed' }
        $stopped = $false; $restarted = $false; $deadline = (Get-Date).AddMinutes(7)
        while ((Get-Date) -lt $deadline) {
            if (-not $stopped -and (Test-Path -LiteralPath (Join-Path $control 'stop-broker'))) {
                & docker --context desktop-linux compose @compose stop kafka
                if ($LASTEXITCODE -ne 0) { throw 'Isolated broker stop failed' }
                [IO.File]::WriteAllText((Join-Path $control 'broker-down'),'ready'); $stopped = $true
            }
            if (-not $restarted -and (Test-Path -LiteralPath (Join-Path $control 'start-broker'))) {
                & docker --context desktop-linux compose @compose up -d --wait kafka
                if ($LASTEXITCODE -ne 0) { throw 'Isolated broker restart failed' }
                [IO.File]::WriteAllText((Join-Path $control 'broker-up'),'ready'); $restarted = $true
            }
            $running = & docker --context desktop-linux inspect --format '{{.State.Running}}' $runner
            if ($running -eq 'false') { break }
            Start-Sleep -Milliseconds 500
        }
        & docker --context desktop-linux logs $runner 2>&1 | Out-File -Encoding utf8 -LiteralPath (Join-Path $control 'tests.log')
        Get-Content -LiteralPath (Join-Path $control 'tests.log') -Tail 40
        $code = & docker --context desktop-linux inspect --format '{{.State.ExitCode}}' $runner
        if ($code -ne '0' -or -not $restarted) { throw 'Kafka tests failed, timed out or skipped broker recovery' }
        Write-Output 'PASS: inbox atomico, offsets, eventos atrasados/duplicados/rechazados y reinicio Kafka.'
    }
} finally {
    if ($runner) { & docker --context desktop-linux rm -f $runner | Out-Null }
    & docker --context desktop-linux compose @compose down --volumes
    foreach ($variable in $variables) { [Environment]::SetEnvironmentVariable($variable,$previous[$variable],'Process') }
    Pop-Location
}
