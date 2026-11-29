param([string]$MavenRepository = '')
$ErrorActionPreference = 'Stop'
$repo = Split-Path -Parent $PSScriptRoot
$variables = @('TEST_POSTGRES_URL','TEST_POSTGRES_USER','TEST_POSTGRES_PASSWORD','TEST_CERTS')
$previous = @{}
foreach ($variable in $variables) { $previous[$variable] = [Environment]::GetEnvironmentVariable($variable,'Process') }
Push-Location -LiteralPath $repo
try {
    $env:TEST_POSTGRES_PASSWORD = [Guid]::NewGuid().ToString('N') + [Guid]::NewGuid().ToString('N')
    $env:TEST_POSTGRES_USER = 'notificaciones_test'
    $env:TEST_POSTGRES_URL = 'jdbc:postgresql://127.0.0.1:55433/notificaciones_test'
    $env:TEST_CERTS = Join-Path $repo 'target/test-certs'
    # Each run receives new certificates; keep previous runs isolated rather than overwriting keys.
    $env:TEST_CERTS = Join-Path $env:TEST_CERTS ([Guid]::NewGuid().ToString('N'))
    & (Join-Path $PSScriptRoot 'dev-certs.ps1') -Directory $env:TEST_CERTS
    & docker --context desktop-linux compose -f compose.test.yaml up -d --wait
    if ($LASTEXITCODE -ne 0) { throw 'Test PostgreSQL startup failed' }
    $options = @('--batch-mode','--no-transfer-progress','-Djavax.net.ssl.trustStoreType=Windows-ROOT','-Djavax.net.ssl.trustStore=NONE')
    if ($MavenRepository) { $options += "-Dmaven.repo.local=$MavenRepository" }
    & mvn @options verify
    if ($LASTEXITCODE -ne 0) { throw 'Maven tests failed' }
} finally {
    & docker --context desktop-linux compose -f compose.test.yaml down
    foreach ($variable in $variables) { [Environment]::SetEnvironmentVariable($variable,$previous[$variable],'Process') }
    Pop-Location
}
