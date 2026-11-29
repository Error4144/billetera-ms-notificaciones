param(
    [Parameter(Mandatory=$true)][string]$UserId,
    [string]$ComposeFile = ''
)
$ErrorActionPreference = 'Stop'
if ($UserId -notmatch '^[a-fA-F0-9]{8}-[a-fA-F0-9]{4}-[a-fA-F0-9]{4}-[a-fA-F0-9]{4}-[a-fA-F0-9]{12}$') { throw 'UserId debe ser el UUID de una cuenta de prueba creada en Usuarios.' }
$repo = Split-Path -Parent $PSScriptRoot
if (-not $ComposeFile) { $ComposeFile = Join-Path (Split-Path -Parent $repo) 'billetera-ms-usuarios/compose.dev.yaml' }
$compose = (Resolve-Path -LiteralPath $ComposeFile).Path
$directory = Join-Path $repo ('target/example-imports/' + [Guid]::NewGuid().ToString('N'))
New-Item -ItemType Directory -Force -Path $directory | Out-Null
foreach ($file in @('presupuesto-observado.json','compromiso-observado.json')) {
    $data = Get-Content -Raw -Encoding UTF8 -LiteralPath (Join-Path $repo "contracts/events/examples/$file") | ConvertFrom-Json
    $data.usuarioId = $UserId.ToLowerInvariant()
    # Stable fictional resource IDs make re-importing idempotent per account.
    $json = $data | ConvertTo-Json -Depth 10
    [IO.File]::WriteAllText((Join-Path $directory $file),$json,(New-Object Text.UTF8Encoding($false)))
    & docker --context desktop-linux compose -f $compose run --rm --no-deps --volume "${directory}:/examples:ro" ms-notificaciones "--examples.file=/examples/$file" '--examples.now=2026-11-28T15:01:00Z'
    if ($LASTEXITCODE -ne 0) { throw 'No se pudieron cargar los ejemplos.' }
}
Write-Output 'Ejemplos historicos cargados para esa cuenta de prueba. No se publicaron eventos Kafka.'
