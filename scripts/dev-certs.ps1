param([string]$Directory = (Join-Path (Split-Path -Parent $PSScriptRoot) '.local-certs'))
$ErrorActionPreference = 'Stop'
$openssl = (Get-Command openssl -ErrorAction SilentlyContinue).Source
if (-not $openssl) { $openssl = 'C:/Program Files/Git/usr/bin/openssl.exe' }
if (-not (Test-Path -LiteralPath $openssl)) { throw 'Instala OpenSSL o Git for Windows.' }
New-Item -ItemType Directory -Force -Path $Directory | Out-Null
if (Test-Path -LiteralPath (Join-Path $Directory 'ca.key')) { throw 'Ya hay certificados. Usa otro directorio para generar una CA nueva.' }
Push-Location -LiteralPath $Directory
try {
    # Windows PowerShell exposes native diagnostic stderr as ErrorRecords.
    $ErrorActionPreference = 'Continue'
    @('[req]','distinguished_name=dn','prompt=no','[dn]','CN=Notificaciones local') | Set-Content -Encoding ascii -LiteralPath 'request.cnf'
    & $openssl req -config request.cnf -x509 -newkey rsa:2048 -nodes -keyout ca.key -out ca.crt -days 7 -subj '/CN=Notificaciones local development CA' -addext 'basicConstraints=critical,CA:TRUE' -addext 'keyUsage=critical,keyCertSign,cRLSign' 2>openssl.log
    if ($LASTEXITCODE -ne 0) { throw 'CA generation failed' }
    foreach ($name in @('server','bff','other')) {
        $san = if ($name -eq 'server') { 'DNS:localhost,DNS:ms-notificaciones,IP:127.0.0.1' } elseif ($name -eq 'bff') { 'URI:spiffe://billetera/bff-graphql' } else { 'URI:spiffe://billetera/otro-servicio' }
        $usage = if ($name -eq 'server') { 'serverAuth' } else { 'clientAuth' }
        @('basicConstraints=critical,CA:FALSE','keyUsage=critical,digitalSignature,keyEncipherment',"extendedKeyUsage=$usage","subjectAltName=$san") | Set-Content -Encoding ascii -LiteralPath "$name.ext"
        & $openssl req -config request.cnf -new -newkey rsa:2048 -nodes -keyout "$name.key" -out "$name.csr" -subj "/CN=$name" 2>>openssl.log
        if ($LASTEXITCODE -ne 0) { throw 'Key generation failed' }
        & $openssl x509 -req -in "$name.csr" -CA ca.crt -CAkey ca.key -CAcreateserial -out "$name.crt" -days 7 -extfile "$name.ext" 2>>openssl.log
        if ($LASTEXITCODE -ne 0) { throw 'Certificate signing failed' }
    }
    Write-Output 'Certificados locales generados; vigencia 7 dias. No compartir claves.'
} finally { Pop-Location }
