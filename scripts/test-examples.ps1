$ErrorActionPreference = 'Stop'
$repo = Split-Path -Parent $PSScriptRoot
$output = Join-Path $repo 'target/contract-examples'
New-Item -ItemType Directory -Force -Path $output | Out-Null
$domain = Join-Path $repo 'src/main/java/local/billetera/notificaciones/domain/AlertEvaluator.java'
$examples = Join-Path $repo 'src/test/java/local/billetera/notificaciones/domain/AlertEvaluatorExamples.java'
& javac --release 17 -Xlint:all -Werror -d $output $domain $examples
if ($LASTEXITCODE -ne 0) { throw 'Compilation failed' }
& java -cp $output local.billetera.notificaciones.domain.AlertEvaluatorExamples
if ($LASTEXITCODE -ne 0) { throw 'Example scenarios failed' }
