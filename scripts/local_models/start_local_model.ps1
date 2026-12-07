param(
  [Parameter(Mandatory=$true)][string]$LlamaServer,
  [Parameter(Mandatory=$true)][string]$ModelPath,
  [int]$Port = 8080,
  [int]$ContextSize = 16384,
  [int]$GpuLayers = 0
)

$ErrorActionPreference = "Stop"
if (-not (Test-Path -LiteralPath $LlamaServer)) { throw "llama-server not found: $LlamaServer" }
if (-not (Test-Path -LiteralPath $ModelPath)) { throw "Model file not found: $ModelPath" }

& $LlamaServer `
  -m $ModelPath `
  --host 127.0.0.1 `
  --port $Port `
  -c $ContextSize `
  -ngl $GpuLayers `
  --flash-attn auto
