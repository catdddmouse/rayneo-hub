<#
.SYNOPSIS
  RTX 4090 Windows PC one-click local LLM triage server setup (Ollama, LAN-only).
.DESCRIPTION
  1. Checks NVIDIA GPU & Ollama installation
  2. Sets OLLAMA_HOST=0.0.0.0:11434 and opens Windows Firewall ONLY for private LAN subnet
  3. Pulls qwen3:14b (fast WeChat triage/drafting) and qwen2.5vl:7b (WeChat screenshot OCR)
  4. Prints the exact LAN_LLM_API_BASE URL to paste into Mac ~/.config/rayneo-hub/env
#>
$ErrorActionPreference = "Stop"

Write-Host "=== 1. Checking RTX 4090 GPU ===" -ForegroundColor Cyan
nvidia-smi --query-gpu=name,memory.total,memory.free --format=csv,noheader

Write-Host "`n=== 2. Checking Ollama ===" -ForegroundColor Cyan
$ollamaCmd = Get-Command ollama -ErrorAction SilentlyContinue
if (-not $ollamaCmd) {
    Write-Host "Ollama not found. Installing via winget..." -ForegroundColor Yellow
    winget install --id Ollama.Ollama -e --accept-package-agreements --accept-source-agreements
    $env:Path = [System.Environment]::GetEnvironmentVariable("Path", "Machine") + ";" + [System.Environment]::GetEnvironmentVariable("Path", "User")
}

Write-Host "`n=== 3. Configuring LAN-only bind (OLLAMA_HOST=0.0.0.0:11434) ===" -ForegroundColor Cyan
[System.Environment]::SetEnvironmentVariable("OLLAMA_HOST", "0.0.0.0:11434", "User")
$env:OLLAMA_HOST = "0.0.0.0:11434"

# Restrict inbound 11434 to Private LAN subnet only (requires elevated PowerShell if creating rule)
$ruleName = "Ollama-LAN-RayNeoHub"
try {
    if (-not (Get-NetFirewallRule -DisplayName $ruleName -ErrorAction SilentlyContinue)) {
        New-NetFirewallRule -DisplayName $ruleName `
            -Direction Inbound -Protocol TCP -LocalPort 11434 `
            -Profile Private -RemoteAddress LocalSubnet -Action Allow | Out-Null
        Write-Host "Firewall rule '$ruleName' created (Private LocalSubnet only)." -ForegroundColor Green
    } else {
        Write-Host "Firewall rule '$ruleName' already exists." -ForegroundColor Green
    }
} catch {
    Write-Warning "Could not add firewall rule (run PowerShell as Administrator to allow Mac LAN access to TCP 11434)."
}

Write-Host "`n=== 4. Restarting Ollama & Pulling Models ===" -ForegroundColor Cyan
Get-Process ollama -ErrorAction SilentlyContinue | Stop-Process -Force -ErrorAction SilentlyContinue
Start-Sleep -Seconds 2
Start-Process "ollama" -ArgumentList "serve" -WindowStyle Hidden
Start-Sleep -Seconds 3

ollama pull qwen3:14b
ollama pull qwen2.5vl:7b

Write-Host "`n=== 5. Ready! Copy this into Mac ~/.config/rayneo-hub/env ===" -ForegroundColor Green
$lanIp = (Get-NetIPAddress -AddressFamily IPv4 | Where-Object {
    $_.InterfaceAlias -notlike "*Loopback*" -and $_.IPAddress -notlike "169.254.*" -and $_.PrefixOrigin -ne "WellKnown"
} | Select-Object -First 1 -ExpandProperty IPAddress)
Write-Host "LAN_LLM_API_BASE=http://${lanIp}:11434/v1"
Write-Host "LAN_LLM_MODEL=qwen3:14b"
Write-Host "`nVerify from Mac with:"
Write-Host "  curl http://${lanIp}:11434/v1/models"
