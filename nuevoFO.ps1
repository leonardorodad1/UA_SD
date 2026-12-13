# Uso: .\nuevoFO.ps1 OP-ID            (con menu)
#      .\nuevoFO.ps1 OP-ID servicios.txt   (lee el fichero solo)

param([Parameter(Mandatory=$true)][string]$Id, [string]$Fichero)
Set-Location $PSScriptRoot
$e=@{}; Get-Content .env | ForEach-Object { if ($_ -match "^(\w+)=(.*)$") { $e[$Matches[1]]=$Matches[2].Trim() } }
$n = $Id.ToLower().Replace("-","")

# IP de este PC para la auditoria 
if ($e.IP_EQUIPO) { $env:IP_EQUIPO = $e.IP_EQUIPO }
else { $env:IP_EQUIPO = @(Find-NetRoute -RemoteIPAddress "8.8.8.8" | Where-Object { $_.IPAddress } | ForEach-Object { $_.IPAddress })[0] }

if ($Fichero) {
  docker compose -f docker-compose.fo.yml run --rm --name $n fo2 $e.IP_KAFKA $e.PUERTO_KAFKA $Id "servicios/$Fichero"
} else {
  docker compose -f docker-compose.fo.yml run --rm --name $n fo2 $e.IP_KAFKA $e.PUERTO_KAFKA $Id
}