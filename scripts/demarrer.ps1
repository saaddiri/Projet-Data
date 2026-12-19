<#
  Lance, change de mode ou arrête la plateforme.

    demarrer.ps1             écrans principaux : NiFi, Kafka, Spark, Airflow, MLflow, Superset, Grafana
    demarrer.ps1 -Catalogue  catalogue de données : OpenMetadata et Airflow (les autres écrans sont mis en pause)
    demarrer.ps1 -Arreter    arrête tout, sans supprimer de données
    -SansNavigateur          n'ouvre pas les onglets

  Les deux modes existent parce que 8 Go de mémoire ne suffisent pas pour tous les services à la fois.
#>
param([switch]$Catalogue, [switch]$Arreter, [switch]$SansNavigateur)

Set-Location (Split-Path $PSScriptRoot -Parent)
$tous = 'ingestion', 'streaming', 'batch', 'ml', 'viz', 'governance' | ForEach-Object { '--profile', $_ }
$debut = Get-Date

# 1. Docker Desktop
docker info --format '{{.ServerVersion}}' 2>$null | Out-Null
if ($LASTEXITCODE -ne 0) {
    if ($Arreter) { Write-Host 'Docker est déjà arrêté.'; exit 0 }
    Write-Host 'Démarrage de Docker Desktop...'
    Start-Process "$env:ProgramFiles\Docker\Docker\Docker Desktop.exe"
    $essais = 0
    do {
        Start-Sleep 5; $essais++
        docker info --format '{{.ServerVersion}}' 2>$null | Out-Null
    } until ($LASTEXITCODE -eq 0 -or $essais -ge 48)
    if ($LASTEXITCODE -ne 0) { Write-Host 'Docker ne répond pas. Ouvrez Docker Desktop, puis relancez.' -ForegroundColor Red; exit 1 }
}

if ($Arreter) {
    docker compose @tous stop
    Write-Host 'Tout est arrêté. Les données sont conservées.' -ForegroundColor Green
    exit 0
}
if (-not (Test-Path .env)) {
    Write-Host 'Fichier .env absent : copiez .env.example vers .env et choisissez les mots de passe.' -ForegroundColor Red
    exit 1
}

# 2. Services du mode choisi
if ($Catalogue) {
    docker compose @tous stop spark-streaming superset nifi mlflow grafana
    docker compose up -d --no-deps postgres airflow
    docker compose --profile governance up -d
    $ecrans = [ordered]@{
        'Airflow'      = 'http://localhost:8080/health', 'http://localhost:8080/dags/observatoire_chaine_batch/grid'
        'OpenMetadata' = 'http://localhost:8585/api/v1/system/version', 'http://localhost:8585'
    }
} else {
    docker compose --profile governance stop openmetadata elasticsearch
    docker compose --profile ingestion --profile streaming --profile batch --profile ml --profile viz up -d
    $ecrans = [ordered]@{
        'NiFi'     = 'http://localhost:8091/nifi/', 'http://localhost:8091/nifi/'
        'Spark'    = 'http://localhost:4040/api/v1/applications', 'http://localhost:4040/StreamingQuery/'
        'Grafana'  = 'http://localhost:3000/api/health', 'http://localhost:3000/d/observatoire-temps-reel/'
        'Superset' = 'http://localhost:8088/health', 'http://localhost:8088/superset/dashboard/observatoire-carburants/'
        'MLflow'   = 'http://localhost:5000/health', 'http://localhost:5000'
        'Airflow'  = 'http://localhost:8080/health', 'http://localhost:8080/dags/observatoire_chaine_batch/grid'
    }
}

# 3. Attente des écrans, puis ouverture des onglets
Write-Host "`nAttente des écrans (3 à 10 minutes selon le mode)..."
$prets = @{}
$limite = (Get-Date).AddMinutes(12)
while ($prets.Count -lt $ecrans.Count -and (Get-Date) -lt $limite) {
    foreach ($nom in $ecrans.Keys) {
        if ($prets[$nom]) { continue }
        try {
            Invoke-WebRequest $ecrans[$nom][0] -UseBasicParsing -TimeoutSec 5 | Out-Null
            $prets[$nom] = $true
            Write-Host ("  {0,-13} prêt   {1}" -f $nom, $ecrans[$nom][1]) -ForegroundColor Green
        } catch { }
    }
    if ($prets.Count -lt $ecrans.Count) { Start-Sleep 5 }
}
$manquants = @($ecrans.Keys | Where-Object { -not $prets[$_] })
if (-not $SansNavigateur) { foreach ($nom in $ecrans.Keys) { if ($prets[$nom]) { Start-Process $ecrans[$nom][1] } } }
Write-Host ("`nDurée : {0:mm} min {0:ss} s. Identifiants : fichier .env" -f ((Get-Date) - $debut))
if ($manquants) { Write-Host "Pas encore prêts : $($manquants -join ', '). Relancez dans quelques minutes." -ForegroundColor Yellow; exit 1 }
