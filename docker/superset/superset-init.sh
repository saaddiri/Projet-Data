#!/bin/bash
# Initialisation de Superset puis démarrage du serveur web
set -e
superset db upgrade
superset fab create-admin --username "$SUPERSET_ADMIN_USER" --password "$SUPERSET_ADMIN_PASSWORD" \
  --firstname Admin --lastname Observatoire --email admin@observatoire.local || true
superset init
# Compte métier en lecture seule (rôle Gamma + accès au seul dashboard via DASHBOARD_RBAC)
superset fab create-user --role Gamma --username analyste --firstname Analyste --lastname Metier \
  --email analyste@observatoire.local --password "$SUPERSET_ANALYSTE_PASSWORD" || true
# Création / mise à jour du dashboard métier (si le script est présent et le DWH alimenté)
if [ -f /app/project/build_dashboard.py ]; then
  (sleep 30 && python /app/project/build_dashboard.py || echo "Dashboard non construit (DWH vide ?)") &
fi
exec gunicorn --bind 0.0.0.0:8088 --workers 2 --threads 4 --timeout 120 --limit-request-line 0 \
  --limit-request-field_size 0 "superset.app:create_app()"
