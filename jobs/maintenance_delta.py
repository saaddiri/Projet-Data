"""Maintenance du lakehouse : OPTIMIZE + VACUUM (rétention 7 jours) sur toutes les tables Delta."""
import os

from delta.tables import DeltaTable

from common.config import LAKEHOUSE
from common.spark import get_spark

spark = get_spark("observatoire-maintenance")
for couche in ("bronze", "silver", "gold", "monitoring"):
    racine = f"{LAKEHOUSE}/{couche}"
    if not os.path.isdir(racine):
        continue
    for nom in sorted(os.listdir(racine)):
        chemin = f"{racine}/{nom}"
        if not DeltaTable.isDeltaTable(spark, chemin):
            continue
        t = DeltaTable.forPath(spark, chemin)
        r = t.optimize().executeCompaction().select("metrics.numFilesAdded", "metrics.numFilesRemoved").first()
        t.vacuum(168)
        print(f"{couche}/{nom:28} fichiers compactés : -{r.numFilesRemoved} / +{r.numFilesAdded}", flush=True)
        # libérer les journaux Delta et le cache entre deux tables : sans cela la mémoire du driver
        # grossit table après table et le conteneur Airflow finit par être tué (OOM)
        spark.catalog.clearCache()
        spark._jvm.org.apache.spark.sql.delta.DeltaLog.clearCache()
        spark._jvm.System.gc()
spark.stop()
