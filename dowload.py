import shutil
from pathlib import Path

import kagglehub

data_dir = Path(__file__).resolve().parent / "data"
data_dir.mkdir(exist_ok=True)

cache = Path(kagglehub.dataset_download("ealaxi/paysim1"))
source = next(cache.rglob("*.csv"))
destination = data_dir / "paysim.csv"
shutil.copy2(source, destination)

print("Fichier installé :", destination)