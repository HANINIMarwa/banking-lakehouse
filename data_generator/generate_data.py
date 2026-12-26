# Databricks notebook source
# MAGIC %md
# MAGIC # Générateur de données bancaires synthétiques
# MAGIC
# MAGIC Crée 5 000 clients, leurs comptes et un an de transactions (2025), injecte des défauts (formats de date, montants nuls, comptes inconnus, doublons) et écrit les CSV dans le Volume `workspace.default.raw`. `_hidden_droppers.csv` sert uniquement à l'évaluation : le pipeline ne le lit jamais.

# COMMAND ----------

import os
import numpy as np, pandas as pd

# 42 = the dataset of the project. Another seed is written apart, in raw/seed_<seed>/
dbutils.widgets.text("seed", "42")
seed = int(dbutils.widgets.get("seed"))
rng = np.random.default_rng(seed)
N = 5000

clients = pd.DataFrame({
    "client_id": [f"CL{i:05d}" for i in range(N)],
    "segment": rng.choice(["particulier", "professionnel", "PME"], size=N, p=[0.7, 0.2, 0.1]),
    "ville": rng.choice(["Casablanca", "Rabat", "Fès", "Marrakech", "Tanger"], size=N),
})
clients["decroche"] = rng.random(N) < 0.08
clients.loc[clients.sample(frac=0.01, random_state=1).index, "segment"] = "pme"  # variante d'écriture
clients.head()

# COMMAND ----------

n_comptes = rng.integers(1, 3, size=N)
comptes = pd.DataFrame({"client_id": np.repeat(clients["client_id"].values, n_comptes)})
comptes["compte_id"] = [f"CP{i:06d}" for i in range(len(comptes))]
comptes["type"] = rng.choice(["courant", "epargne"], size=len(comptes), p=[0.7, 0.3])
comptes.head()

# COMMAND ----------

acc = comptes.merge(clients[["client_id", "segment", "decroche"]], on="client_id")
base = np.where(acc["type"] == "courant", 6, 0.5)                       # transactions par mois
seg_mult = acc["segment"].str.lower().map({"particulier": 1, "professionnel": 2, "pme": 3}).values
drop_start = rng.integers(7, 10, size=len(acc))                          # la baisse commence en juil., août ou sept.
d = acc["decroche"].values

parts = []
for m in range(1, 13):
    fall = np.clip(1 - 0.25 * (m - drop_start + 1), 0.1, 1)              # 0.75, 0.5, 0.25, puis 0.1
    mult = np.where(d & (m >= drop_start), fall, 1.0)
    counts = rng.poisson(base * seg_mult * mult)
    parts.append(pd.DataFrame({"compte_id": np.repeat(acc["compte_id"].values, counts), "month": m}))
tx = pd.concat(parts, ignore_index=True)

n = len(tx)
tx["date"] = pd.to_datetime(dict(year=2025, month=tx["month"], day=rng.integers(1, 29, size=n)))
tx["sens"] = rng.choice(["debit", "credit"], size=n, p=[0.75, 0.25])
tx["canal"] = rng.choice(["carte", "GAB", "agence", "mobile"], size=n, p=[0.5, 0.2, 0.1, 0.2])
tx["categorie"] = rng.choice(["achat", "retrait", "virement", "salaire", "frais"], size=n)
tx["montant_mad"] = np.round(rng.lognormal(mean=5, sigma=1, size=n), 2)

tx = tx.sort_values(["compte_id", "date"]).reset_index(drop=True)
tx["tx_id"] = [f"T{i:07d}" for i in range(len(tx))]
signed = pd.Series(np.where(tx["sens"] == "credit", tx["montant_mad"], -tx["montant_mad"]))
tx["solde_apres"] = np.round(5000 + signed.groupby(tx["compte_id"]).cumsum(), 2)
print(len(tx)); tx.head()

# COMMAND ----------

raw = tx[["tx_id", "compte_id", "date", "sens", "canal", "montant_mad", "solde_apres", "categorie"]].copy()
raw["date"] = raw["date"].dt.strftime("%Y-%m-%d")

i = raw.sample(frac=0.01, random_state=1).index
raw.loc[i, "date"] = pd.to_datetime(raw.loc[i, "date"]).dt.strftime("%d/%m/%Y")   # autre format de date
raw.loc[raw.sample(frac=0.003, random_state=2).index, "montant_mad"] = 0            # montants nuls
raw.loc[raw.sample(frac=0.002, random_state=3).index, "compte_id"] = "CP999999"     # compte inexistant
raw = pd.concat([raw, raw.sample(frac=0.005, random_state=4)], ignore_index=True)   # doublons

# COMMAND ----------

spark.sql("CREATE VOLUME IF NOT EXISTS workspace.default.raw")
path = "/Volumes/workspace/default/raw/"
if seed != 42:
    path += f"seed_{seed}/"
    os.makedirs(path, exist_ok=True)
clients.drop(columns="decroche").to_csv(path + "clients.csv", index=False)
comptes.to_csv(path + "comptes.csv", index=False)
raw.to_csv(path + "transactions.csv", index=False)
clients[clients["decroche"]][["client_id"]].to_csv(path + "_hidden_droppers.csv", index=False)
