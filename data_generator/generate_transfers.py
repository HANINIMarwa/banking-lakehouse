# Databricks notebook source
# MAGIC %md
# MAGIC # Generateur de contreparties pour les virements
# MAGIC Lit clients.csv, comptes.csv et transactions.csv, puis donne une contrepartie aux virements (debits).
# MAGIC 85 % des virements restent dans la communaute du client, 15 % sont aleatoires.
# MAGIC Ecrit contreparties.csv (pipeline) et _hidden_communities.csv (evaluation uniquement).
# MAGIC Graine separee : generate_data.py n'est pas modifie, ses donnees ne changent pas.

# COMMAND ----------

import numpy as np, pandas as pd

rng = np.random.default_rng(2026)          # graine differente de generate_data.py (42)
RAW = "/Volumes/workspace/default/raw/"
K = 10                                      # nombre de communautes plantees
P_INTRA = 0.85                              # part des virements qui restent dans la communaute

clients = pd.read_csv(RAW + "clients.csv", usecols=["client_id"])
comptes = pd.read_csv(RAW + "comptes.csv")
tx = pd.read_csv(RAW + "transactions.csv", usecols=["tx_id", "compte_id", "sens", "categorie"])

# 1) communautes de tailles inegales
poids = np.array([.22, .16, .14, .12, .10, .08, .07, .05, .04, .02])
clients["communaute"] = rng.choice(K, size=len(clients), p=poids)

acc = comptes[["compte_id", "client_id"]].merge(clients, on="client_id")

# 2) virements sortants uniques, sur des comptes connus
virements = (tx[(tx["categorie"] == "virement") & (tx["sens"] == "debit")]
             .drop_duplicates("tx_id")
             .merge(acc, on="compte_id", how="inner"))      # ecarte les comptes inexistants
print("virements sortants :", len(virements))

# 3) contrepartie : dans la communaute (85 %) ou au hasard (15 %)
n = len(virements)
intra = rng.random(n) < P_INTRA
contrepartie = np.empty(n, dtype=object)
comm = virements["communaute"].values

for k in range(K):
    idx = np.where(intra & (comm == k))[0]
    comptes_k = acc.loc[acc["communaute"] == k, "compte_id"].values
    contrepartie[idx] = rng.choice(comptes_k, size=len(idx))

idx = np.where(~intra)[0]
contrepartie[idx] = rng.choice(acc["compte_id"].values, size=len(idx))
virements["compte_contrepartie"] = contrepartie

# COMMAND ----------

# Controles
cli_cp = virements["compte_contrepartie"].map(acc.set_index("compte_id")["client_id"])
comm_cp = virements["compte_contrepartie"].map(acc.set_index("compte_id")["communaute"])
print("part intra-communaute :", round((comm_cp == virements["communaute"]).mean(), 3), "(attendu ~0.87)")
print("auto-virements (meme client) :", int((cli_cp == virements["client_id"]).sum()))
print("tailles des communautes :", clients["communaute"].value_counts().sort_index().tolist())

# Ecriture
virements[["tx_id", "compte_contrepartie"]].to_csv(RAW + "contreparties.csv", index=False)
clients[["client_id", "communaute"]].to_csv(RAW + "_hidden_communities.csv", index=False)
print("ecrit :", len(virements), "contreparties,", len(clients), "clients")
