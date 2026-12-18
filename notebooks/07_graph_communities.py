# Databricks notebook source
# MAGIC %md
# MAGIC # 07 - Detection de communautes
# MAGIC Graphe non oriente client-client construit a partir de gold_transfer_edges.
# MAGIC Methodes : composantes connexes, Louvain, propagation d'etiquettes.
# MAGIC Evaluation : ARI et NMI contre les communautes plantees (_hidden_communities.csv, evaluation uniquement).

# COMMAND ----------

# MAGIC %pip install networkx scikit-learn

# COMMAND ----------

import numpy as np, pandas as pd, networkx as nx
from sklearn.metrics import adjusted_rand_score, normalized_mutual_info_score

edges = spark.table("workspace.default.gold_transfer_edges").toPandas()
truth = pd.read_csv("/Volumes/workspace/default/raw/_hidden_communities.csv")

# graphe non oriente : A->B et B->A sont additionnes
a, b = edges["client_from"].values, edges["client_to"].values
edges["u"] = np.where(a < b, a, b)
edges["v"] = np.where(a < b, b, a)
und = edges.groupby(["u", "v"], as_index=False)["nb_virements"].sum()

G = nx.Graph()
G.add_nodes_from(truth["client_id"])            # inclut les clients sans virement
G.add_weighted_edges_from(und[["u", "v", "nb_virements"]].itertuples(index=False, name=None))

print("noeuds :", G.number_of_nodes(), "| aretes :", G.number_of_edges())
print("clients isoles :", sum(1 for _, d in G.degree() if d == 0))

# COMMAND ----------

cc = sorted(nx.connected_components(G), key=len, reverse=True)
print("composantes connexes :", len(cc))
print("plus grande composante :", len(cc[0]), "noeuds")

# COMMAND ----------

ids = truth["client_id"].tolist()
vrai = truth.set_index("client_id").loc[ids, "communaute"].values

def labels(communities):
    m = {n: i for i, c in enumerate(communities) for n in c}
    return np.array([m[n] for n in ids])

louvain = nx.community.louvain_communities(G, weight="weight", seed=42)
lpa     = list(nx.community.asyn_lpa_communities(G, weight="weight", seed=42))

for nom, comms in [("Louvain", louvain), ("Label propagation", lpa)]:
    y = labels(comms)
    print(f"{nom:18s} communautes : {len(comms):3d} | "
          f"ARI : {adjusted_rand_score(vrai, y):.3f} | "
          f"NMI : {normalized_mutual_info_score(vrai, y):.3f}")

# COMMAND ----------

res = pd.DataFrame({"client_id": ids,
                    "communaute_louvain": labels(louvain),
                    "communaute_lpa": labels(lpa)})
spark.createDataFrame(res).write.mode("overwrite").saveAsTable("workspace.default.gold_client_community")
print(spark.table("workspace.default.gold_client_community").count())   # attendu : 5000
