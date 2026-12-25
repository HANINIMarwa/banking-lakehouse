# Databricks notebook source
# MAGIC %md
# MAGIC # Data quality tests
# MAGIC 12 assertions on the Silver and Gold layers. Every line must print OK.
# MAGIC Row counts are hard-coded for the synthetic dataset as generated for this project.

# COMMAND ----------

results = []

def test(nom, condition):
    results.append((nom, bool(condition)))
    print(("OK   " if condition else "FAIL ") + nom)

T = "workspace.default."
silver  = spark.table(T + "silver_transactions")
rejects = spark.table(T + "silver_rejects")
comptes = spark.table(T + "silver_comptes")
risk_v2 = spark.table(T + "gold_risk_v2")

# --- Gold ---
test("1. grille client x mois = 60 000 lignes",
     spark.table(T + "gold_client_month_full").count() == 60000)
test("2. gold_risk_v2 : 5 000 clients", risk_v2.count() == 5000)
test("3. gold_risk_v2 : client_id unique",
     risk_v2.select("client_id").distinct().count() == 5000)
niveaux = {r.niveau for r in risk_v2.select("niveau").distinct().collect()}
test("4. niveaux de risque valides", niveaux <= {"eleve", "moyen", "faible"})

# --- Conservation des lignes ---
test("5. silver + rejets = 533 200 (535 866 bronze - 2 666 doublons)",
     silver.count() + rejects.count() == 533200)

# --- Referentiel ---
test("6. silver_clients = 5 000", spark.table(T + "silver_clients").count() == 5000)
test("7. silver_comptes = 7 521", comptes.count() == 7521)

# --- Integrite Silver ---
test("8. tx_id unique dans silver_transactions",
     silver.select("tx_id").distinct().count() == silver.count())
test("9. 0 transaction orpheline dans Silver",
     silver.join(comptes, "compte_id", "left_anti").count() == 0)
test("10. montants finis > 0 et dates renseignees dans Silver",
     silver.filter("montant_mad IS NULL OR isnan(montant_mad) OR montant_mad <= 0 OR date IS NULL")
           .count() == 0)

# --- Rejets ---
motifs = {r.motif for r in rejects.select("motif").distinct().collect()}
# Defects planted by the generator must be found; the other reasons are allowed.
motifs_generes = {"montant_nul", "compte_inconnu"}
motifs_valides = motifs_generes | {"montant_manquant", "montant_invalide", "date_invalide"}
test("11. motifs de rejet valides", motifs_generes <= motifs <= motifs_valides)
test("12. aucune transaction a la fois dans Silver et dans les rejets",
     silver.select("tx_id").intersect(rejects.select("tx_id")).count() == 0)

# --- Resume ---
ok = sum(1 for _, c in results if c)
print(f"\n{ok}/{len(results)} tests passes")
assert ok == len(results), "Au moins un test a echoue"

# COMMAND ----------

T = "workspace.default."
sv    = spark.table(T + "silver_virements")
svr   = spark.table(T + "silver_virements_rejects")
edges = spark.table(T + "gold_transfer_edges")
comm  = spark.table(T + "gold_client_community")

res2 = []
def test2(nom, cond):
    res2.append(bool(cond))
    print(("OK   " if cond else "FAIL ") + nom)

attendu = (spark.table(T + "bronze_contreparties")
           .join(spark.table(T + "silver_transactions"), "tx_id").count())

test2("13. virements valides + auto-virements = contreparties presentes dans Silver",
      sv.count() + svr.count() == attendu)
test2("14. aucun auto-virement dans silver_virements",
      sv.filter("client_from = client_to").count() == 0)
test2("15. somme des aretes = virements valides",
      edges.agg({"nb_virements": "sum"}).collect()[0][0] == sv.count())
test2("16. gold_client_community : 1 ligne par client (5 000)",
      comm.count() == 5000 and comm.select("client_id").distinct().count() == 5000)

print(f"\n{sum(res2)}/{len(res2)} tests graphe passes")
assert all(res2), "Au moins un test graphe a echoue"
