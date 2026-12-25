"""SQL of the monthly activity and of the v2 rule, for any set of tables."""


def client_month_sql(transactions, comptes):
    """Activity per client and month with at least one transaction."""
    return f"""
WITH tx_client AS (
  SELECT c.client_id, t.date, t.montant_mad
  FROM {transactions} t
  JOIN {comptes} c USING (compte_id)
)
SELECT client_id,
       date_trunc('month', date) AS mois,
       COUNT(*)                  AS nb_tx,
       SUM(montant_mad)          AS total_mad,
       MAX(date)                 AS derniere_tx
FROM tx_client
GROUP BY client_id, date_trunc('month', date)
"""


def client_month_full_sql(client_month, clients, scoring_date):
    """One row per client and month, 0 when there is no activity."""
    return f"""
WITH mois AS (
  SELECT explode(sequence(add_months(DATE'{scoring_date}', -9),
                          add_months(DATE'{scoring_date}', 2),
                          INTERVAL 1 MONTH)) AS mois
),
grille AS (
  SELECT c.client_id, m.mois
  FROM {clients} c
  CROSS JOIN mois m
)
SELECT g.client_id, g.mois,
       COALESCE(a.nb_tx, 0)    AS nb_tx,
       COALESCE(a.total_mad, 0) AS total_mad,
       a.derniere_tx
FROM grille g
LEFT JOIN {client_month} a
  ON a.client_id = g.client_id AND CAST(a.mois AS DATE) = g.mois
"""


def risk_v2_sql(client_month_full, scoring_date):
    """v2 rule: last month compared with the average of months -6 to -4."""
    return f"""
WITH f AS (
  SELECT client_id,
         AVG(CASE WHEN mois BETWEEN add_months(DATE'{scoring_date}', -6)
                                AND add_months(DATE'{scoring_date}', -4) THEN nb_tx END) AS base,
         MAX(CASE WHEN mois = add_months(DATE'{scoring_date}', -1) THEN nb_tx END)       AS dernier_mois
  FROM {client_month_full}
  GROUP BY client_id
),
g AS (
  SELECT *, (dernier_mois - base) / NULLIF(base, 0) AS var_1m FROM f
)
SELECT *,
       CASE WHEN base >= 3 AND var_1m <= -0.5 THEN 'eleve'
            WHEN base >= 3 AND var_1m <= -0.3 THEN 'moyen'
            ELSE 'faible' END AS niveau
FROM g
"""
