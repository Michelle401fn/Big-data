-- =============================================================================================================
-- TelecomBDA - Sprint 2 : requêtes d'analyse HiveQL sur les tables produites par les jobs Spark
--   telecom.cdr_raw (CDR valides) | cdr_daily_kpi | cdr_hourly_volume | cell_performance
--   top_clients | churn_predictions
--
-- Paramètres (variables beeline, voir queries/run_sprint2.sh) :
--   ${hivevar:jour}        un jour d'analyse                      ex : 2026-11-20
--   ${hivevar:debut}       premier jour d'une période             ex : 2026-11-01
--   ${hivevar:fin}         dernier jour d'une période             ex : 2026-11-21
--   ${hivevar:semaine}     lundi de la semaine (top clients)      ex : 2026-11-16
--   ${hivevar:date_score}  jour de scoring churn                  ex : 2026-11-22
--
-- Toutes les requêtes filtrent sur la COLONNE DE PARTITION (kpi_date, week_start, score_date) : Hive ne lit que
-- les dossiers demandés. Les taux sont recalculés à partir des compteurs (jamais de moyenne de pourcentages).
-- =============================================================================================================
USE telecom;

-- Q1 -- Volume d'appels par heure sur un jour (toutes zones) : repérer les heures de pointe ----------------
SELECT heure, SUM(nb_appels) AS nb_appels
FROM cdr_hourly_volume
WHERE kpi_date = '${hivevar:jour}'
GROUP BY heure
ORDER BY heure;

-- Q2 -- Volume par zone et par type d'appel sur un jour ------------------------------------------------------
SELECT zone, call_type, SUM(nb_appels) AS nb_appels
FROM cdr_hourly_volume
WHERE kpi_date = '${hivevar:jour}'
GROUP BY zone, call_type
ORDER BY zone, call_type;

-- Q3 -- Heure de pointe de chaque zone (fonction de fenêtre) ------------------------------------------------
SELECT zone, heure AS heure_pointe, nb_appels
FROM (
  SELECT zone, heure, nb_appels,
         ROW_NUMBER() OVER (PARTITION BY zone ORDER BY nb_appels DESC, heure) AS rn
  FROM (
    SELECT zone, heure, SUM(nb_appels) AS nb_appels
    FROM cdr_hourly_volume
    WHERE kpi_date = '${hivevar:jour}'
    GROUP BY zone, heure
  ) par_heure
) classe
WHERE rn = 1
ORDER BY zone;

-- Q4 -- KPIs réseau par zone sur une période (taux pondérés par les volumes) ---------------------------------
SELECT zone, ville,
       SUM(nb_appels)                                                   AS nb_appels,
       ROUND(SUM(nb_failed)  * 100.0 / SUM(nb_appels), 2)               AS taux_echec_pct,
       ROUND(SUM(nb_dropped) * 100.0 / (SUM(nb_success) + SUM(nb_dropped)), 2) AS taux_coupure_pct,
       ROUND(SUM(data_total_mb), 1)                                     AS data_total_mb
FROM cdr_daily_kpi
WHERE kpi_date BETWEEN '${hivevar:debut}' AND '${hivevar:fin}'
GROUP BY zone, ville
ORDER BY taux_echec_pct DESC;

-- Q5 -- Évolution quotidienne du réseau (tous clients confondus) ---------------------------------------------
SELECT kpi_date,
       SUM(nb_appels)                                                   AS nb_appels,
       ROUND(SUM(nb_failed)  * 100.0 / SUM(nb_appels), 2)               AS taux_echec_pct,
       ROUND(SUM(nb_dropped) * 100.0 / (SUM(nb_success) + SUM(nb_dropped)), 2) AS taux_coupure_pct
FROM cdr_daily_kpi
WHERE kpi_date BETWEEN '${hivevar:debut}' AND '${hivevar:fin}'
GROUP BY kpi_date
ORDER BY kpi_date;

-- Q6 -- Top 10 clients VOICE et DATA d'une semaine -------------------------------------------------------------
SELECT type_usage, rang, caller_msisdn, valeur, unite, nb_appels, nb_jours_actifs
FROM top_clients
WHERE week_start = '${hivevar:semaine}' AND rang <= 10
ORDER BY type_usage, rang;

-- Q7 -- Clients présents dans le top DATA de plusieurs semaines (clients "fidèlement" gros consommateurs) ----
SELECT caller_msisdn, COUNT(*) AS nb_semaines_dans_le_top, ROUND(AVG(valeur), 1) AS data_moy_mo
FROM top_clients
WHERE type_usage = 'DATA'
GROUP BY caller_msisdn
HAVING COUNT(*) >= 2
ORDER BY nb_semaines_dans_le_top DESC, data_moy_mo DESC
LIMIT 20;

-- Q8 -- Cellules en ANOMALIE sur un jour (les plus touchées d'abord) -------------------------------------------
SELECT cell_id, zone, nb_appels, taux_echec_pct, pic_appels_minute, minutes_surcharge
FROM cell_performance
WHERE kpi_date = '${hivevar:jour}' AND statut = 'ANOMALIE'
ORDER BY minutes_surcharge DESC, taux_echec_pct DESC, cell_id
LIMIT 20;

-- Q9 -- Nombre de cellules en anomalie par zone et par jour (sur une période) ---------------------------------
SELECT kpi_date, zone, COUNT(*) AS nb_cellules_anomalie
FROM cell_performance
WHERE kpi_date BETWEEN '${hivevar:debut}' AND '${hivevar:fin}' AND statut = 'ANOMALIE'
GROUP BY kpi_date, zone
ORDER BY kpi_date DESC, nb_cellules_anomalie DESC, zone;

-- Q10 - Cellules les plus souvent en anomalie sur la période (problèmes récurrents) -------------------------
SELECT cell_id, zone, COUNT(*) AS jours_en_anomalie, ROUND(AVG(taux_echec_pct), 2) AS taux_echec_moy_pct
FROM cell_performance
WHERE kpi_date BETWEEN '${hivevar:debut}' AND '${hivevar:fin}' AND statut = 'ANOMALIE'
GROUP BY cell_id, zone
ORDER BY jours_en_anomalie DESC, taux_echec_moy_pct DESC, cell_id
LIMIT 15;

-- Q11 - Répartition du risque de churn à une date de scoring --------------------------------------------------
SELECT risk_level,
       COUNT(*)                                                         AS nb_clients,
       ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 1)               AS part_pct,
       ROUND(AVG(churn_probability), 3)                                 AS proba_moy
FROM churn_predictions
WHERE score_date = '${hivevar:date_score}'
GROUP BY risk_level
ORDER BY proba_moy DESC;

-- Q12 - Les 20 clients les plus à risque ---------------------------------------------------------------------------
SELECT caller_msisdn, churn_probability, risk_level, nb_appels, jours_depuis_dernier_appel,
       ratio_activite_recente, model_version
FROM churn_predictions
WHERE score_date = '${hivevar:date_score}'
ORDER BY churn_probability DESC, caller_msisdn
LIMIT 20;

-- Q13 - Gros consommateurs à risque élevé (croisement top_clients x churn_predictions) -------------------------
SELECT t.type_usage, t.rang, t.caller_msisdn, t.valeur, t.unite, c.churn_probability, c.risk_level
FROM top_clients t
JOIN churn_predictions c ON c.caller_msisdn = t.caller_msisdn
WHERE t.week_start = '${hivevar:semaine}'
  AND c.score_date = '${hivevar:date_score}'
  AND c.risk_level = 'ELEVE'
ORDER BY t.type_usage, t.rang;

-- Q14 - Évolution du risque de churn entre les dates de scoring disponibles --------------------------------------
SELECT score_date, risk_level, COUNT(*) AS nb_clients
FROM churn_predictions
GROUP BY score_date, risk_level
ORDER BY score_date, risk_level;
