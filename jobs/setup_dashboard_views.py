"""
setup_dashboard_views : vues Spark SQL lues par les dashboards Superset (Sprint 4).

Les tables du pipeline stockent leurs dates en texte (partitions kpi_date='2026-12-11'...). Superset a besoin de vraies
colonnes DATE / TIMESTAMP pour ses axes temporels et ses filtres : ces vues les ajoutent, joignent les villes, et ne
gardent que le dernier scoring / le dernier entraînement. Ce sont des VUES : elles suivent automatiquement les
nouvelles données, il suffit de les créer une fois (relancer le script ne fait que les remplacer).

Les vues sont enregistrées dans le métastore Hive par Spark : elles sont lues par le Spark Thrift Server (Superset).

Lancement : spark-submit setup_dashboard_views.py
"""
from pyspark.sql import SparkSession

ZONE_REF = "(SELECT DISTINCT zone, ville FROM telecom.cdr_daily_kpi)"

VIEWS = {
    # ------------------------------------------------------------------ Dashboard Réseau
    "v_kpi_jour": """
        SELECT to_date(kpi_date) AS jour, zone, ville, nb_appels, nb_voice, nb_data, nb_sms, nb_success, nb_failed,
               nb_dropped, taux_echec_pct, taux_coupure_pct, duree_moy_voice_sec, data_total_mb, nb_cellules_actives
        FROM telecom.cdr_daily_kpi""",
    "v_volume_horaire": f"""
        SELECT to_date(h.kpi_date) AS jour, h.heure, h.zone, z.ville, h.call_type, h.nb_appels
        FROM telecom.cdr_hourly_volume h LEFT JOIN {ZONE_REF} z ON h.zone = z.zone""",
    "v_cellules": f"""
        SELECT to_date(c.kpi_date) AS jour, c.cell_id, CAST(split(c.cell_id, '_')[2] AS INT) AS cellule_num,
               c.zone, z.ville, c.nb_appels, c.nb_failed, c.nb_dropped, c.taux_echec_pct, c.taux_coupure_pct,
               c.pic_appels_minute, c.minutes_surcharge, c.heure_pointe, c.indice_charge, c.rang_charge, c.statut
        FROM telecom.cell_performance c LEFT JOIN {ZONE_REF} z ON c.zone = z.zone""",
    # ------------------------------------------------------------------ Dashboard Commercial
    "v_top_clients": """
        SELECT to_date(week_start) AS semaine, type_usage, rang, caller_msisdn, ROUND(valeur, 1) AS valeur, unite,
               nb_appels, nb_jours_actifs, week_start = MAX(week_start) OVER () AS derniere_semaine
        FROM telecom.top_clients""",
    "v_clients": """
        SELECT p.caller_msisdn, p.customer_id, p.gender, p.senior_citizen, p.contract, p.internet_service,
               p.payment_method, p.paperless_billing, p.tenure_months,
               CASE WHEN p.tenure_months < 12 THEN '0-11 mois' WHEN p.tenure_months < 24 THEN '12-23 mois'
                    WHEN p.tenure_months < 48 THEN '24-47 mois' ELSE '48+ mois' END AS tranche_anciennete,
               p.monthly_charges, p.total_charges, p.churn_label,
               CASE WHEN p.churn_label = 1 THEN 'Parti' ELSE 'Actif' END AS statut_client,
               z.zone, z.ville
        FROM telecom.client_profile p LEFT JOIN telecom.client_home_zone z ON p.caller_msisdn = z.caller_msisdn""",
    "v_revenus_zone": "SELECT * FROM telecom.revenue_by_zone",
    # ------------------------------------------------------------------ Dashboard Alertes
    "v_alertes": f"""
        SELECT a.alert_id, a.alert_type, a.severity, a.entity_type, a.entity_id, a.zone, z.ville, a.window_start,
               a.window_end, ROUND(a.metric_value, 2) AS metric_value, a.threshold, a.message, a.detected_at, a.latency_sec,
               to_date(a.alert_date) AS jour
        FROM telecom.realtime_alerts a LEFT JOIN {ZONE_REF} z ON a.zone = z.zone""",
    "v_incidents": f"""
        SELECT i.incident_id, i.alert_type, i.severity, i.entity_id, i.zone, z.ville, i.debut, i.fin, i.duree_sec,
               ROUND(i.duree_sec / 60, 2) AS duree_min, i.nb_alertes, ROUND(i.metric_max, 2) AS metric_max, i.threshold, i.statut,
               to_date(i.incident_date) AS jour
        FROM telecom.network_incidents i LEFT JOIN {ZONE_REF} z ON i.zone = z.zone""",
    # ------------------------------------------------------------------ Dashboard ML
    "v_churn_scores": """
        SELECT s.caller_msisdn, s.churn_probability,
               format_string('%.2f-%.2f', FLOOR(s.churn_probability * 20) / 20,
                             FLOOR(s.churn_probability * 20) / 20 + 0.05) AS tranche_proba,
               s.risk_level, s.model_version, to_date(s.score_date) AS score_date, s.nb_appels,
               s.jours_depuis_dernier_appel, s.ratio_activite_recente,
               c.contract, c.tenure_months, c.monthly_charges, c.internet_service, c.ville, c.churn_label
        FROM telecom.churn_predictions s
        JOIN telecom.v_clients c ON s.caller_msisdn = c.caller_msisdn
        WHERE s.score_date = (SELECT MAX(score_date) FROM telecom.churn_predictions)""",
    "v_model_metrics": """
        SELECT model_name, ROUND(cv_auc, 3) AS cv_auc, ROUND(auc_roc, 3) AS auc_roc, ROUND(auc_pr, 3) AS auc_pr,
               ROUND(accuracy_score, 3) AS accuracy_score, ROUND(precision_score, 3) AS precision_score,
               ROUND(recall_score, 3) AS recall_score, ROUND(f1_score, 3) AS f1_score, threshold,
               ROUND(train_sec) AS train_sec, best_params, selected, as_of, trained_at
        FROM telecom.churn_model_metrics
        WHERE trained_at = (SELECT MAX(trained_at) FROM telecom.churn_model_metrics)""",
}


def create_views(spark, views=None):
    """Crée (ou remplace) les vues ; retourne la liste des vues créées."""
    done = []
    for name, sql in (views or VIEWS).items():
        spark.sql(f"CREATE OR REPLACE VIEW telecom.{name} AS {sql}")
        done.append(name)
    return done


def main():
    spark = SparkSession.builder.appName("setup_dashboard_views").enableHiveSupport().getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    for name in create_views(spark):
        n = spark.table(f"telecom.{name}").count()
        print(f">> telecom.{name:<18} {n:>8} lignes")
    spark.stop()


if __name__ == "__main__":
    main()