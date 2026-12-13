"""
build_dashboards : crée (ou recrée) les 4 dashboards TelecomBDA dans Superset — livrable L7.

  Réseau       carte de chaleur des cellules, taux de coupure par zone, évolution temporelle
  Commercial   top clients, répartition par abonnement, revenus par zone
  Alertes      alertes temps réel, historique des incidents, MTTR
  ML           distribution des scores de churn, clients à risque, performance du modèle

Prérequis : les vues telecom.v_* (jobs/setup_dashboard_views.py) et la base Superset « TelecomBDA (Spark SQL) ».
Lancement (dans le conteneur Superset) :
  docker exec superset python /opt/telecombda/superset/build_dashboards.py

Le script est rejouable : il supprime puis recrée ses dashboards et graphiques (repérés par leur slug / nom).
Les datasets existants sont réutilisés (colonnes relues, métriques mises à jour).
Après une retouche manuelle dans l'interface, exporter plutôt que relancer (sinon la retouche est perdue).
"""
import json
import logging
import os
import uuid

logging.getLogger("pyhive").setLevel(logging.WARNING)

DB_NAME = os.getenv("TELECOMBDA_DB", "TelecomBDA (Spark SQL)")
SCHEMA = os.getenv("TELECOMBDA_SCHEMA", "telecom")

# --------------------------------------------------------------------------- datasets et métriques
DATASETS = {
    "v_kpi_jour": {
        "appels": "SUM(nb_appels)",
        "taux_echec": "ROUND(100 * SUM(nb_failed) / SUM(nb_appels), 2)",
        "taux_coupure": "ROUND(100 * SUM(nb_dropped) / NULLIF(SUM(nb_success) + SUM(nb_dropped), 0), 2)",
        "data_go": "ROUND(SUM(data_total_mb) / 1024, 1)",
    },
    "v_volume_horaire": {"appels": "SUM(nb_appels)"},
    "v_cellules": {
        "indice_charge_moy": "ROUND(AVG(indice_charge), 3)",
        "taux_echec_moy": "ROUND(AVG(taux_echec_pct), 2)",
        "jours_anomalie": "SUM(CASE WHEN statut = 'ANOMALIE' THEN 1 ELSE 0 END)",
        "minutes_surcharge": "SUM(minutes_surcharge)",
    },
    "v_top_clients": {},
    "v_clients": {
        "clients": "COUNT(*)",
        "revenu_mensuel": "ROUND(SUM(monthly_charges), 0)",
        "taux_churn": "ROUND(100 * AVG(churn_label), 1)",
    },
    "v_revenus_zone": {
        "revenu_mensuel": "ROUND(SUM(revenu_mensuel_total), 0)",
        "revenu_perdu": "ROUND(SUM(revenu_perdu_churn), 0)",
        "clients": "SUM(nb_clients)",
    },
    "v_alertes": {
        "alertes": "COUNT(*)",
        "latence_moy": "ROUND(AVG(latency_sec), 2)",
        "latence_max": "MAX(latency_sec)",
    },
    "v_incidents": {
        "incidents": "COUNT(*)",
        "mttr_min": "ROUND(AVG(duree_sec) / 60, 1)",
    },
    "v_churn_scores": {
        "clients": "COUNT(*)",
        "churn_reel_pct": "ROUND(100 * AVG(churn_label), 1)",
        "proba_moy": "ROUND(AVG(churn_probability), 3)",
        "clients_eleve": "SUM(CASE WHEN risk_level = 'ELEVE' THEN 1 ELSE 0 END)",
        "revenu_a_risque": "ROUND(SUM(CASE WHEN risk_level = 'ELEVE' THEN monthly_charges ELSE 0 END), 0)",
    },
    "v_model_metrics": {
        "auc_retenu": "MAX(CASE WHEN selected THEN auc_roc END)",
        "rappel_retenu": "MAX(CASE WHEN selected THEN recall_score END)",
    },
}


# --------------------------------------------------------------------------- types de graphiques
def big_number(metric, subheader, fmt="SMART_NUMBER"):
    return "big_number_total", {"metric": metric, "subheader": subheader, "y_axis_format": fmt,
                                "header_font_size": 0.35, "subheader_font_size": 0.13}


def line(x, metrics, groupby=(), grain="P1D", fmt="SMART_NUMBER"):
    return "echarts_timeseries_line", {
        "x_axis": x, "time_grain_sqla": grain, "metrics": list(metrics), "groupby": list(groupby),
        "row_limit": 10000, "show_legend": True, "legendOrientation": "top", "rich_tooltip": True,
        "y_axis_format": fmt, "markerEnabled": True, "markerSize": 4, "time_range": "No filter"}


def bar(x, metrics, groupby=(), stack=False, sort_by=None, temporal=False, grain="P1D", fmt="SMART_NUMBER",
        horizontal=False):
    p = {"x_axis": x, "metrics": list(metrics), "groupby": list(groupby), "row_limit": 10000,
         "show_legend": bool(groupby) or len(metrics) > 1, "legendOrientation": "top", "rich_tooltip": True, "y_axis_format": fmt,
         "orientation": "horizontal" if horizontal else "vertical", "show_value": not groupby,
         "time_range": "No filter"}
    if stack:
        p["stack"] = "Stack"
    if temporal:
        p["time_grain_sqla"] = grain
    if sort_by:
        p["x_axis_sort"] = sort_by
        p["x_axis_sort_asc"] = False
    return "echarts_timeseries_bar", p


def pie(groupby, metric):
    return "pie", {"groupby": [groupby], "metric": metric, "donut": True, "show_labels": True,
                   "labels_outside": True, "label_type": "percent", "show_legend": True,
                   "legendOrientation": "top", "number_format": "SMART_NUMBER", "row_limit": 100}


def table_raw(columns, order_by, desc=True, limit=50, where=None):
    p = {"query_mode": "raw", "all_columns": list(columns), "order_by_cols": [json.dumps([order_by, not desc])],
         "row_limit": limit, "include_search": True, "server_pagination": False, "table_timestamp_format": "%Y-%m-%d %H:%M:%S"}
    if where:
        p["adhoc_filters"] = [sql_filter(w) for w in where]
    return "table", p


def table_agg(groupby, metrics, sort_metric, limit=15, where=None):
    p = {"query_mode": "aggregate", "groupby": list(groupby), "metrics": list(metrics),
         "timeseries_limit_metric": sort_metric, "order_desc": True, "row_limit": limit}
    if where:
        p["adhoc_filters"] = [sql_filter(w) for w in where]
    return "table", p


def heatmap(x, y, metric, scheme="schemeOrRd"):
    return "heatmap", {"all_columns_x": x, "all_columns_y": y, "metric": metric, "linear_color_scheme": scheme,
                       "xscale_interval": 5, "yscale_interval": 1, "canvas_image_rendering": "pixelated",
                       "normalize_across": "heatmap", "left_margin": "auto", "bottom_margin": "auto",
                       "y_axis_format": ".2f", "sort_x_axis": "alpha_asc", "sort_y_axis": "alpha_asc",
                       "show_legend": True, "show_perc": False, "row_limit": 10000}


def sql_filter(expr):
    return {"expressionType": "SQL", "clause": "WHERE", "sqlExpression": expr,
            "filterOptionName": "f_" + uuid.uuid4().hex[:12]}


def markdown(text, width=12, height=10):
    return {"markdown": text, "width": width, "height": height}


# --------------------------------------------------------------------------- les 4 dashboards
# Chaque dashboard = liste de lignes ; une ligne = liste de (titre, dataset, (viz, params), largeur, hauteur)
DERNIERE_SEMAINE = "derniere_semaine"

DASHBOARDS = [
    ("telecombda-reseau", "TelecomBDA — Réseau", [
        [markdown("### Performance du réseau\nKPIs journaliers sur 30 jours (10 villes, 500 cellules). "
                  "Sources : `cdr_daily_kpi`, `cell_performance`, `cdr_hourly_volume`.", height=12)],
        [("Appels traités (30 j)", "v_kpi_jour", big_number("appels", "appels sur la période"), 3, 25),
         ("Taux d'échec (%)", "v_kpi_jour", big_number("taux_echec", "% des appels en échec", ".2f"), 3, 25),
         ("Taux de coupure (%)", "v_kpi_jour", big_number("taux_coupure", "% des appels établis coupés", ".2f"), 3, 25),
         ("Cellules-jours en anomalie", "v_cellules", big_number("jours_anomalie", "surcharge ou > 15 % d'échecs"), 3, 25)],
        [("Évolution quotidienne des appels par ville", "v_kpi_jour", line("jour", ["appels"], ["ville"]), 8, 55),
         ("Taux de coupure par zone (%)", "v_kpi_jour", bar("ville", ["taux_coupure"], sort_by="taux_coupure", fmt=".2f"), 4, 55)],
        [("Carte de chaleur des cellules (indice de charge)", "v_cellules",
          heatmap("cellule_num", "ville", "indice_charge_moy"), 8, 60),
         ("Cellules les plus souvent en anomalie", "v_cellules",
          table_agg(["cell_id", "ville"], ["jours_anomalie", "taux_echec_moy"], "jours_anomalie"), 4, 60)],
        [("Volume horaire par type d'appel", "v_volume_horaire",
          bar("heure", ["appels"], ["call_type"], stack=True), 6, 50),
         ("Évolution du taux d'échec par ville (%)", "v_kpi_jour", line("jour", ["taux_echec"], ["ville"], fmt=".2f"), 6, 50)],
    ]),
    ("telecombda-commercial", "TelecomBDA — Commercial", [
        [markdown("### Vue commerciale\nClients (dataset IBM Telco, 7 043 clients), revenus mensuels par zone principale "
                  "du client, top clients de la dernière semaine.", height=12)],
        [("Clients", "v_clients", big_number("clients", "clients actifs ou partis"), 3, 25),
         ("Revenu mensuel total", "v_clients", big_number("revenu_mensuel", "par mois (monthly charges)", ",.0f"), 3, 25),
         ("Revenu mensuel perdu (churn)", "v_revenus_zone", big_number("revenu_perdu", "clients partis", ",.0f"), 3, 25),
         ("Taux de churn (%)", "v_clients", big_number("taux_churn", "% de clients partis", ".1f"), 3, 25)],
        [("Revenu mensuel par zone et par contrat", "v_revenus_zone",
          bar("ville", ["revenu_mensuel"], ["contract"], stack=True), 8, 55),
         ("Répartition par type d'abonnement", "v_clients", pie("contract", "clients"), 4, 55)],
        [("Taux de churn par ancienneté et contrat (%)", "v_clients",
          bar("tranche_anciennete", ["taux_churn"], ["contract"], fmt=".1f"), 6, 50),
         ("Répartition par service internet", "v_clients", pie("internet_service", "clients"), 3, 50),
         ("Revenu perdu par zone", "v_revenus_zone", bar("ville", ["revenu_perdu"], sort_by="revenu_perdu", fmt=",.0f", horizontal=True), 3, 50)],
        [("Top clients de la dernière semaine (voix, data, SMS)", "v_top_clients",
          table_raw(["type_usage", "rang", "caller_msisdn", "valeur", "unite", "nb_appels", "nb_jours_actifs"],
                    "valeur", limit=30, where=[DERNIERE_SEMAINE, "rang <= 10"]), 12, 55)],
    ]),
    ("telecombda-alertes", "TelecomBDA — Alertes", [
        [markdown("### Alertes réseau temps réel\nAlertes produites par Spark Structured Streaming (< 5 s), regroupées "
                  "en incidents. **MTTR** = durée moyenne entre le début et la fin d'un incident.", height=12)],
        [("Alertes émises", "v_alertes", big_number("alertes", "alertes temps réel"), 3, 25),
         ("Incidents réseau", "v_incidents", big_number("incidents", "surcharges, échecs, pics data"), 3, 25),
         ("MTTR (minutes)", "v_incidents", big_number("mttr_min", "temps moyen de rétablissement", ".1f"), 3, 25),
         ("Latence de détection (s)", "v_alertes", big_number("latence_moy", "moyenne · objectif < 5 s", ".2f"), 3, 25)],
        [("Alertes par minute et par type", "v_alertes",
          bar("detected_at", ["alertes"], ["alert_type"], stack=True, temporal=True, grain="PT1M"), 8, 50),
         ("MTTR par type d'incident (min)", "v_incidents", bar("alert_type", ["mttr_min"], fmt=".1f"), 4, 50)],
        [("Dernières alertes", "v_alertes",
          table_raw(["detected_at", "severity", "alert_type", "entity_id", "ville", "metric_value", "latency_sec", "message"],
                    "detected_at", limit=100), 8, 60),
         ("Latence de détection par type (s)", "v_alertes", bar("alert_type", ["latence_moy", "latence_max"], fmt=".2f"), 4, 60)],
        [("Historique des incidents", "v_incidents",
          table_raw(["debut", "fin", "alert_type", "entity_id", "ville", "duree_min", "nb_alertes", "metric_max", "statut"],
                    "debut", limit=200), 12, 55)],
    ]),
    ("telecombda-ml", "TelecomBDA — Churn (ML)", [
        [markdown("### Prédiction du churn\nScores du dernier scoring hebdomadaire (`job_churn_scoring`, modèle "
                  "`churn_model_v1`). ÉLEVÉ : p ≥ 0,70 · MOYEN : p ≥ seuil du modèle · FAIBLE : en dessous.", height=12)],
        [("Clients à risque ÉLEVÉ", "v_churn_scores", big_number("clients_eleve", "p ≥ 0,70"), 3, 25),
         ("Revenu mensuel à risque", "v_churn_scores", big_number("revenu_a_risque", "clients à risque élevé", ",.0f"), 3, 25),
         ("AUC du modèle", "v_model_metrics", big_number("auc_retenu", "jeu de test · cible ≥ 0,80", ".3f"), 3, 25),
         ("Rappel du modèle", "v_model_metrics", big_number("rappel_retenu", "au seuil retenu · cible ≥ 70 %", ".1%"), 3, 25)],
        [("Distribution des scores de churn", "v_churn_scores",
          bar("tranche_proba", ["clients"], ["risk_level"], stack=True), 8, 55),
         ("Clients par niveau de risque", "v_churn_scores", pie("risk_level", "clients"), 4, 55)],
        [("Churn réel par niveau de risque (%)", "v_churn_scores",
          bar("risk_level", ["churn_reel_pct"], sort_by="churn_reel_pct", fmt=".1f"), 3, 50),
         ("Revenu à risque par zone", "v_churn_scores",
          bar("ville", ["revenu_a_risque"], sort_by="revenu_a_risque", fmt=",.0f", horizontal=True), 3, 50),
         ("Performance des 4 modèles (jeu de test)", "v_model_metrics",
          table_raw(["model_name", "cv_auc", "auc_roc", "precision_score", "recall_score", "f1_score", "threshold",
                     "train_sec", "selected"], "auc_roc", limit=10), 6, 50)],
        [("Clients à risque élevé (à contacter en priorité)", "v_churn_scores",
          table_raw(["caller_msisdn", "churn_probability", "contract", "tenure_months", "monthly_charges",
                     "internet_service", "ville"], "churn_probability", limit=200,
                    where=["risk_level = 'ELEVE'"]), 12, 60)],
    ]),
]


# Couleurs fixes pour les catégories métier (mêmes couleurs dans tous les graphiques)
LABEL_COLORS = {"ELEVE": "#d1495b", "MOYEN": "#edae49", "FAIBLE": "#66a182",
                "CRITIQUE": "#d1495b", "ALERTE": "#edae49", "INFO": "#00798c",
                "CELL_OVERLOAD": "#d1495b", "HIGH_FAILURE_RATE": "#edae49", "DATA_PEAK": "#00798c",
                "CALL_TIMEOUT": "#8d96a3"}


# --------------------------------------------------------------------------- construction
def position_json(rows, chart_ids, title):
    """Mise en page Superset (grille de 12 colonnes)."""
    pos = {"DASHBOARD_VERSION_KEY": "v2",
           "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
           "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]},
           "HEADER_ID": {"id": "HEADER_ID", "type": "HEADER", "meta": {"text": title}}}
    for r, row in enumerate(rows):
        row_id = f"ROW-{r}"
        pos["GRID_ID"]["children"].append(row_id)
        pos[row_id] = {"type": "ROW", "id": row_id, "children": [], "parents": ["ROOT_ID", "GRID_ID"],
                       "meta": {"background": "BACKGROUND_TRANSPARENT"}}
        for c, item in enumerate(row):
            parents = ["ROOT_ID", "GRID_ID", row_id]
            if isinstance(item, dict):
                cid = f"MARKDOWN-{r}-{c}"
                pos[cid] = {"type": "MARKDOWN", "id": cid, "children": [], "parents": parents,
                            "meta": {"width": item["width"], "height": item["height"], "code": item["markdown"]}}
            else:
                name, _, _, width, height = item
                chart_id, chart_uuid = chart_ids[name]
                cid = f"CHART-{r}-{c}"
                pos[cid] = {"type": "CHART", "id": cid, "children": [], "parents": parents,
                            "meta": {"chartId": chart_id, "width": width, "height": height,
                                     "sliceName": name, "uuid": str(chart_uuid)}}
            pos[row_id]["children"].append(cid)
    return pos


def build():
    from superset import db, security_manager
    from superset.connectors.sqla.models import SqlaTable, SqlMetric
    from superset.models.core import Database
    from superset.models.dashboard import Dashboard
    from superset.models.slice import Slice

    database = db.session.query(Database).filter_by(database_name=DB_NAME).one_or_none()
    if database is None:
        raise SystemExit(f"Base Superset « {DB_NAME} » introuvable (Settings > Database Connections)")
    admin = security_manager.find_user("admin")
    owners = [admin] if admin else []

    # 1) datasets (réutilisés s'ils existent) + métriques
    tables = {}
    for name, metrics in DATASETS.items():
        tbl = (db.session.query(SqlaTable)
               .filter_by(table_name=name, schema=SCHEMA, database_id=database.id).one_or_none())
        if tbl is None:
            tbl = SqlaTable(table_name=name, schema=SCHEMA, database=database, owners=owners)
            db.session.add(tbl)
            db.session.flush()
        tbl.fetch_metadata()
        existing = {m.metric_name: m for m in tbl.metrics}
        for mname, expr in metrics.items():
            if mname in existing:
                existing[mname].expression = expr
            else:
                tbl.metrics.append(SqlMetric(metric_name=mname, expression=expr, verbose_name=mname))
        tables[name] = tbl
        print(f">> dataset {SCHEMA}.{name:<18} {len(tbl.columns):>3} colonnes, {len(metrics)} métriques")
    db.session.commit()

    # 2) dashboards : on supprime l'ancienne version (dashboard + ses graphiques), puis on recrée
    for slug, title, rows in DASHBOARDS:
        old = db.session.query(Dashboard).filter_by(slug=slug).one_or_none()
        if old is not None:
            for s in list(old.slices):
                db.session.delete(s)
            db.session.delete(old)
            db.session.commit()

        chart_ids, slices = {}, []
        for row in rows:
            for item in row:
                if isinstance(item, dict):
                    continue
                name, ds, (viz, params), _, _ = item
                tbl = tables[ds]
                form = dict(params, viz_type=viz, datasource=f"{tbl.id}__table")
                form.setdefault("adhoc_filters", [])
                s = Slice(slice_name=name, viz_type=viz, datasource_type="table", datasource_id=tbl.id,
                          params=json.dumps(form), owners=owners)
                db.session.add(s)
                db.session.flush()
                chart_ids[name] = (s.id, s.uuid)
                slices.append(s)

        dash = Dashboard(dashboard_title=title, slug=slug, published=True, owners=owners, slices=slices,
                         position_json=json.dumps(position_json(rows, chart_ids, title)),
                         json_metadata=json.dumps({"color_scheme": "supersetColors", "refresh_frequency": 0,
                                                   "label_colors": LABEL_COLORS,
                                                   "cross_filters_enabled": True, "native_filter_configuration": []}))
        db.session.add(dash)
        db.session.commit()
        print(f">> dashboard « {title} » : {len(slices)} graphiques  ->  /superset/dashboard/{slug}/")


def main():
    from superset.app import create_app
    app = create_app()
    with app.app_context():
        build()


if __name__ == "__main__":
    main()