"""Localization helpers for Market Monitor reports."""
from __future__ import annotations

import logging
import re
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from typing import Any, Dict, Iterable, List, Optional, Tuple

import pandas as pd
from babel.dates import format_date
from babel.numbers import format_currency, format_decimal

from app.shared.countries import resolve_country

logger = logging.getLogger(__name__)

SUPPORTED_REPORT_LANGUAGES = {"en", "fr", "es"}
LANGUAGE_LOCALES = {"en": "en_US", "fr": "fr_FR", "es": "es_ES"}
LANGUAGE_NAMES = {"en": "English", "fr": "français", "es": "español"}

FRENCH_DEFAULT_ISO3 = {
    "BDI",
    "BEN",
    "BFA",
    "CAF",
    "CIV",
    "CMR",
    "COD",
    "COG",
    "COM",
    "DJI",
    "DZA",
    "GAB",
    "GIN",
    "GNB",
    "HTI",
    "MAR",
    "MDG",
    "MLI",
    "MRT",
    "NER",
    "SEN",
    "TCD",
    "TGO",
    "TUN",
}

SPANISH_DEFAULT_ISO3 = {
    "ARG",
    "BOL",
    "CHL",
    "COL",
    "CRI",
    "CUB",
    "DOM",
    "ECU",
    "GTM",
    "HND",
    "MEX",
    "NIC",
    "PAN",
    "PER",
    "PRY",
    "SLV",
    "URY",
    "VEN",
}


STRINGS: Dict[str, Dict[str, str]] = {
    "en": {
        "report.title": "Market Monitor",
        "section.HIGHLIGHTS": "Highlights",
        "section.BASKET_DEFINITIONS": "Basket Definitions",
        "section.MARKET_OVERVIEW": "Market Overview",
        "section.COMMODITY_ANALYSIS": "Commodity Analysis",
        "section.REGIONAL_HIGHLIGHTS": "Regional Highlights",
        "section.METHODOLOGY_AND_LIMITATIONS": "Methodology and Limitations",
        "section.REFERENCES": "References",
        "module.exchange_rate": "Exchange Rate Analysis",
        "module.fuel_energy": "Fuel & Energy",
        "module.livestock_animal_products": "Livestock & Animal Products",
        "module.labour_market": "Labour Market",
        "fuel.diesel": "Diesel",
        "fuel.petrol_gasoline": "Petrol/Gasoline",
        "figure.food_basket_trend": "Food basket cost trend",
        "figure.basket_trend_role": "{basket} cost trend ({scope})",
        "figure.basket_regional_role": "{basket} regional cost ({scope}, {period})",
        "figure.fuel_prices": "Fuel retail price trend",
        "figure.livestock_animal_products": "Livestock and animal product price trend",
        "figure.labour_market": "Labour market trend",
        "figure.reason.no_basket_observations": "No complete monthly observations were available for {basket}.",
        "figure.reason.no_regional_coverage": "No region had complete target-month component coverage for {basket} in {period}.",
        "figure.reason.no_fx_series": "No usable monthly exchange-rate series was available.",
        "figure.reason.no_fuel_series": "No transport fuel price series was available.",
        "figure.reason.no_livestock_series": "No livestock or animal-product price series was available.",
        "figure.reason.no_labour_series": "No wage price series was available.",
        "chart.label.current": "Current",
        "chart.label.official": "Official",
        "chart.label.unofficial": "Unofficial",
        "chart.axis.cost": "Cost",
        "chart.axis.price": "Price",
        "chart.axis.wage": "Wage",
        "chart.title.food_basket": "Food Basket Cost Trend - {country}",
        "chart.title.basket_trend_role": "{basket} Cost Trend - {scope} - {country}",
        "chart.title.basket_regional_role": "{basket} Regional Cost - {scope} - {period}",
        "chart.title.commodity": "Commodity Price Trends - {country} - {title_suffix}",
        "chart.title.exchange_rate": "Exchange Rate Trend - {country}",
        "chart.title.fuel": "Fuel Prices - {country}",
        "chart.title.livestock": "Livestock & Animal Products - {country}",
        "chart.title.labour": "Labour Market - {country}",
        "chart.title.regional": "Regional Food Basket Cost - {period}",
        "chart.axis.currency": "{label} ({currency})",
        "chart.axis.fx": "{currency} per 1 USD",
        "chart.axis.fuel": "{currency}/Litre",
        "chart.axis.unit": "{currency}/{unit}",
        "chart.axis.day": "{currency}/day",
        "chart.axis.index_first_month": "Index (first month = 100)",
        "chart.axis.kg_per_wage": "kg of {staple} per day's wage",
        "chart.page_suffix": "{category} (Page {page_idx}/{page_count})",
        "basket.role.primary": "Primary",
        "basket.role.secondary": "Secondary",
        "basket.scope.national": "National",
        "basket.scope.selected_regions": "Selected regions",
        "basket.scope.selected_regions_avg": "Average across selected regions",
        "basket.scope.selected_regions_named": "Selected regions: {regions}",
        "basket.table.header.basket": "Basket / role",
        "basket.table.header.description": "Description",
        "basket.table.header.scope": "Scope",
        "basket.table.header.composition": "Composition",
        "commodity_category.cereals": "Cereals",
        "commodity_category.pulses": "Pulses",
        "commodity_category.oil": "Oil",
        "commodity_category.sugar": "Sugar",
        "commodity_category.condiments": "Condiments",
        "commodity_category.vegetables": "Vegetables",
        "commodity_category.livestock": "Livestock",
        "commodity_category.other": "Other",
        "ui.language": "Language",
        "ui.language.auto": "Auto",
        "ui.language.en": "English",
        "ui.language.fr": "Français",
        "ui.language.es": "Español",
        "ui.resolved_language": "Report language: {language_name}",
        "ui.run_id": "Run ID",
        "ui.country": "Country",
        "ui.time_period": "Time Period",
        "ui.llm_calls": "LLM Calls",
        "ui.warnings": "Warnings",
        "ui.qa_review": "QA review",
        "ui.qa_status": "Status: {status}; correction attempts: {attempts}",
        "ui.qa_flag": "[{severity}] {section}: {details}",
        "ui.cache_metadata": "Cache metadata",
        "ui.report_sections": "Report Sections",
        "ui.visualizations": "Visualizations",
        "ui.data_statistics": "Data Statistics",
        "ui.export_unavailable": "Export is available for asynchronous runs only.",
        "ui.preparing_docx": "Preparing DOCX...",
        "ui.download_docx": "Generate & Download DOCX",
        "ui.report_ready": "Report ready",
        "ui.report_ready_caption": "Your report has been generated. Download the Word file or preview it on this page.",
        "ui.download_report": "Download report (.docx)",
        "ui.view_report": "View report on this page",
        "ui.hide_report": "Hide report preview",
        "ui.technical_details": "Technical details",
        "ui.export_error": "The Word file could not be prepared. You can still preview the report below.",
        "ui.retry_export": "Retry preparing download",
        "live.price_data.title": "Price Data",
        "live.price_data.summary": "{rows} price row(s) retrieved for {country} ({period}) from cache plus any targeted backfill.",
        "live.price_data.mock": "Mock data is enabled for this run, so no price rows were read.",
        "live.seerist.title": "Seerist Documents",
        "live.reliefweb.title": "ReliefWeb Documents",
        "live.docs.summary": "{count} {source} documents retrieved.",
        "live.docs.unavailable": "{source} retrieval unavailable: {error}",
        "warning.partial_basket": "Food basket for {period} is based on {latest_count} of {selected_count} selected commodities with target-month data ({latest_names}). Missing target-month components: {missing_names}.",
        "warning.skip_exchange_usd": "Exchange Rate Analysis section omitted because the reporting currency is USD (no local exchange-rate pair to monitor).",
        "warning.skip_fuel_missing": "Fuel & Energy section omitted because no recent transport fuel price series was available.",
        "warning.skip_livestock_missing": "Livestock & Animal Products section omitted because no recent livestock or animal-product price series was available.",
        "warning.skip_labour_missing": "Labour Market section omitted because no recent daily market wage series was available.",
        "warning.skip_exchange_required": "Exchange Rate Analysis section omitted due to missing required inputs: {missing}.",
        "warning.skip_exchange_source": "Exchange Rate Analysis section omitted because no usable exchange-rate source was available: {error}.",
        "warning.skip_fuel_error": "Fuel & Energy section omitted because no transport fuel price data was available: {error}.",
        "warning.skip_livestock_error": "Livestock & Animal Products section omitted because no livestock or animal-product price data was available: {error}.",
        "warning.skip_labour_error": "Labour Market section omitted because no daily wage data was available: {error}.",
        "warning.qa_unresolved": "Automated QA completed with {count} unresolved high/medium issue(s). Review the structured QA findings before publication.",
        "limitation.multiple_currencies_excluded": "Cached prices for {country} are quoted in multiple currencies; this bulletin uses {currency} and excludes {excluded}.",
        "limitation.basket_mom_incomplete": "{role_label} basket ({basket_name}) has incomplete previous-month coverage; month-on-month comparison is unavailable.",
        "limitation.basket_yoy_incomplete": "{role_label} basket ({basket_name}) has incomplete year-ago coverage; year-on-year comparison is unavailable.",
        "limitation.regional_basket_omitted": "{role_label} basket ({basket_name}) regional breakdown for {region} was omitted because components are incomplete: {missing}.",
        "limitation.module_disabled": "{module_title} section omitted because this optional module is disabled by service configuration.",
        "limitation.module_lagged_one_month": "{module_title}: latest available observations are from {reference_month} (1-month lag relative to {time_period}).",
        "limitation.panel_coverage_drop": "Monitored market reporting coverage declined to {target_count} market(s) in {time_period} (compared with {prev_count} in the prior month and {yoy_count} a year earlier); changes in reporting markets may affect averages.",
        "limitation.extreme_price_anomaly": "Data-quality check: extreme single-month price anomaly for {commodity} ({details}); verify unit and entry accuracy before publication.",
        "limitation.no_usable_article_text": "No usable external context article text was available; narrative is drafted from quantitative market evidence only.",
        "limitation.source_failed_continued": "External context retrieval for {provider} failed ({diagnostic_code}); continued with available sources by analyst decision.",
        "report.methodology_statement": "Monthly retail price series are sourced from WFP DataBridges / PriceCache ({currency}). Food basket costs are calculated from locked country basket weights for {period} without cross-basket aggregation.",
        "report.acknowledged_source_failure": "External context retrieval for {provider} failed ({diagnostic_code}) and was acknowledged by the analyst to continue with available evidence.",
    },
    "fr": {
        "report.title": "Suivi des marchés",
        "section.HIGHLIGHTS": "Points saillants",
        "section.BASKET_DEFINITIONS": "Définitions des paniers",
        "section.MARKET_OVERVIEW": "Aperçu du marché",
        "section.COMMODITY_ANALYSIS": "Analyse des produits",
        "section.REGIONAL_HIGHLIGHTS": "Points saillants régionaux",
        "section.METHODOLOGY_AND_LIMITATIONS": "Méthodologie et limites",
        "section.REFERENCES": "Références",
        "module.exchange_rate": "Analyse du taux de change",
        "module.fuel_energy": "Carburants et énergie",
        "module.livestock_animal_products": "Bétail et produits animaux",
        "module.labour_market": "Marché du travail",
        "fuel.diesel": "Diesel",
        "fuel.petrol_gasoline": "Essence",
        "figure.food_basket_trend": "Évolution du coût du panier alimentaire",
        "figure.basket_trend_role": "Évolution du coût de {basket} ({scope})",
        "figure.basket_regional_role": "Coût régional de {basket} ({scope}, {period})",
        "figure.fuel_prices": "Évolution des prix de détail des carburants",
        "figure.livestock_animal_products": "Évolution des prix du bétail et des produits animaux",
        "figure.labour_market": "Évolution du marché du travail",
        "figure.reason.no_basket_observations": "Aucune observation mensuelle complète n'était disponible pour {basket}.",
        "figure.reason.no_regional_coverage": "Aucune région ne disposait d'une couverture complète des composants pour {basket} en {period}.",
        "figure.reason.no_fx_series": "Aucune série mensuelle utilisable du taux de change n'était disponible.",
        "figure.reason.no_fuel_series": "Aucune série de prix des carburants de transport n'était disponible.",
        "figure.reason.no_livestock_series": "Aucune série de prix du bétail ou des produits animaux n'était disponible.",
        "figure.reason.no_labour_series": "Aucune série de salaires journaliers n'était disponible.",
        "chart.label.current": "Actuel",
        "chart.label.official": "Officiel",
        "chart.label.unofficial": "Parallèle",
        "chart.axis.cost": "Coût",
        "chart.axis.price": "Prix",
        "chart.axis.wage": "Salaire",
        "chart.title.food_basket": "Évolution du coût du panier alimentaire - {country}",
        "chart.title.basket_trend_role": "Évolution du coût de {basket} - {scope} - {country}",
        "chart.title.basket_regional_role": "Coût régional de {basket} - {scope} - {period}",
        "chart.title.commodity": "Évolution des prix des produits - {country} - {title_suffix}",
        "chart.title.exchange_rate": "Évolution du taux de change - {country}",
        "chart.title.fuel": "Prix des carburants - {country}",
        "chart.title.livestock": "Bétail et produits animaux - {country}",
        "chart.title.labour": "Marché du travail - {country}",
        "chart.title.regional": "Coût régional du panier alimentaire - {period}",
        "chart.axis.currency": "{label} ({currency})",
        "chart.axis.fx": "{currency} pour 1 USD",
        "chart.axis.fuel": "{currency}/litre",
        "chart.axis.unit": "{currency}/{unit}",
        "chart.axis.day": "{currency}/jour",
        "chart.axis.index_first_month": "Indice (premier mois = 100)",
        "chart.axis.kg_per_wage": "kg de {staple} par jour de salaire",
        "chart.page_suffix": "{category} (page {page_idx}/{page_count})",
        "basket.role.primary": "Principal",
        "basket.role.secondary": "Secondaire",
        "basket.scope.national": "National",
        "basket.scope.selected_regions": "Régions sélectionnées",
        "basket.scope.selected_regions_avg": "Moyenne des régions sélectionnées",
        "basket.scope.selected_regions_named": "Régions sélectionnées : {regions}",
        "basket.table.header.basket": "Panier / rôle",
        "basket.table.header.description": "Description",
        "basket.table.header.scope": "Portée",
        "basket.table.header.composition": "Composition",
        "commodity_category.cereals": "Céréales",
        "commodity_category.pulses": "Légumineuses",
        "commodity_category.oil": "Huile",
        "commodity_category.sugar": "Sucre",
        "commodity_category.condiments": "Condiments",
        "commodity_category.vegetables": "Légumes",
        "commodity_category.livestock": "Bétail",
        "commodity_category.other": "Autres",
        "ui.language": "Langue",
        "ui.language.auto": "Auto",
        "ui.language.en": "English",
        "ui.language.fr": "Français",
        "ui.language.es": "Español",
        "ui.resolved_language": "Langue du rapport : {language_name}",
        "ui.run_id": "ID d'exécution",
        "ui.country": "Pays",
        "ui.time_period": "Période",
        "ui.llm_calls": "Appels LLM",
        "ui.warnings": "Avertissements",
        "ui.qa_review": "Contrôle qualité",
        "ui.qa_status": "Statut : {status} ; tentatives de correction : {attempts}",
        "ui.qa_flag": "[{severity}] {section} : {details}",
        "ui.cache_metadata": "Métadonnées du cache",
        "ui.report_sections": "Sections du rapport",
        "ui.visualizations": "Visualisations",
        "ui.data_statistics": "Statistiques des données",
        "ui.export_unavailable": "L'export est disponible uniquement pour les exécutions asynchrones.",
        "ui.preparing_docx": "Préparation du DOCX...",
        "ui.download_docx": "Générer et télécharger le DOCX",
        "ui.report_ready": "Rapport prêt",
        "ui.report_ready_caption": "Votre rapport a été généré. Téléchargez le fichier Word ou affichez-le sur cette page.",
        "ui.download_report": "Télécharger le rapport (.docx)",
        "ui.view_report": "Afficher le rapport sur cette page",
        "ui.hide_report": "Masquer l'aperçu du rapport",
        "ui.technical_details": "Détails techniques",
        "ui.export_error": "Le fichier Word n'a pas pu être préparé. Vous pouvez toujours afficher le rapport ci-dessous.",
        "ui.retry_export": "Réessayer de préparer le téléchargement",
        "live.price_data.title": "Données de prix",
        "live.price_data.summary": "{rows} ligne(s) de prix récupérée(s) pour {country} ({period}) depuis le cache et les compléments ciblés.",
        "live.price_data.mock": "Les données simulées sont activées pour cette exécution ; aucune ligne de prix n'a été lue.",
        "live.seerist.title": "Documents Seerist",
        "live.reliefweb.title": "Documents ReliefWeb",
        "live.docs.summary": "{count} documents {source} récupérés.",
        "live.docs.unavailable": "Récupération {source} indisponible : {error}",
        "warning.partial_basket": "Le panier alimentaire pour {period} repose sur {latest_count} des {selected_count} produits sélectionnés avec des données du mois cible ({latest_names}). Composants manquants pour le mois cible : {missing_names}.",
        "warning.skip_exchange_usd": "Section Analyse du taux de change omise car la devise du rapport est l'USD (aucune paire de change locale à suivre).",
        "warning.skip_fuel_missing": "Section Carburants et énergie omise car aucune série récente de prix des carburants de transport n'était disponible.",
        "warning.skip_livestock_missing": "Section Bétail et produits animaux omise car aucune série récente de prix du bétail ou des produits animaux n'était disponible.",
        "warning.skip_labour_missing": "Section Marché du travail omise car aucune série récente de salaires journaliers n'était disponible.",
        "warning.skip_exchange_required": "Section Analyse du taux de change omise en raison d'entrées obligatoires manquantes : {missing}.",
        "warning.skip_exchange_source": "Section Analyse du taux de change omise car aucune source utilisable de taux de change n'était disponible : {error}.",
        "warning.skip_fuel_error": "Section Carburants et énergie omise car aucune donnée de prix des carburants de transport n'était disponible : {error}.",
        "warning.skip_livestock_error": "Section Bétail et produits animaux omise car aucune donnée de prix du bétail ou des produits animaux n'était disponible : {error}.",
        "warning.skip_labour_error": "Section Marché du travail omise car aucune donnée de salaires journaliers n'était disponible : {error}.",
        "warning.qa_unresolved": "Le contrôle qualité automatisé s'est terminé avec {count} problème(s) élevé(s)/moyen(s) non résolu(s). Examinez les résultats structurés avant publication.",
        "limitation.multiple_currencies_excluded": "Les prix en cache pour {country} sont cotés en plusieurs devises ; ce bulletin utilise {currency} et exclut {excluded}.",
        "limitation.basket_mom_incomplete": "Le panier {role_label} ({basket_name}) présente une couverture incomplète pour le mois précédent ; la variation mensuelle n'est pas disponible.",
        "limitation.basket_yoy_incomplete": "Le panier {role_label} ({basket_name}) présente une couverture incomplète sur un an ; la variation annuelle n'est pas disponible.",
        "limitation.regional_basket_omitted": "La ventilation régionale du panier {role_label} ({basket_name}) pour {region} a été omise en raison de composants incomplets : {missing}.",
        "limitation.module_disabled": "Section {module_title} omise car ce module optionnel est désactivé dans la configuration du service.",
        "limitation.module_lagged_one_month": "{module_title} : les dernières observations disponibles datent de {reference_month} (décalage d'un mois par rapport à {time_period}).",
        "limitation.panel_coverage_drop": "Le nombre de marchés suivis ayant rapporté des prix a reculé à {target_count} marché(s) en {time_period} (contre {prev_count} le mois précédent et {yoy_count} un an plus tôt) ; les variations de composition du panel peuvent influencer les moyennes.",
        "limitation.extreme_price_anomaly": "Contrôle de qualité des données : anomalie de prix extrême sur un mois pour {commodity} ({details}) ; vérifier l'unité et la saisie avant publication.",
        "limitation.no_usable_article_text": "Aucun texte d'article de contexte externe utilisable n'était disponible ; le texte est rédigé uniquement à partir des données quantitatives de marché.",
        "limitation.source_failed_continued": "La récupération du contexte externe pour {provider} a échoué ({diagnostic_code}) ; poursuite avec les sources disponibles sur décision de l'analyste.",
        "report.methodology_statement": "Les séries mensuelles de prix de détail sont issues de WFP DataBridges / PriceCache ({currency}). Les coûts des paniers alimentaires sont calculés selon les pondérations verrouillées pour {period}, sans agrégation entre paniers.",
        "report.acknowledged_source_failure": "La récupération du contexte externe pour {provider} a échoué ({diagnostic_code}) et l'analyste a choisi de poursuivre avec les sources disponibles.",
    },
    "es": {
        "report.title": "Monitor de mercados",
        "section.HIGHLIGHTS": "Aspectos destacados",
        "section.BASKET_DEFINITIONS": "Definiciones de las canastas",
        "section.MARKET_OVERVIEW": "Panorama del mercado",
        "section.COMMODITY_ANALYSIS": "Análisis de productos",
        "section.REGIONAL_HIGHLIGHTS": "Aspectos regionales destacados",
        "section.METHODOLOGY_AND_LIMITATIONS": "Metodología y limitaciones",
        "section.REFERENCES": "Referencias",
        "module.exchange_rate": "Análisis del tipo de cambio",
        "module.fuel_energy": "Combustibles y energía",
        "module.livestock_animal_products": "Ganado y productos animales",
        "module.labour_market": "Mercado laboral",
        "fuel.diesel": "Diésel",
        "fuel.petrol_gasoline": "Gasolina",
        "figure.food_basket_trend": "Tendencia del costo de la canasta alimentaria",
        "figure.basket_trend_role": "Tendencia del costo de {basket} ({scope})",
        "figure.basket_regional_role": "Costo regional de {basket} ({scope}, {period})",
        "figure.fuel_prices": "Tendencia de precios minoristas de combustibles",
        "figure.livestock_animal_products": "Tendencia de precios de ganado y productos animales",
        "figure.labour_market": "Tendencia del mercado laboral",
        "figure.reason.no_basket_observations": "No había observaciones mensuales completas disponibles para {basket}.",
        "figure.reason.no_regional_coverage": "Ninguna región contó con cobertura completa de componentes para {basket} en {period}.",
        "figure.reason.no_fx_series": "No había una serie mensual utilizable del tipo de cambio.",
        "figure.reason.no_fuel_series": "No había una serie de precios de combustibles de transporte disponible.",
        "figure.reason.no_livestock_series": "No había una serie de precios de ganado o productos animales disponible.",
        "figure.reason.no_labour_series": "No había una serie de salarios diarios disponible.",
        "chart.label.current": "Actual",
        "chart.label.official": "Oficial",
        "chart.label.unofficial": "Paralelo",
        "chart.axis.cost": "Costo",
        "chart.axis.price": "Precio",
        "chart.axis.wage": "Salario",
        "chart.title.food_basket": "Tendencia del costo de la canasta alimentaria - {country}",
        "chart.title.basket_trend_role": "Tendencia del costo de {basket} - {scope} - {country}",
        "chart.title.basket_regional_role": "Costo regional de {basket} - {scope} - {period}",
        "chart.title.commodity": "Tendencias de precios de productos - {country} - {title_suffix}",
        "chart.title.exchange_rate": "Tendencia del tipo de cambio - {country}",
        "chart.title.fuel": "Precios de combustibles - {country}",
        "chart.title.livestock": "Ganado y productos animales - {country}",
        "chart.title.labour": "Mercado laboral - {country}",
        "chart.title.regional": "Costo regional de la canasta alimentaria - {period}",
        "chart.axis.currency": "{label} ({currency})",
        "chart.axis.fx": "{currency} por 1 USD",
        "chart.axis.fuel": "{currency}/litro",
        "chart.axis.unit": "{currency}/{unit}",
        "chart.axis.day": "{currency}/día",
        "chart.axis.index_first_month": "Índice (primer mes = 100)",
        "chart.axis.kg_per_wage": "kg de {staple} por día de salario",
        "chart.page_suffix": "{category} (página {page_idx}/{page_count})",
        "basket.role.primary": "Primaria",
        "basket.role.secondary": "Secundaria",
        "basket.scope.national": "Nacional",
        "basket.scope.selected_regions": "Regiones seleccionadas",
        "basket.scope.selected_regions_avg": "Promedio de las regiones seleccionadas",
        "basket.scope.selected_regions_named": "Regiones seleccionadas: {regions}",
        "basket.table.header.basket": "Canasta / rol",
        "basket.table.header.description": "Descripción",
        "basket.table.header.scope": "Ámbito",
        "basket.table.header.composition": "Composición",
        "commodity_category.cereals": "Cereales",
        "commodity_category.pulses": "Legumbres",
        "commodity_category.oil": "Aceite",
        "commodity_category.sugar": "Azúcar",
        "commodity_category.condiments": "Condimentos",
        "commodity_category.vegetables": "Verduras",
        "commodity_category.livestock": "Ganado",
        "commodity_category.other": "Otros",
        "ui.language": "Idioma",
        "ui.language.auto": "Auto",
        "ui.language.en": "English",
        "ui.language.fr": "Français",
        "ui.language.es": "Español",
        "ui.resolved_language": "Idioma del informe: {language_name}",
        "ui.run_id": "ID de ejecución",
        "ui.country": "País",
        "ui.time_period": "Período",
        "ui.llm_calls": "Llamadas LLM",
        "ui.warnings": "Advertencias",
        "ui.qa_review": "Revisión de calidad",
        "ui.qa_status": "Estado: {status}; intentos de corrección: {attempts}",
        "ui.qa_flag": "[{severity}] {section}: {details}",
        "ui.cache_metadata": "Metadatos de caché",
        "ui.report_sections": "Secciones del informe",
        "ui.visualizations": "Visualizaciones",
        "ui.data_statistics": "Estadísticas de datos",
        "ui.export_unavailable": "La exportación solo está disponible para ejecuciones asíncronas.",
        "ui.preparing_docx": "Preparando DOCX...",
        "ui.download_docx": "Generar y descargar DOCX",
        "ui.report_ready": "Informe listo",
        "ui.report_ready_caption": "Su informe se ha generado. Descargue el archivo de Word o visualícelo en esta página.",
        "ui.download_report": "Descargar informe (.docx)",
        "ui.view_report": "Ver informe en esta página",
        "ui.hide_report": "Ocultar vista previa del informe",
        "ui.technical_details": "Detalles técnicos",
        "ui.export_error": "No se pudo preparar el archivo de Word. Aún puede ver el informe a continuación.",
        "ui.retry_export": "Reintentar la preparación de la descarga",
        "live.price_data.title": "Datos de precios",
        "live.price_data.summary": "{rows} fila(s) de precios recuperada(s) para {country} ({period}) desde la caché y reposiciones dirigidas.",
        "live.price_data.mock": "Los datos simulados están habilitados para esta ejecución; no se leyeron filas de precios.",
        "live.seerist.title": "Documentos Seerist",
        "live.reliefweb.title": "Documentos ReliefWeb",
        "live.docs.summary": "{count} documentos de {source} recuperados.",
        "live.docs.unavailable": "Recuperación de {source} no disponible: {error}",
        "warning.partial_basket": "La canasta alimentaria de {period} se basa en {latest_count} de {selected_count} productos seleccionados con datos del mes objetivo ({latest_names}). Componentes faltantes del mes objetivo: {missing_names}.",
        "warning.skip_exchange_usd": "Se omitió la sección Análisis del tipo de cambio porque la moneda del informe es USD (no hay par cambiario local que monitorear).",
        "warning.skip_fuel_missing": "Se omitió la sección Combustibles y energía porque no había una serie reciente de precios de combustibles de transporte.",
        "warning.skip_livestock_missing": "Se omitió la sección Ganado y productos animales porque no había una serie reciente de precios de ganado o productos animales.",
        "warning.skip_labour_missing": "Se omitió la sección Mercado laboral porque no había una serie reciente de salarios diarios.",
        "warning.skip_exchange_required": "Se omitió la sección Análisis del tipo de cambio por entradas obligatorias faltantes: {missing}.",
        "warning.skip_exchange_source": "Se omitió la sección Análisis del tipo de cambio porque no había una fuente utilizable de tipo de cambio disponible: {error}.",
        "warning.skip_fuel_error": "Se omitió la sección Combustibles y energía porque no había datos de precios de combustibles de transporte: {error}.",
        "warning.skip_livestock_error": "Se omitió la sección Ganado y productos animales porque no había datos de precios de ganado o productos animales: {error}.",
        "warning.skip_labour_error": "Se omitió la sección Mercado laboral porque no había datos de salarios diarios: {error}.",
        "warning.qa_unresolved": "La revisión automatizada terminó con {count} problema(s) alto(s)/medio(s) sin resolver. Revise los hallazgos estructurados antes de publicar.",
        "limitation.multiple_currencies_excluded": "Los precios en caché para {country} están cotizados en varias monedas; este boletín utiliza {currency} y excluye {excluded}.",
        "limitation.basket_mom_incomplete": "La canasta {role_label} ({basket_name}) tiene cobertura incompleta del mes anterior; la variación intermensual no está disponible.",
        "limitation.basket_yoy_incomplete": "La canasta {role_label} ({basket_name}) tiene cobertura incompleta de hace un año; la variación interanual no está disponible.",
        "limitation.regional_basket_omitted": "Se omitió el desglose regional de la canasta {role_label} ({basket_name}) para {region} porque faltan componentes: {missing}.",
        "limitation.module_disabled": "Se omitió la sección {module_title} porque este módulo opcional está deshabilitado en la configuración del servicio.",
        "limitation.module_lagged_one_month": "{module_title}: las últimas observaciones disponibles corresponden a {reference_month} (rezago de un mes respecto a {time_period}).",
        "limitation.panel_coverage_drop": "La cobertura de mercados monitoreados disminuyó a {target_count} mercado(s) en {time_period} (frente a {prev_count} el mes anterior y {yoy_count} un año antes); los cambios en el panel pueden afectar los promedios.",
        "limitation.extreme_price_anomaly": "Control de calidad de datos: anomalía extrema de precio en un mes para {commodity} ({details}); verifique la unidad y el registro antes de publicar.",
        "limitation.no_usable_article_text": "No había texto utilizable de artículos de contexto externo; la narrativa se redactó únicamente con evidencia cuantitativa de mercado.",
        "limitation.source_failed_continued": "La recuperación de contexto externo para {provider} falló ({diagnostic_code}); se continuó con las fuentes disponibles por decisión del analista.",
        "report.methodology_statement": "Las series mensuales de precios minoristas provienen de WFP DataBridges / PriceCache ({currency}). Los costos de las canastas alimentarias se calculan con ponderaciones bloqueadas para {period}, sin agregación entre canastas.",
        "report.acknowledged_source_failure": "La recuperación de contexto externo para {provider} falló ({diagnostic_code}) y fue aceptada por el analista para continuar con la evidencia disponible.",
    },
}

GLOSSARY: Dict[str, Dict[str, str]] = {
    "en": {
        "food basket": "food basket",
        "terms of trade": "terms of trade",
        "lean season": "lean season",
        "exchange rate": "exchange rate",
        "price bulletin": "price bulletin",
        "purchasing power": "purchasing power",
        "staple foods": "staple foods",
        "fuel prices": "fuel prices",
        "currency depreciation": "currency depreciation",
    },
    "fr": {
        "food basket": "panier alimentaire",
        "terms of trade": "termes de l'échange",
        "lean season": "période de soudure",
        "exchange rate": "taux de change",
        "price bulletin": "bulletin des prix",
        "purchasing power": "pouvoir d'achat",
        "staple foods": "denrées alimentaires de base",
        "fuel prices": "prix des carburants",
        "currency depreciation": "dépréciation de la monnaie",
    },
    "es": {
        "food basket": "canasta alimentaria",
        "terms of trade": "términos de intercambio",
        "lean season": "temporada de escasez",
        "exchange rate": "tipo de cambio",
        "price bulletin": "boletín de precios",
        "purchasing power": "poder adquisitivo",
        "staple foods": "alimentos básicos",
        "fuel prices": "precios de los combustibles",
        "currency depreciation": "depreciación de la moneda",
    },
}

_AXIS_UNIT_TRANSLATIONS: Dict[str, Dict[str, str]] = {
    "en": {
        "litre": "Litre",
        "liter": "Litre",
        "l": "L",
        "day": "day",
        "head": "Head",
        "piece": "piece",
        "gallon": "Gallon",
        "unit": "unit",
        "kg": "KG",
    },
    "fr": {
        "litre": "litre",
        "liter": "litre",
        "l": "L",
        "day": "jour",
        "head": "tête",
        "piece": "pièce",
        "gallon": "gallon",
        "unit": "unité",
        "kg": "kg",
    },
    "es": {
        "litre": "litro",
        "liter": "litro",
        "l": "L",
        "day": "día",
        "head": "cabeza",
        "piece": "unidad",
        "gallon": "galón",
        "unit": "unidad",
        "kg": "kg",
    },
}


def normalize_language(language: Optional[str], *, allow_auto: bool = False) -> str:
    candidate = str(language or "auto").strip().lower()
    allowed = set(SUPPORTED_REPORT_LANGUAGES)
    if allow_auto:
        allowed.add("auto")
    if candidate not in allowed:
        raise ValueError(f"Unsupported report language: {language}")
    return candidate


def locale_for_language(language: Optional[str]) -> str:
    lang = normalize_language(language or "en")
    return LANGUAGE_LOCALES[lang]


def resolve_report_language(country: str, requested_language: Optional[str] = "auto") -> Dict[str, str]:
    requested = normalize_language(requested_language or "auto", allow_auto=True)
    if requested != "auto":
        return {
            "language": requested,
            "locale": locale_for_language(requested),
            "language_source": "explicit",
        }

    try:
        _canonical, iso3 = resolve_country(country)
    except Exception:
        iso3 = ""

    if iso3 in FRENCH_DEFAULT_ISO3:
        language = "fr"
        source = "country_default"
    elif iso3 in SPANISH_DEFAULT_ISO3:
        language = "es"
        source = "country_default"
    else:
        language = "en"
        source = "default"

    return {
        "language": language,
        "locale": locale_for_language(language),
        "language_source": source,
    }


def t(language: Optional[str], key: str, **params: Any) -> str:
    lang = normalize_language(language or "en")
    table = STRINGS.get(lang) or STRINGS["en"]
    text = table.get(key) or STRINGS["en"].get(key)
    if text is None:
        raise KeyError(f"Missing localized string: {lang}.{key}")
    if params:
        return text.format(**params)
    return text


def glossary_text(language: Optional[str]) -> str:
    lang = normalize_language(language or "en")
    terms = GLOSSARY[lang]
    return "\n".join(f"- {source}: {target}" for source, target in terms.items())


def locale_instruction(language: Optional[str]) -> str:
    lang = normalize_language(language or "en")
    if lang == "fr":
        return (
            "Utilisez le formatage français : virgule décimale, espace pour les milliers, "
            "espace avant %, et noms de mois en français (par exemple : 2 307,0 CDF ; 1,5 % ; mai 2026)."
        )
    if lang == "es":
        return (
            "Utilice el formato español: coma decimal, punto para los miles, espacio antes de %, "
            "y nombres de meses en español (por ejemplo: 2.307,0 CDF; 1,5 %; mayo 2026)."
        )
    return (
        "Use English locale formatting: decimal point, comma for thousands, no space before %, "
        "and English month labels (for example: 2,307.0 CDF; 1.5%; May 2026)."
    )


def prompt_base_context(language: Optional[str]) -> Dict[str, str]:
    lang = normalize_language(language or "en")
    return {
        "language_name": LANGUAGE_NAMES[lang],
        "locale_instruction": locale_instruction(lang),
        "terminology_glossary": glossary_text(lang),
    }


def _clean_spaces(text: str) -> str:
    return str(text).replace("\u00a0", " ").replace("\u202f", " ")


def _to_decimal(value: Any) -> Optional[Decimal]:
    if value is None:
        return None
    try:
        if isinstance(value, Decimal):
            return value
        if isinstance(value, (int, float)):
            return Decimal(str(value))
        text = _clean_spaces(str(value)).strip()
        if not text or text.lower() in {"nan", "none", "n/a"}:
            return None
        text = text.replace(" ", "")
        if "," in text and "." in text:
            if text.rfind(",") > text.rfind("."):
                text = text.replace(".", "").replace(",", ".")
            else:
                text = text.replace(",", "")
        elif "," in text:
            parts = text.split(",")
            if len(parts[-1]) == 3 and all(part.isdigit() for part in parts):
                text = "".join(parts)
            else:
                text = text.replace(",", ".")
        return Decimal(text)
    except (InvalidOperation, ValueError):
        return None


def format_decimal_value(value: Any, language: Optional[str] = "en", *, decimals: int = 1) -> str:
    number = _to_decimal(value)
    if number is None:
        return str(value)
    fmt = "#,##0" if decimals <= 0 else "#,##0." + ("0" * decimals)
    return _clean_spaces(format_decimal(number, format=fmt, locale=locale_for_language(language)))


def format_percent_value(value: Any, language: Optional[str] = "en", *, include_arrow: bool = False) -> str:
    number = _to_decimal(value)
    if number is None:
        return "N/A"
    arrow = ""
    if include_arrow:
        if number > 0:
            arrow = "\u2191"
        elif number < 0:
            arrow = "\u2193"
    formatted = format_decimal_value(abs(number) if include_arrow else number, language, decimals=1)
    if normalize_language(language or "en") == "en":
        return f"{arrow}{formatted}%"
    return f"{arrow}{formatted} %"


def format_currency_value(
    value: Any,
    currency_code: Optional[str],
    language: Optional[str] = "en",
    *,
    decimals: int = 1,
) -> str:
    number = _to_decimal(value)
    code = str(currency_code or "LCU").strip().upper() or "LCU"
    if number is None:
        return f"{value} {code}".strip()
    fmt = "#,##0" if decimals <= 0 else "#,##0." + ("0" * decimals)
    try:
        return _clean_spaces(
            format_currency(
                number,
                code,
                format=f"{fmt} \u00a4\u00a4",
                currency_digits=False,
                locale=locale_for_language(language),
            )
        )
    except Exception:
        return f"{format_decimal_value(number, language, decimals=decimals)} {code}"


def format_month_label(value: Any, language: Optional[str] = "en", *, width: str = "wide") -> str:
    if value in (None, ""):
        return ""
    try:
        if isinstance(value, pd.Timestamp):
            dt = value.to_pydatetime().date()
        elif isinstance(value, datetime):
            dt = value.date()
        elif isinstance(value, date):
            dt = value
        else:
            text = str(value).strip()
            if re.match(r"^\d{4}-\d{2}$", text):
                text = f"{text}-01"
            dt = pd.to_datetime(text, errors="raise").date()
        pattern = "MMM y" if width == "abbrev" else "MMMM y"
        return _clean_spaces(format_date(dt, format=pattern, locale=locale_for_language(language)))
    except Exception:
        return str(value)


def localize_axis_label(axis_label: Any, language: Optional[str] = "en") -> str:
    text = str(axis_label or "").strip()
    if not text:
        return text
    lang = normalize_language(language or "en")
    if text == "Index (first month = 100)":
        return t(lang, "chart.axis.index_first_month")
    m = re.match(r"^kg of (.+) per day's wage$", text, flags=re.IGNORECASE)
    if m:
        return t(lang, "chart.axis.kg_per_wage", staple=m.group(1))
    m = re.match(r"^([A-Z]{3})/(.+)$", text)
    if m:
        currency, raw_unit = m.group(1), m.group(2).strip()
        unit_key = raw_unit.lower()
        translated = _AXIS_UNIT_TRANSLATIONS.get(lang, {}).get(unit_key)
        if translated is not None:
            return t(lang, "chart.axis.unit", currency=currency, unit=translated)
        return t(lang, "chart.axis.unit", currency=currency, unit=raw_unit)
    return text


def _shield(text: str, patterns: Iterable[str], protected: List[str]) -> str:
    def repl(match: re.Match[str]) -> str:
        protected.append(match.group(0))
        return f"@@MM_PROTECTED_{len(protected) - 1}@@"

    out = text
    for pattern in patterns:
        out = re.sub(pattern, repl, out)
    return out


def _restore(text: str, protected: List[str]) -> str:
    out = text
    for idx, value in enumerate(protected):
        out = out.replace(f"@@MM_PROTECTED_{idx}@@", value)
    return out


def _reformat_number_preserving_precision(raw_num: str, lang: str) -> Optional[str]:
    """Reformat decimal & thousands separators for `fr`/`es` WITHOUT rounding or changing digit count."""
    cleaned = _clean_spaces(raw_num).strip()
    if not cleaned:
        return None
    sign = ""
    if cleaned[0] in "+-":
        sign = cleaned[0]
        cleaned = cleaned[1:].strip()
    compact = cleaned.replace(" ", "")
    if not compact:
        return None

    int_part = ""
    frac_part = ""
    if "," in compact and "." in compact:
        if compact.rfind(",") > compact.rfind("."):
            # European 1.234,56
            int_part, frac_part = compact.rsplit(",", 1)
            int_part = int_part.replace(".", "")
        else:
            # English 1,234.56
            int_part, frac_part = compact.rsplit(".", 1)
            int_part = int_part.replace(",", "")
    elif "," in compact:
        parts = compact.split(",")
        if len(parts) > 1 and all(p.isdigit() for p in parts) and all(len(p) == 3 for p in parts[1:]):
            int_part = "".join(parts)
        elif len(parts) == 2 and parts[0].isdigit() and parts[1].isdigit():
            int_part, frac_part = parts[0], parts[1]
        else:
            return None
    elif "." in compact:
        parts = compact.split(".")
        if len(parts) > 2 and all(p.isdigit() for p in parts) and all(len(p) == 3 for p in parts[1:]):
            int_part = "".join(parts)
        elif len(parts) == 2 and parts[0].isdigit() and parts[1].isdigit():
            int_part, frac_part = parts[0], parts[1]
        else:
            return None
    else:
        if not compact.isdigit():
            return None
        int_part = compact

    if not int_part.isdigit() or (frac_part and not frac_part.isdigit()):
        return None

    thousands_sep = " " if lang == "fr" else "."
    if len(int_part) >= 4:
        rev_groups = [int_part[max(i - 3, 0) : i] for i in range(len(int_part), 0, -3)]
        grouped_int = thousands_sep.join(reversed(rev_groups))
    else:
        grouped_int = int_part

    if frac_part:
        return f"{sign}{grouped_int},{frac_part}"
    return f"{sign}{grouped_int}"


def normalize_generated_text(
    text: Any,
    language: Optional[str] = "en",
    *,
    reference_titles: Optional[Iterable[str]] = None,
    protected_phrases: Optional[Iterable[str]] = None,
) -> Tuple[str, List[str]]:
    """Normalize decimal/thousands separators for `fr`/`es` WITHOUT rounding or mutating protected phrases."""
    lang = normalize_language(language or "en")
    value = str(text or "")
    if lang == "en" or not value:
        return value, []

    warnings: List[str] = []
    protected: List[str] = []
    try:
        patterns = [
            r"https?://\S+",
            r"\[INSERT GRAPH:\s*[A-Za-z0-9_\-]+\s*\]",
            r"\[[A-Za-z0-9_\-:.]+\]",
            r"\b\d{4}-\d{2}-\d{2}\b",
            r"\b\d{4}-\d{2}\b",
            r"\b(?:19|20)\d{2}\b",
        ]
        work = _shield(value, patterns, protected)
        all_protected = sorted(
            {
                str(item).strip()
                for item in (*(reference_titles or ()), *(protected_phrases or ()))
                if str(item or "").strip()
            },
            key=len,
            reverse=True,
        )
        for phrase in all_protected:
            if phrase in work:
                protected.append(phrase)
                work = work.replace(phrase, f"@@MM_PROTECTED_{len(protected) - 1}@@")

        def pct_repl(match: re.Match[str]) -> str:
            reformatted = _reformat_number_preserving_precision(match.group("number"), lang)
            if reformatted is None:
                return match.group(0)
            protected.append(f"{reformatted} %")
            return f"@@MM_PROTECTED_{len(protected) - 1}@@"

        work = re.sub(
            r"(?<![\w@])(?P<number>[+-]?\d+(?:[.,]\d+)?)\s*%",
            pct_repl,
            work,
        )

        def currency_repl(match: re.Match[str]) -> str:
            reformatted = _reformat_number_preserving_precision(match.group("number"), lang)
            code = match.group("code")
            if reformatted is None:
                return match.group(0)
            protected.append(f"{reformatted} {code}")
            return f"@@MM_PROTECTED_{len(protected) - 1}@@"

        work = re.sub(
            r"(?<![\w@])(?P<number>[+-]?\d[\d\s,\.]*\d|[+-]?\d)\s+(?P<code>[A-Z]{3})(?![A-Z])",
            currency_repl,
            work,
        )

        def decimal_repl(match: re.Match[str]) -> str:
            reformatted = _reformat_number_preserving_precision(match.group("number"), lang)
            if reformatted is None:
                return match.group(0)
            return reformatted

        work = re.sub(
            r"(?<![\w@.,])(?P<number>[+-]?(?:\d{1,3}(?:[,.]\d{3})+(?:[,.]\d+)?|\d+[,.]\d+))(?![\w@.,])",
            decimal_repl,
            work,
        )

        return _restore(work, protected), warnings
    except Exception as exc:
        logger.warning("Generated text normalization failed: %s", exc)
        warnings.append(f"Localization normalization failed: {exc}")
        return value, warnings
