export const LANGUAGE_NAMES: Record<string, string> = {
  en: "English",
  fr: "Français",
  es: "Español",
};

const UI_STRINGS: Record<string, Record<string, string>> = {
  en: {
    "ui.language": "Report language",
    "ui.language.auto": "Country default (automatic)",
    "ui.language.en": "English",
    "ui.language.fr": "French (Français)",
    "ui.language.es": "Spanish (Español)",
    "ui.report_ready": "Report ready",
    "ui.report_ready_caption":
      "Your report has been generated. Download the Word file or preview it on this page.",
    "ui.preparing_docx": "Preparing your download…",
    "ui.download_report": "Download report (.docx)",
    "ui.view_report": "View report on this page",
    "ui.hide_report": "Hide report preview",
    "ui.technical_details": "Technical details",
    "ui.export_error":
      "The Word file could not be prepared. You can still preview the report below.",
    "ui.retry_export": "Retry preparing download",
    "ui.warnings": "Warnings",
    "ui.qa_review": "Quality assurance review",
    "ui.data_statistics": "Data statistics",
  },
  fr: {
    "ui.report_ready": "Rapport prêt",
    "ui.report_ready_caption":
      "Votre rapport a été généré. Téléchargez le fichier Word ou prévisualisez-le sur cette page.",
    "ui.preparing_docx": "Préparation du téléchargement…",
    "ui.download_report": "Télécharger le rapport (.docx)",
    "ui.view_report": "Afficher le rapport sur cette page",
    "ui.hide_report": "Masquer l'aperçu du rapport",
    "ui.technical_details": "Détails techniques",
    "ui.export_error":
      "Le fichier Word n'a pas pu être préparé. Vous pouvez toujours consulter l'aperçu ci-dessous.",
    "ui.retry_export": "Réessayer le téléchargement",
    "ui.warnings": "Avertissements",
    "ui.qa_review": "Revue d'assurance qualité",
    "ui.data_statistics": "Statistiques des données",
  },
  es: {
    "ui.report_ready": "Informe listo",
    "ui.report_ready_caption":
      "Su informe ha sido generado. Descargue el archivo Word o previsualícelo en esta página.",
    "ui.preparing_docx": "Preparando la descarga…",
    "ui.download_report": "Descargar informe (.docx)",
    "ui.view_report": "Ver informe en esta página",
    "ui.hide_report": "Ocultar vista previa del informe",
    "ui.technical_details": "Detalles técnicos",
    "ui.export_error":
      "No se pudo preparar el archivo Word. Aún puede previsualizar el informe abajo.",
    "ui.retry_export": "Reintentar descarga",
    "ui.warnings": "Advertencias",
    "ui.qa_review": "Revisión de control de calidad",
    "ui.data_statistics": "Estadísticas de datos",
  },
};

export function tUi(lang: string, key: string): string {
  return UI_STRINGS[lang]?.[key] ?? UI_STRINGS.en[key] ?? key;
}
