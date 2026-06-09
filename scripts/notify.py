"""
Module de notification pour les alertes de fraude et l'envoi de rapports.

Supporte :
- Email (SMTP)
- Slack (Webhook)
- Logs Airflow
"""

import json
import logging
import smtplib
from datetime import datetime
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from email.mime.base import MIMEBase
from email import encoders

import requests

logger = logging.getLogger(__name__)


# =============================================================================
# Alertes de fraude (temps réel)
# =============================================================================

def send_fraud_alert(
    transaction_data: dict,
    fraud_probability: float,
    smtp_config: dict = None,
    slack_webhook_url: str = None,
):
    """
    Envoie une alerte de fraude multi-canal.
    
    Args:
        transaction_data: Données de la transaction frauduleuse
        fraud_probability: Probabilité de fraude (0-1)
        smtp_config: Config SMTP (host, port, user, password, recipients)
        slack_webhook_url: URL du webhook Slack
    """
    timestamp = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S UTC")
    
    # Construire le message
    message = _build_fraud_alert_message(transaction_data, fraud_probability, timestamp)
    
    # Log systématique
    logger.warning(f"🚨 FRAUDE DÉTECTÉE - Probabilité: {fraud_probability:.2%} - {message['summary']}")
    
    # Notification Email
    if smtp_config:
        try:
            _send_email(
                subject=f"🚨 Alerte Fraude - Transaction {transaction_data.get('nameOrig', 'N/A')}",
                body_html=message["html"],
                recipients=smtp_config["recipients"],
                smtp_config=smtp_config,
            )
            logger.info("Alerte email envoyée")
        except Exception as e:
            logger.error(f"Erreur envoi email : {e}")
    
    # Notification Slack
    if slack_webhook_url:
        try:
            _send_slack_message(slack_webhook_url, message["slack"])
            logger.info("Alerte Slack envoyée")
        except Exception as e:
            logger.error(f"Erreur envoi Slack : {e}")


def _build_fraud_alert_message(transaction: dict, probability: float, timestamp: str) -> dict:
    """Construit les messages d'alerte en différents formats."""
    amount = transaction.get("amount", "N/A")
    origin = transaction.get("nameOrig", "N/A")
    dest = transaction.get("nameDest", "N/A")
    tx_type = transaction.get("type", "N/A")
    
    summary = f"Montant: {amount}€ | De: {origin} → Vers: {dest} | Type: {tx_type}"
    
    html = f"""
    <html>
    <body style="font-family: Arial, sans-serif; padding: 20px;">
        <div style="background: #E63946; color: white; padding: 15px; border-radius: 8px;">
            <h2 style="margin:0;">🚨 Alerte Fraude Détectée</h2>
        </div>
        <div style="padding: 20px; border: 1px solid #ddd; margin-top: 10px; border-radius: 8px;">
            <p><strong>Date :</strong> {timestamp}</p>
            <p><strong>Probabilité de fraude :</strong> <span style="color: #E63946; font-size: 18px;">{probability:.2%}</span></p>
            <hr>
            <p><strong>Montant :</strong> {amount}€</p>
            <p><strong>Origine :</strong> {origin}</p>
            <p><strong>Destination :</strong> {dest}</p>
            <p><strong>Type :</strong> {tx_type}</p>
        </div>
        <p style="color: #888; font-size: 12px; margin-top: 20px;">
            Généré automatiquement par le pipeline Fraud Detection - Airflow
        </p>
    </body>
    </html>
    """
    
    slack = {
        "blocks": [
            {
                "type": "header",
                "text": {"type": "plain_text", "text": "🚨 Alerte Fraude Détectée"}
            },
            {
                "type": "section",
                "fields": [
                    {"type": "mrkdwn", "text": f"*Probabilité :*\n{probability:.2%}"},
                    {"type": "mrkdwn", "text": f"*Montant :*\n{amount}€"},
                    {"type": "mrkdwn", "text": f"*Origine :*\n{origin}"},
                    {"type": "mrkdwn", "text": f"*Destination :*\n{dest}"},
                ]
            },
            {
                "type": "context",
                "elements": [{"type": "mrkdwn", "text": f"📅 {timestamp}"}]
            }
        ]
    }
    
    return {"summary": summary, "html": html, "slack": slack}


# =============================================================================
# Rapport quotidien
# =============================================================================

def send_daily_report(
    report_data: dict,
    report_file_path: str = None,
    smtp_config: dict = None,
    slack_webhook_url: str = None,
):
    """
    Envoie le rapport quotidien par email et/ou Slack.
    
    Args:
        report_data: Statistiques agrégées du jour
        report_file_path: Chemin vers le fichier CSV/HTML du rapport
        smtp_config: Configuration SMTP
        slack_webhook_url: URL webhook Slack
    """
    date = report_data.get("date", datetime.utcnow().strftime("%Y-%m-%d"))
    
    html_body = _build_daily_report_html(report_data)
    
    # Email avec pièce jointe
    if smtp_config:
        try:
            _send_email(
                subject=f"📊 Rapport Fraude Quotidien - {date}",
                body_html=html_body,
                recipients=smtp_config["recipients"],
                smtp_config=smtp_config,
                attachment_path=report_file_path,
            )
            logger.info("Rapport quotidien envoyé par email")
        except Exception as e:
            logger.error(f"Erreur envoi rapport email : {e}")
    
    # Résumé Slack
    if slack_webhook_url:
        try:
            slack_msg = {
                "blocks": [
                    {
                        "type": "header",
                        "text": {"type": "plain_text", "text": f"📊 Rapport Fraude - {date}"}
                    },
                    {
                        "type": "section",
                        "fields": [
                            {"type": "mrkdwn", "text": f"*Transactions :*\n{report_data.get('total_transactions', 0):,}"},
                            {"type": "mrkdwn", "text": f"*Fraudes :*\n{report_data.get('total_frauds', 0):,}"},
                            {"type": "mrkdwn", "text": f"*Taux :*\n{report_data.get('fraud_rate', 0):.2%}"},
                            {"type": "mrkdwn", "text": f"*Montant fraudes :*\n{report_data.get('total_fraud_amount', 0):,.2f}€"},
                        ]
                    }
                ]
            }
            _send_slack_message(slack_webhook_url, slack_msg)
            logger.info("Résumé quotidien envoyé sur Slack")
        except Exception as e:
            logger.error(f"Erreur envoi Slack : {e}")


def _build_daily_report_html(data: dict) -> str:
    """Génère le contenu HTML du rapport quotidien."""
    return f"""
    <html>
    <body style="font-family: Arial, sans-serif; padding: 20px;">
        <h1 style="color: #1A1F36;">📊 Rapport Fraude Quotidien</h1>
        <p><strong>Date :</strong> {data.get('date', 'N/A')}</p>
        
        <table style="border-collapse: collapse; width: 100%; margin-top: 20px;">
            <tr style="background: #1A1F36; color: white;">
                <th style="padding: 12px; text-align: left;">Métrique</th>
                <th style="padding: 12px; text-align: right;">Valeur</th>
            </tr>
            <tr style="border-bottom: 1px solid #ddd;">
                <td style="padding: 12px;">Nombre total de transactions</td>
                <td style="padding: 12px; text-align: right;">{data.get('total_transactions', 0):,}</td>
            </tr>
            <tr style="border-bottom: 1px solid #ddd;">
                <td style="padding: 12px;">Nombre de fraudes détectées</td>
                <td style="padding: 12px; text-align: right; color: #E63946; font-weight: bold;">{data.get('total_frauds', 0):,}</td>
            </tr>
            <tr style="border-bottom: 1px solid #ddd;">
                <td style="padding: 12px;">Taux de fraude</td>
                <td style="padding: 12px; text-align: right;">{data.get('fraud_rate', 0):.2%}</td>
            </tr>
            <tr style="border-bottom: 1px solid #ddd;">
                <td style="padding: 12px;">Montant total des transactions</td>
                <td style="padding: 12px; text-align: right;">{data.get('total_amount', 0):,.2f}€</td>
            </tr>
            <tr style="border-bottom: 1px solid #ddd;">
                <td style="padding: 12px;">Montant total des fraudes</td>
                <td style="padding: 12px; text-align: right; color: #E63946; font-weight: bold;">{data.get('total_fraud_amount', 0):,.2f}€</td>
            </tr>
        </table>
        
        <p style="color: #888; font-size: 12px; margin-top: 30px;">
            Généré automatiquement par le pipeline Fraud Detection - Airflow
        </p>
    </body>
    </html>
    """


# =============================================================================
# Fonctions utilitaires d'envoi
# =============================================================================

def _send_email(
    subject: str,
    body_html: str,
    recipients: list,
    smtp_config: dict,
    attachment_path: str = None,
):
    """Envoie un email via SMTP."""
    msg = MIMEMultipart()
    msg["From"] = smtp_config["user"]
    msg["To"] = ", ".join(recipients)
    msg["Subject"] = subject
    
    msg.attach(MIMEText(body_html, "html"))
    
    # Pièce jointe optionnelle
    if attachment_path:
        with open(attachment_path, "rb") as f:
            part = MIMEBase("application", "octet-stream")
            part.set_payload(f.read())
            encoders.encode_base64(part)
            filename = attachment_path.split("/")[-1]
            part.add_header("Content-Disposition", f"attachment; filename={filename}")
            msg.attach(part)
    
    with smtplib.SMTP(smtp_config["host"], smtp_config["port"]) as server:
        server.starttls()
        server.login(smtp_config["user"], smtp_config["password"])
        server.send_message(msg)


def _send_slack_message(webhook_url: str, payload: dict):
    """Envoie un message via Slack Webhook."""
    response = requests.post(
        webhook_url,
        data=json.dumps(payload),
        headers={"Content-Type": "application/json"},
    )
    response.raise_for_status()
