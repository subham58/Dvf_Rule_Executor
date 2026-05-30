"""
Send Mail with reports
"""
import os
from typing import List, Dict
import socket
import smtplib
import threading
from dotenv import load_dotenv
from email.mime.multipart import MIMEMultipart
from email.mime.application import MIMEApplication
from email.mime.text import MIMEText
from email.utils import formatdate
from dvf_comparator.server.internals.logger import log as logger

# Set default timeout for all sockets
socket.setdefaulttimeout(30)
# Load environment variables from .env file
load_dotenv()


def send_email(
    subject,
    body,
    recipients,
    attachments: List[Dict[str, bytes]],
    email_smtp_server,
    email_smtp_port,
    email_from_address,
):
    """
    Trigger mail (with timeout-safe threading)
    """

    logger.info("Email Recipients: %s", recipients)

    result = {"status": None}
    email_address = os.getenv("DQA_ADDR")
    email_password = os.getenv("DQA_PASSWORD")

    def _send():
        try:
            msg = MIMEMultipart()
            msg["From"] = email_from_address
            msg["To"] = ",".join(recipients)
            msg["Date"] = formatdate(localtime=True)
            msg["Subject"] = subject
            msg.attach(MIMEText(body, "html"))

            for attach in attachments:
                logger.info("Attaching file: %s", attach['filename'])
                part = MIMEApplication(attach["data"])
                part.add_header(
                    "Content-Disposition",
                    "attachment",
                    filename=attach["filename"]
                )
                msg.attach(part)

            logger.info("SMTP configuration")
            server = smtplib.SMTP(
                email_smtp_server, email_smtp_port, timeout=30
            )
            logger.info("Starting TLS...")
            server.starttls()
            logger.info("SMTP login...")
            server.login(email_address, email_password)
            logger.info("Sending mail...")
            failed_recipients = server.sendmail(
                email_from_address, recipients, msg.as_string()
            )
            server.quit()

            if failed_recipients:
                logger.error("Email sending failed for: %s", failed_recipients)
                result["status"] = "Sending Failed"
            else:
                logger.info("Email sent successfully.")
                result["status"] = "Email sent successfully"
        except (smtplib.SMTPException, OSError) as e:
            logger.error("Email sending failed: %s", str(e))
            result["status"] = "Sending Failed"

    # Run email send in a separate thread
    thread = threading.Thread(target=_send)
    thread.start()
    thread.join(timeout=20)

    if thread.is_alive():
        logger.error("Email sending timed out")
        return "Sending Failed: Timeout"
    return result["status"]
