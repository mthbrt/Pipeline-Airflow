"""Branche dégradée, mail simulé et gestion des échecs (statuts DÉGRADÉ et KO)."""
import os

from utils.base import executer_sql
from utils.config import DERNIER_EXCEL
from utils.journal import log, maintenant


def alerte_api_down(ds):
    """Branche dégradée : on journalise, on alerte et on renvoie le dernier Excel valide."""
    executer_sql("UPDATE runs SET statut = 'DÉGRADÉ', fin = :fin WHERE date_donnees = :ds", fin=maintenant(), ds=ds)
    if not os.path.exists(DERNIER_EXCEL):
        raise FileNotFoundError("Aucun Excel précédent à envoyer : lancer d'abord un run normal")
    log.error(f"MODE DÉGRADÉ {ds} | données non à jour, envoi du dernier Excel valide")


def simuler_mail(sujet):
    """Remplace l'EmailOperator tant que le compte SEL n'est pas configuré (ENVOI_MAIL=0)."""
    log.info(f"MAIL NON ENVOYÉ (ENVOI_MAIL=0) | sujet : {sujet} | pièce jointe : {DERNIER_EXCEL}")


def echec(context):
    """on_failure_callback : le run passe en KO (KPI 5)."""
    executer_sql("UPDATE runs SET statut = 'KO', fin = :fin WHERE date_donnees = :ds",
                 fin=maintenant(), ds=context["ds"])
