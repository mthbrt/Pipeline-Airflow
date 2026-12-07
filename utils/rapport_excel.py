"""Tâche build_excel : l'Excel envoyé aux juristes (3 onglets, 5 KPI)."""
import os
import shutil
from datetime import datetime

import pandas as pd
from openpyxl.styles import Alignment, Font, PatternFill

from utils.base import executer_sql, lire_sql
from utils.config import CHAMBRES, DERNIER_EXCEL, MODE, OUTPUT
from utils.journal import log, maintenant, sha256

# Mise en forme de l'Excel avec openpyxl (le moteur utilisé par pandas.to_excel)
BLEU = PatternFill("solid", fgColor="1F4E78")
BLEU_CLAIR = PatternFill("solid", fgColor="DDEBF7")
JAUNE = PatternFill("solid", fgColor="FFF2CC")
SOURCE = "Source : base Open Data de la Cour de cassation (API Judilibre)"


def en_tete(feuille, ligne):
    """Ligne d'en-tête d'un tableau : texte blanc en gras sur fond bleu."""
    for cellule in feuille[ligne]:
        if cellule.value is not None:
            cellule.font = Font(bold=True, color="FFFFFF")
            cellule.fill = BLEU
            cellule.alignment = Alignment(vertical="center", wrap_text=True)


def largeurs(feuille, colonnes):
    """Largeur de chaque colonne, ex. {"A": 50, "B": 25}."""
    for lettre, largeur in colonnes.items():
        feuille.column_dimensions[lettre].width = largeur


def build_excel(ds):
    """Tâche build_excel : Excel de 3 onglets avec les 5 KPI, mis en forme avec openpyxl."""
    executer_sql("UPDATE runs SET statut = 'OK', fin = :fin WHERE date_donnees = :ds", fin=maintenant(), ds=ds)
    jour = lire_sql("SELECT date_decision, chambre, numero, solution, bulletin, sommaire, themes, "
                    "decision_attaquee, url FROM decisions WHERE date_export = :ds "
                    "ORDER BY bulletin DESC, chambre", ds=ds)
    trente_jours = lire_sql("SELECT solution FROM decisions "
                            "WHERE date_export > date(:ds, '-30 days') AND date_export <= :ds", ds=ds)
    historique = lire_sql("SELECT date_donnees AS 'Date des données', statut AS 'Statut', "
                          "tentatives_api AS 'Tentatives API', total_api AS 'Annoncées', "
                          "extraites AS 'Reçues', quarantaine AS 'Quarantaine', "
                          "inserees AS 'Insérées', doublons_evites AS 'Doublons évités' "
                          "FROM runs ORDER BY date_donnees DESC LIMIT 10")
    run = lire_sql("SELECT * FROM runs WHERE date_donnees = :ds", ds=ds).iloc[0]

    # Onglet « Synthèse » : KPI 1 à 3, pour les juristes
    solutions = trente_jours["solution"].str.lower()
    cassations = solutions.str.startswith("cassation").sum()
    rejets = solutions.str.startswith("rejet").sum()
    taux = f"{cassations / (cassations + rejets):.0%}" if cassations + rejets else "pas de données"
    synthese = pd.DataFrame([
        ["KPI 1 - Décisions du jour, 1re chambre civile", (jour["chambre"] == "civ1").sum()],
        ["KPI 1 - Décisions du jour, 2e chambre civile", (jour["chambre"] == "civ2").sum()],
        ["KPI 2 - À lire en priorité (publiées au Bulletin)", jour["bulletin"].sum()],
        ["KPI 3 - Taux de cassation sur 30 jours", taux],
    ], columns=["Indicateur", "Valeur"])

    # Onglet « Décisions du jour »
    jour["date_decision"] = pd.to_datetime(jour["date_decision"]).dt.strftime("%d/%m/%Y")
    jour["chambre"] = jour["chambre"].map(CHAMBRES)
    jour["bulletin"] = jour["bulletin"].map({1: "OUI", 0: ""})
    jour.columns = ["Date", "Chambre", "Numéro", "Solution", "À lire en priorité", "Sommaire",
                    "Thèmes", "Décision attaquée", "Lien"]

    # Onglet « Rapport du run » : KPI 4 (complétude) et KPI 5 (statut), pour la fiabilité
    chargees = run["inserees"] + run["doublons_evites"]
    completude = chargees / run["total_api"] if run["total_api"] else 1
    duree = (datetime.fromisoformat(run["fin"]) - datetime.fromisoformat(run["debut"])).seconds
    rapport = pd.DataFrame([
        ["KPI 5 - Statut du run", run["statut"]],
        ["KPI 5 - Tentatives d'appel à l'API", run["tentatives_api"]],
        ["KPI 5 - Durée (secondes)", duree],
        ["Décisions annoncées par l'API", run["total_api"]],
        ["Décisions reçues", run["extraites"]],
        ["Mises en quarantaine", run["quarantaine"]],
        ["Doublons dans le lot", run["doublons_lot"]],
        ["Insérées (nouvelles)", run["inserees"]],
        ["Déjà en base (doublons évités)", run["doublons_evites"]],
        ["KPI 4 - Complétude (chargées / annoncées)", f"{completude:.0%}"],
    ], columns=["Indicateur", "Valeur"])

    fichier = os.path.join(OUTPUT, f"veille_juri_{ds}.xlsx")
    date_fr = datetime.fromisoformat(ds).strftime("%d/%m/%Y")
    with pd.ExcelWriter(fichier) as excel:
        # Les tableaux commencent ligne 3 (startrow=2) : titre en ligne 1
        synthese.to_excel(excel, sheet_name="Synthèse", index=False, startrow=2)
        jour.to_excel(excel, sheet_name="Décisions du jour", index=False)
        rapport.to_excel(excel, sheet_name="Rapport du run", index=False, startrow=2)
        debut_historique = len(rapport) + 6
        historique.to_excel(excel, sheet_name="Rapport du run", index=False, startrow=debut_historique)

        feuille = excel.sheets["Synthèse"]
        feuille["A1"] = f"Veille jurisprudentielle du {date_fr}"
        feuille["A1"].font = Font(bold=True, size=14, color="1F4E78")
        en_tete(feuille, 3)
        for ligne in feuille.iter_rows(min_row=4, max_row=3 + len(synthese)):
            ligne[0].fill = BLEU_CLAIR
            ligne[1].font = Font(bold=True)
            ligne[1].alignment = Alignment(horizontal="center")
        bas = 5 + len(synthese)
        if MODE == "mock":
            feuille.cell(bas, 1, "Attention : données fictives (mode mock)").font = Font(bold=True, color="C00000")
            bas += 1
        feuille.cell(bas, 1, f"{SOURCE}, extraction du {date_fr}").font = Font(italic=True, color="595959")
        largeurs(feuille, {"A": 55, "B": 18})

        feuille = excel.sheets["Décisions du jour"]
        en_tete(feuille, 1)
        largeurs(feuille, {"A": 12, "B": 20, "C": 13, "D": 22, "E": 12, "F": 70, "G": 30, "H": 30, "I": 14})
        for ligne in feuille.iter_rows(min_row=2):
            for cellule in ligne:
                cellule.alignment = Alignment(wrap_text=True, vertical="top")
                if ligne[4].value == "OUI":
                    cellule.fill = JAUNE      # décisions à lire en priorité surlignées
            lien = ligne[8]
            if lien.value:
                lien.hyperlink = lien.value
                lien.value = "Ouvrir"
                lien.font = Font(color="0563C1", underline="single")
        feuille.freeze_panes = "A2"           # l'en-tête reste visible quand on descend
        feuille.auto_filter.ref = feuille.dimensions
        feuille.cell(len(jour) + 3, 1, SOURCE).font = Font(italic=True, color="595959")

        feuille = excel.sheets["Rapport du run"]
        feuille["A1"] = f"Rapport du run du {date_fr}"
        feuille["A1"].font = Font(bold=True, size=14, color="1F4E78")
        en_tete(feuille, 3)
        statut = feuille["B4"]
        statut.font = Font(bold=True, color="FFFFFF")
        statut.fill = PatternFill("solid", fgColor="70AD47" if run["statut"] == "OK" else "C00000")
        feuille.cell(debut_historique, 1, "Historique des 10 derniers runs").font = Font(bold=True, size=12)
        en_tete(feuille, debut_historique + 1)
        largeurs(feuille, {"A": 42, "B": 14, "C": 15, "D": 12, "E": 10, "F": 13, "G": 10, "H": 16})
    shutil.copy(fichier, DERNIER_EXCEL)         # dernier Excel valide, renvoyé en mode dégradé
    log.info(f"EXCEL {ds} | {fichier} | sha256={sha256(fichier)}")
