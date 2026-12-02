"""KPI et fichier Excel envoyé aux juristes (3 onglets).

- « Synthèse »           : KPI 1 à 3 pour les juristes + liste « à lire en priorité ».
- « Décisions du jour »  : le détail, décisions publiées au Bulletin en tête.
- « Rapport du run »     : KPI 4 (complétude) et 5 (statut du run) + historique.
"""
import html
import shutil
from pathlib import Path

import pandas as pd
from openpyxl import Workbook, load_workbook
from openpyxl.styles import Alignment, Font, PatternFill
from openpyxl.utils import get_column_letter
from sqlalchemy import text

from . import config, etl, runs

GRAS = Font(bold=True)
TITRE = Font(bold=True, size=14)
ENTETE = PatternFill("solid", fgColor="DDE6F0")
ALERTE = PatternFill("solid", fgColor="F8D7DA")
LIBELLES_STATUT = {"OK": "OK", "DEGRADE": "DÉGRADÉ", "KO": "KO", "EN_COURS": "EN COURS"}


# ================================================================== KPI
def kpis(engine, ds):
    with engine.begin() as conn:
        etl.creer_tables(conn)
        jour = pd.read_sql(text(
            "SELECT * FROM decisions WHERE date_export = :ds "
            "ORDER BY bulletin DESC, chambre, date_decision, numero"), conn, params={"ds": ds})
        trente_jours = pd.read_sql(text(
            "SELECT chambre, "
            "SUM(CASE WHEN solution = 'cassation' THEN 1 ELSE 0 END) AS cassations, "
            "SUM(CASE WHEN solution = 'rejet' THEN 1 ELSE 0 END) AS rejets "
            "FROM decisions WHERE date_decision BETWEEN date(:ds, '-29 days') AND :ds "
            "GROUP BY chambre"), conn, params={"ds": ds})

    lignes = []
    for code, libelle in config.CHAMBRES.items():
        du_jour = jour[jour["chambre"] == code]
        t = trente_jours[trente_jours["chambre"] == code]
        cass = int(t["cassations"].sum()) if not t.empty else 0
        rej = int(t["rejets"].sum()) if not t.empty else 0
        lignes.append({
            "Chambre": libelle,
            "Décisions du jour": len(du_jour),
            "dont publiées au Bulletin": int(du_jour["bulletin"].sum()) if not du_jour.empty else 0,
            "Cassations (30 j)": cass,
            "Rejets (30 j)": rej,
            "Taux de cassation (30 j)": cass / (cass + rej) if cass + rej else None,
        })
    synthese = pd.DataFrame(lignes)
    total = synthese.drop(columns=["Chambre", "Taux de cassation (30 j)"]).sum()
    denom = total["Cassations (30 j)"] + total["Rejets (30 j)"]
    synthese.loc[len(synthese)] = {
        "Chambre": "Total", **total.to_dict(),
        "Taux de cassation (30 j)": total["Cassations (30 j)"] / denom if denom else None,
    }
    return synthese, jour


def indicateurs_run(run, ext=None, tra=None, loa=None):
    """KPI 4 (complétude) et 5 (statut) sous forme de liste (libellé, valeur)."""
    ext, tra, loa = ext or {}, tra or {}, loa or {}
    total = ext.get("total_api")
    extraites = ext.get("extraites")
    chargees = (loa.get("inserees", 0) + loa.get("doublons_evites", 0)) if loa else None
    completude = None
    if total is not None and chargees is not None:
        completude = chargees / total if total else 1.0
    rapprochement = None
    if extraites is not None and tra and chargees is not None:
        ecart = extraites - (chargees + tra.get("quarantaine", 0) + tra.get("doublons_lot", 0))
        rapprochement = "OK" if ecart == 0 else f"ÉCART de {ecart} ligne(s)"
    return completude, [
        ("Identifiant du run", run.get("run_id")),
        ("Date des données", run.get("date_donnees")),
        ("Mode", run.get("mode")),
        ("Statut", LIBELLES_STATUT.get(run.get("statut"), run.get("statut"))),
        ("Début (UTC)", run.get("debut")),
        ("Fin (UTC)", run.get("fin")),
        ("Durée (s)", run.get("duree_s")),
        ("Nombre de retries", run.get("retries")),
        ("Total annoncé par l'API", total),
        ("Décisions extraites", extraites),
        ("Mises en quarantaine", tra.get("quarantaine")),
        ("Doublons dans le lot", tra.get("doublons_lot")),
        ("Insérées (nouvelles)", loa.get("inserees")),
        ("Déjà présentes (doublons évités)", loa.get("doublons_evites")),
        ("Lignes en base avant / après",
         f"{loa['avant']} / {loa['apres']}" if loa else None),
        ("Complétude (chargées / annoncées)", completude),
        ("Rapprochement extraites = chargées + quarantaine + doublons", rapprochement),
        ("Empreinte SHA-256 du staging", ext.get("sha256_staging")),
        ("Message", run.get("message")),
    ]


# ========================================================== Écriture Excel
def _ecrire_table(ws, df, ligne, titre=None, formats=None):
    formats = formats or {}
    if titre:
        ws.cell(row=ligne, column=1, value=titre).font = GRAS
        ligne += 1
    for j, nom in enumerate(df.columns, start=1):
        cellule = ws.cell(row=ligne, column=j, value=nom)
        cellule.font, cellule.fill = GRAS, ENTETE
    for i, enregistrement in enumerate(df.itertuples(index=False), start=ligne + 1):
        for j, (nom, valeur) in enumerate(zip(df.columns, enregistrement), start=1):
            if pd.isna(valeur) if not isinstance(valeur, (list, dict)) else False:
                valeur = None
            elif hasattr(valeur, "item"):
                valeur = valeur.item()
            cellule = ws.cell(row=i, column=j, value=valeur)
            if nom in formats:
                cellule.number_format = formats[nom]
            if nom == "Lien" and valeur:
                cellule.hyperlink, cellule.style = valeur, "Hyperlink"
    return ligne + len(df) + 2


def _largeurs(ws, largeurs):
    for j, largeur in enumerate(largeurs, start=1):
        ws.column_dimensions[get_column_letter(j)].width = largeur


def _onglet_rapport(wb, indicateurs, historique):
    ws = wb.create_sheet("Rapport du run")
    ws.cell(row=1, column=1, value="Rapport du run - fiabilité du pipeline").font = TITRE
    ligne = 3
    for libelle, valeur in indicateurs:
        ws.cell(row=ligne, column=1, value=libelle).font = GRAS
        cellule = ws.cell(row=ligne, column=2, value=valeur)
        if libelle.startswith("Complétude") and valeur is not None:
            cellule.number_format = "0.0%"
        if libelle == "Statut" and valeur in ("DÉGRADÉ", "KO"):
            cellule.fill = ALERTE
        ligne += 1
    if historique:
        hist = pd.DataFrame(historique).rename(columns={
            "date_donnees": "Date des données", "statut": "Statut", "duree_s": "Durée (s)",
            "retries": "Retries", "total_api": "Annoncées", "inserees": "Insérées",
            "doublons_evites": "Doublons évités", "completude": "Complétude",
            "message": "Message"})
        hist["Statut"] = hist["Statut"].map(lambda s: LIBELLES_STATUT.get(s, s))
        _ecrire_table(ws, hist, ligne + 1, "Historique des derniers runs",
                      {"Complétude": "0.0%"})
    _largeurs(ws, [52, 70, 12, 10, 12, 10, 16, 12, 50])


def construire_excel(engine, ds, run, ext, tra, loa, output_dir=None):
    """Écrit output/veille_juri_<ds>.xlsx et renvoie (chemin, empreinte, infos)."""
    output_dir = output_dir or config.OUTPUT_DIR
    output_dir.mkdir(parents=True, exist_ok=True)
    chemin = output_dir / f"veille_juri_{ds}.xlsx"
    synthese, jour = kpis(engine, ds)
    completude, indicateurs = indicateurs_run(run, ext, tra, loa)

    decisions = pd.DataFrame({
        "À lire en priorité": jour["bulletin"].map(lambda b: "Oui (Bulletin)" if b else ""),
        "Chambre": jour["chambre_libelle"],
        "Date": jour["date_decision"],
        "N° de pourvoi": jour["numero"],
        "Solution": jour["solution"],
        "Formation": jour["formation"],
        "Sommaire": jour["sommaire"],
        "Thèmes": jour["themes"],
        "Décision attaquée": jour["decision_attaquee"],
        "ECLI": jour["ecli"],
        "Lien": jour["url"],
    })
    prioritaires = decisions[decisions["À lire en priorité"] != ""].drop(
        columns=["À lire en priorité", "Formation", "Thèmes", "ECLI"])

    with pd.ExcelWriter(chemin, engine="openpyxl") as writer:
        wb = writer.book
        ws = wb.create_sheet("Synthèse")
        ws.cell(row=1, column=1, value=f"Veille jurisprudentielle - décisions du {ds}").font = TITRE
        ws.cell(row=2, column=1, value="Cour de cassation : 1re et 2e chambres civiles. "
                "Taux de cassation = cassations / (cassations + rejets) sur 30 jours glissants."
                + (" DONNÉES FICTIVES (mode mock) : pas de lien vers courdecassation.fr."
                   if run.get("mode") == "mock" else ""))
        ligne = _ecrire_table(ws, synthese, 4, "Décisions du jour par chambre",
                              {"Taux de cassation (30 j)": "0.0%"})
        titre = f"À lire en priorité : {len(prioritaires)} décision(s) publiée(s) au Bulletin"
        if prioritaires.empty:
            ws.cell(row=ligne, column=1, value=titre).font = GRAS
        else:
            _ecrire_table(ws, prioritaires, ligne, titre)
        _largeurs(ws, [24, 18, 26, 18, 70, 24])
        for row in ws.iter_rows(min_row=ligne):
            for cellule in row:
                cellule.alignment = Alignment(wrap_text=True, vertical="top")

        decisions.to_excel(writer, sheet_name="Décisions du jour", index=False)
        ws2 = writer.sheets["Décisions du jour"]
        for cellule in ws2[1]:
            cellule.font, cellule.fill = GRAS, ENTETE
        for row in ws2.iter_rows(min_row=2):
            for cellule in row:
                cellule.alignment = Alignment(wrap_text=True, vertical="top")
            lien = row[-1]
            if lien.value:
                lien.hyperlink, lien.style = lien.value, "Hyperlink"
        ws2.freeze_panes = "A2"
        ws2.auto_filter.ref = ws2.dimensions
        _largeurs(ws2, [16, 20, 12, 14, 12, 10, 70, 40, 34, 30, 40])

        _onglet_rapport(wb, indicateurs, runs.historique(engine))

    empreinte = etl.sha256_fichier(chemin)
    infos = {
        "excel": str(chemin),
        "sha256_excel": empreinte,
        "nb_decisions": len(jour),
        "nb_bulletin": len(prioritaires),
        "completude": completude,
        "par_chambre": synthese[["Chambre", "Décisions du jour"]].to_dict("records"),
    }
    return infos


def construire_excel_degrade(engine, ds, run, output_dir=None):
    """Mode dégradé : reprend le dernier Excel valide et ajoute un bandeau « données non à jour »."""
    output_dir = output_dir or config.OUTPUT_DIR
    output_dir.mkdir(parents=True, exist_ok=True)
    chemin = output_dir / f"veille_juri_{ds}_DEGRADE.xlsx"
    precedent = runs.dernier_run_ok(engine, ds)
    source = None

    if precedent and precedent.get("fichier_excel") and \
            Path(precedent["fichier_excel"]).exists():
        shutil.copyfile(precedent["fichier_excel"], chemin)
        wb = load_workbook(chemin)
        source = precedent["date_donnees"]
        del wb["Rapport du run"]
        ws = wb["Synthèse"]
        ws.insert_rows(1, amount=2)
    else:
        wb = Workbook()
        ws = wb.active
        ws.title = "Synthèse"

    bandeau = (f"DONNÉES NON À JOUR : l'API Judilibre était indisponible pour le {ds}. "
               + (f"Ce fichier reprend les dernières données valides (décisions du {source})."
                  if source else "Aucune donnée valide antérieure n'est disponible."))
    cellule = ws.cell(row=1, column=1, value=bandeau)
    cellule.font, cellule.fill = Font(bold=True, color="9C0006"), ALERTE
    _, indicateurs = indicateurs_run(run)
    _onglet_rapport(wb, indicateurs, runs.historique(engine))
    wb.save(chemin)
    return {"excel": str(chemin), "sha256_excel": etl.sha256_fichier(chemin), "source": source}


# ================================================================ Mails
def mail_normal(ds, infos):
    sujet = (f"Veille jurisprudentielle du {ds} : {infos['nb_decisions']} décision(s), "
             f"dont {infos['nb_bulletin']} au Bulletin")
    lignes = "".join(f"<li>{html.escape(str(c['Chambre']))} : {c['Décisions du jour']}</li>"
                     for c in infos["par_chambre"])
    completude = f"{infos['completude']:.0%}" if infos.get("completude") is not None else "n/a"
    corps = (f"<p>Bonjour,</p><p>Vous trouverez en pièce jointe la veille du {ds}.</p>"
             f"<ul>{lignes}</ul><p>Décisions à lire en priorité (Bulletin) : "
             f"<b>{infos['nb_bulletin']}</b>. Complétude du chargement : {completude}.</p>"
             f"<p style='color:#666'>Empreinte SHA-256 du fichier : {infos['sha256_excel']}</p>")
    return sujet, corps


def mail_degrade(ds, infos):
    sujet = f"[DONNÉES NON À JOUR] Veille jurisprudentielle du {ds}"
    source = infos.get("source")
    corps = (f"<p>Bonjour,</p><p><b>L'API Judilibre était indisponible ce matin.</b> "
             "Le pipeline a basculé en mode dégradé.</p>"
             + (f"<p>Le fichier joint reprend les dernières données valides, celles du "
                f"<b>{source}</b>. Les décisions du {ds} seront intégrées au prochain run réussi.</p>"
                if source else "<p>Aucune donnée valide antérieure n'est disponible.</p>")
             + f"<p style='color:#666'>Empreinte SHA-256 du fichier : {infos['sha256_excel']}</p>")
    return sujet, corps

