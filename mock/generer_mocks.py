"""Génère les réponses JSON simulées de l'API Judilibre (MODE=mock).

Les décisions sont FICTIVES (identifiants « mock-… », ECLI contenant « MOCK »).
Elles reprennent seulement la structure de la réponse de GET /export.

    python mock/generer_mocks.py

- 2026-11-09 → 2026-12-07 : historique (sert au taux de cassation sur 30 jours).
- 2026-12-08 : jour de démo, avec des anomalies volontaires :
    * une date au format JJ/MM/AAAA (doit être normalisée, pas rejetée),
    * une date invalide              -> quarantaine,
    * une décision de la chambre sociale (hors périmètre) -> quarantaine,
    * la même décision présente deux fois dans le lot -> dédupliquée.
- 2026-12-09 : jour normal (sert après la démo de panne).
- 2026-12-10 : l'API annonce plus de décisions qu'elle n'en renvoie
  (complétude < 100 %, contrôle d'extraction en warning).
- Week-ends : pas d'audience, donc pas de fichier (l'API renvoie 0 décision).
"""
import json
import random
from datetime import date, timedelta
from pathlib import Path

DOSSIER = Path(__file__).resolve().parent
ALEA = random.Random(2026)

SUJETS = {
    "civ2": [
        ("Assurance automobile", "Loi du 5 juillet 1985",
         "La faute de la victime conductrice limite ou exclut son indemnisation ; les juges du fond "
         "doivent apprécier cette faute en faisant abstraction du comportement de l'autre conducteur."),
        ("Assurance de responsabilité", "Action directe",
         "L'action directe de la victime contre l'assureur du responsable se prescrit par le même délai "
         "que son action contre le responsable et peut être exercée tant que l'assureur reste exposé."),
        ("Accident de la circulation", "Implication du véhicule",
         "Est impliqué au sens de l'article 1er de la loi du 5 juillet 1985 tout véhicule terrestre à "
         "moteur qui est intervenu, à quelque titre que ce soit, dans la survenance de l'accident."),
        ("Assurance multirisque habitation", "Exclusion de garantie",
         "Une clause d'exclusion n'est formelle et limitée que si elle permet à l'assuré de connaître "
         "exactement l'étendue de la garantie ; à défaut, elle doit être réputée non écrite."),
        ("Fonds de garantie", "Indemnisation des victimes",
         "Le Fonds de garantie des assurances obligatoires n'intervient qu'à titre subsidiaire, lorsque "
         "le responsable est inconnu ou n'est pas assuré."),
        ("Préjudice corporel", "Nomenclature Dintilhac",
         "Le préjudice d'agrément répare l'impossibilité pour la victime de pratiquer régulièrement une "
         "activité spécifique sportive ou de loisirs antérieure au dommage."),
    ],
    "civ1": [
        ("Contrat", "Obligation d'information",
         "Il incombe au professionnel de rapporter la preuve qu'il a exécuté son obligation "
         "d'information et de conseil à l'égard de son cocontractant."),
        ("Contrat d'assurance", "Fausse déclaration intentionnelle",
         "La nullité pour fausse déclaration intentionnelle suppose que l'assureur établisse que la "
         "réponse inexacte a été apportée à une question précise posée lors de la conclusion du contrat."),
        ("Clauses abusives", "Contrat de consommation",
         "Le juge est tenu d'examiner d'office le caractère abusif d'une clause dès qu'il dispose des "
         "éléments de droit et de fait nécessaires à cet effet."),
        ("Contrat de prêt", "Assurance emprunteur",
         "Le banquier qui propose à son client d'adhérer à une assurance de groupe doit l'éclairer sur "
         "l'adéquation des risques couverts à sa situation personnelle."),
        ("Responsabilité contractuelle", "Force majeure",
         "L'événement présentant un caractère imprévisible lors de la conclusion du contrat et "
         "irrésistible lors de son exécution est constitutif d'un cas de force majeure."),
        ("Prescription", "Point de départ",
         "Le délai de prescription de l'action en responsabilité court à compter de la réalisation du "
         "dommage ou de la date à laquelle il est révélé à la victime."),
    ],
}

JURIDICTIONS_ATTAQUEES = ["Cour d'appel de Paris", "Cour d'appel de Rennes", "Cour d'appel de Lyon",
                          "Cour d'appel de Bordeaux", "Cour d'appel de Poitiers", "Cour d'appel d'Aix-en-Provence"]


def solution(chambre):
    tirage = ALEA.random()
    seuil_cassation = 0.38 if chambre == "civ2" else 0.30
    if tirage < seuil_cassation:
        return "cassation"
    if tirage < 0.90:
        return "rejet"
    return ALEA.choice(["irrecevabilite", "qpc", "rabat"])


def decision(jour, compteur, chambre):
    theme, sous_theme, sommaire = ALEA.choice(SUJETS[chambre])
    sol = solution(chambre)
    publication = ["b"] if ALEA.random() < 0.18 else ["n"]
    numero = f"{jour.year % 100}-{ALEA.randint(10, 24)}.{ALEA.randint(100, 999)}"
    code = "C1" if chambre == "civ1" else "C2"
    attaque = jour - timedelta(days=ALEA.randint(300, 900))
    return {
        "id": f"mock-{jour:%Y%m%d}-{compteur:03d}",
        "source": "dila",
        "jurisdiction": "cc",
        "chamber": chambre,
        "number": numero,
        "numbers": [numero],
        "ecli": f"ECLI:FR:CCASS:{jour.year}:{code}MOCK{compteur:04d}",
        "formation": ALEA.choice(["f", "fs", "fp"]),
        "publication": publication,
        "decision_date": jour.isoformat(),
        "update_date": jour.isoformat(),
        "type": "arret",
        "solution": sol,
        "summary": f"{theme} - {sous_theme} - {sommaire} [décision fictive, données de test]",
        "themes": [theme, sous_theme],
        "contested": {
            "date": attaque.isoformat(),
            "title": f"{ALEA.choice(JURIDICTIONS_ATTAQUEES)}, {attaque:%d/%m/%Y}",
        },
        # Champ volumineux renvoyé par l'API : il sera retiré dès l'extraction (minimisation).
        "text": "TEXTE INTÉGRAL FICTIF " * 50,
    }


def lot(jour, nombre):
    return [decision(jour, i, ALEA.choice(["civ1", "civ2"])) for i in range(1, nombre + 1)]


def reponse(jour, resultats, total=None):
    return {
        "batch": 0, "batch_size": 1000, "took": ALEA.randint(20, 90),
        "query": {"jurisdiction": ["cc"], "chamber": ["civ1", "civ2"],
                  "date_start": jour.isoformat(), "date_end": jour.isoformat(), "date_type": "creation"},
        "total": len(resultats) if total is None else total,
        "previous_batch": None, "next_batch": None,
        "results": resultats,
    }


def ecrire(jour, contenu):
    chemin = DOSSIER / f"export_{jour.isoformat()}.json"
    chemin.write_text(json.dumps(contenu, ensure_ascii=False, indent=1), encoding="utf-8")


def main():
    for ancien in DOSSIER.glob("export_*.json"):
        ancien.unlink()

    jour = date(2026, 11, 9)
    while jour <= date(2026, 12, 10):
        if jour.weekday() < 5:  # pas d'audience le week-end
            if jour == date(2026, 12, 8):
                resultats = lot(jour, 16)
                resultats[0]["publication"] = ["b"]
                resultats[1]["publication"] = ["b", "r"]
                resultats[2]["decision_date"] = jour.strftime("%d/%m/%Y")   # à normaliser
                resultats[3]["decision_date"] = "2026-13-45"                 # invalide
                resultats[4]["chamber"] = "soc"                              # hors périmètre
                resultats.append(dict(resultats[5]))                          # doublon dans le lot
                ecrire(jour, reponse(jour, resultats))
            elif jour == date(2026, 12, 10):
                resultats = lot(jour, 9)
                ecrire(jour, reponse(jour, resultats, total=12))
            else:
                ecrire(jour, reponse(jour, lot(jour, ALEA.randint(4, 12))))
        jour += timedelta(days=1)

    (DOSSIER / "healthcheck.json").write_text(json.dumps({"status": "disponible"}), encoding="utf-8")
    (DOSSIER / "no_data.json").write_text(json.dumps(reponse(date(2026, 12, 6), [])), encoding="utf-8")
    print(f"Fichiers mock écrits dans {DOSSIER}")


if __name__ == "__main__":
    main()
