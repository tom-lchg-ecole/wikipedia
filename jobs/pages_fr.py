import sys
from operator import add


def articles(lignes):
    for ligne in lignes:
        champs = ligne.split()
        if len(champs) != 4:
            continue
        projet, titre, vues, _ = champs
        if projet in {"fr", "fr.m"} and titre != "-" and ":" not in titre:
            yield titre, int(vues)


def par_longueur(article):
    titre, vues = article
    return titre.count("_") + 1, (1, vues)


def cumuler(a, b):
    return a[0] + b[0], a[1] + b[1]


if __name__ == "__main__":
    if len(sys.argv) != 2 or len(sys.argv[1]) != 8 or not sys.argv[1].isdigit():
        sys.exit("Usage : pages_fr.py AAAAMMJJ")

    from pyspark import SparkContext

    jour = sys.argv[1]
    with SparkContext(appName=f"Wikipédia FR {jour}") as sc:
        sc.setLogLevel("WARN")
        lignes = sc.textFile(f"/work/data/pageviews/{jour}/*.gz")
        pages = lignes.mapPartitions(articles).reduceByKey(add).cache()

        # Chaque titre compte une seule fois après la fusion mobile et desktop.
        groupes = sorted(pages.map(par_longueur).reduceByKey(cumuler).collect())
        classement = pages.takeOrdered(10, key=lambda p: (-p[1], p[0]))

        print("Q1 - Pages distinctes :", sum(n for _, (n, _) in groupes))
        print("Q2 - Vues totales :", sum(v for _, (_, v) in groupes))
        print("Q3 - Articles les plus vus")
        for rang, (titre, vues) in enumerate(classement, 1):
            print(f"{rang}. {titre} : {vues}")
        print("Q4 - Vues par nombre de mots du titre")
        for longueur, (_, vues) in groupes:
            print(f"{longueur} mot(s) : {vues}")
