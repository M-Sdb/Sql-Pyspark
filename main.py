

import sqlglot
from sqlglot import exp
from convertisseur import traduire_requete

SQL_INPUT = """
SELECT nom, age
FROM employes
WHERE age > 30
ORDER BY age
LIMIT 10
"""

DIALECT_SOURCE = "oracle"


def main():
    # sqlglot lit le SQL et construit l'AST
    ast = sqlglot.parse_one(SQL_INPUT.strip(), read=DIALECT_SOURCE)

    lignes = []

    # imports PySpark
    lignes.append("from pyspark.sql import SparkSession")
    lignes.append("from pyspark.sql.functions import (")
    lignes.append("    col, expr, min, max, sum, count, avg,")
    lignes.append("    add_months, last_day, date_sub, current_date")
    lignes.append(")")
    lignes.append("")
    lignes.append("spark = SparkSession.builder.getOrCreate()")
    lignes.append("")

    # traduit la requête principale
    lignes.append(traduire_requete(ast))

    # affiche et sauvegarde
    code = "\n".join(lignes)
    print(code)

    with open("output_pyspark.py", "w", encoding="utf-8") as f:
        f.write(code)
    print("\n Resultat dans output_pyspark.py")


if __name__ == "__main__":
    main()