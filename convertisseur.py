
from sqlglot import exp

# Traduit une valeur en pyspark
def traduire_valeur(node):


    if isinstance(node, exp.Column):
        if node.table:
            return f'col("{node.table}.{node.name}")'
        return f'col("{node.name}")'

    if isinstance(node, exp.Literal):
        if node.is_string:
            return f'"{node.this}"'
        return str(node.this)

    if isinstance(node, exp.Min):
        return f"min({traduire_valeur(node.this)})"
    if isinstance(node, exp.Max):
        return f"max({traduire_valeur(node.this)})"
    if isinstance(node, exp.Sum):
        return f"sum({traduire_valeur(node.this)})"
    if isinstance(node, exp.Count):
        return f"count({traduire_valeur(node.this)})"
    if isinstance(node, exp.Avg):
        return f"avg({traduire_valeur(node.this)})"

    if isinstance(node, exp.Alias):
        valeur = traduire_valeur(node.this)
        return f"{valeur}.alias('{node.alias}')"

    return f'expr("{node}")'

# Traduit une condition sql en condition pyspark
def traduire_condition(node):

    if isinstance(node, exp.And):
        gauche = traduire_condition(node.left)
        droite = traduire_condition(node.right)
        return f"({gauche}) & ({droite})"

    if isinstance(node, exp.Or):
        gauche = traduire_condition(node.left)
        droite = traduire_condition(node.right)
        return f"({gauche}) | ({droite})"

    if isinstance(node, exp.Not):
        return f"~({traduire_condition(node.this)})"

    if isinstance(node, exp.EQ):
        return f"{traduire_valeur(node.this)} == {traduire_valeur(node.expression)}"

    if isinstance(node, exp.NEQ):
        return f"{traduire_valeur(node.this)} != {traduire_valeur(node.expression)}"

    if isinstance(node, exp.GT):
        return f"{traduire_valeur(node.this)} > {traduire_valeur(node.expression)}"

    if isinstance(node, exp.GTE):
        return f"{traduire_valeur(node.this)} >= {traduire_valeur(node.expression)}"

    if isinstance(node, exp.LT):
        return f"{traduire_valeur(node.this)} < {traduire_valeur(node.expression)}"

    if isinstance(node, exp.LTE):
        return f"{traduire_valeur(node.this)} <= {traduire_valeur(node.expression)}"

    if isinstance(node, exp.Between):
        col   = traduire_valeur(node.this)
        debut = traduire_valeur(node.args["low"])
        fin   = traduire_valeur(node.args["high"])
        return f"{col}.between({debut}, {fin})"

    if isinstance(node, exp.Like):
        col     = traduire_valeur(node.this)
        pattern = traduire_valeur(node.expression)
        return f"{col}.like({pattern})"

    if isinstance(node, exp.In):
        col     = traduire_valeur(node.this)
        valeurs = ", ".join(traduire_valeur(v) for v in node.expressions)
        return f"{col}.isin({valeurs})"

    if isinstance(node, exp.Is):
        if isinstance(node.expression, exp.Null):
            return f"{traduire_valeur(node.this)}.isNull()"

    return f'expr("{node}")'

# Traduit une requte en pyspark
def traduire_requete(ast):


    code = []

    # FROM
    from_clause = ast.find(exp.From)
    if from_clause:
        table = from_clause.this.name.lower()
        db    = from_clause.this.db
        alias = from_clause.this.alias or table

        if db:
            code.append(f'df = spark.table("{db}.{table}")')
        else:
            code.append(f'df = spark.table("{table}")')

        if alias != table:
            code.append(f'df = df.alias("{alias}")')

    # WHERE
    where = ast.find(exp.Where)
    if where:
        condition = traduire_condition(where.this)
        code.append(f"df = df.filter({condition})")

    # SELECT
    if ast.expressions:
        cols = ", ".join(traduire_valeur(e) for e in ast.expressions)
        code.append(f"df = df.select({cols})")

    # ORDER BY
    order = ast.find(exp.Order)
    if order:
        cols_order = ", ".join(traduire_valeur(o.this) for o in order.expressions)
        code.append(f"df = df.orderBy({cols_order})")

    # LIMIT
    limit = ast.find(exp.Limit)
    if limit:
        nombre = limit.args.get("expression") or limit.this
        code.append(f"df = df.limit({nombre})")

    code.append("")
    code.append("df.show()")
    return "\n".join(code)