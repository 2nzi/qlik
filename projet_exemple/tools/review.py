#!/usr/bin/env python3
"""qlik-review v0 : relecteur d'une traduction Qlik -> Spark SQL.

Entree  : une chaine de CTE (une CTE par bloc Qlik) avec, en option, un
          marqueur '-- @qlik L11-13 ...' dans chaque CTE.
Sortie  : <x>.review.sql  (SQL d'origine + commentaires REVIEW, rien n'est modifie)
          <x>.review.json (constats, propositions, validations)
          <x>.proposed.sql (uniquement les propositions que tu as acceptees)

Commandes : scan | validate | check | synth | apply      (voir README.md)

Principe : seuls trois motifs sont reconnus (colonne globale a une ligne, colonne
ligne a ligne sur cle unique, agregat par groupe). Tout le reste est une BARRIERE :
conserve tel quel, jamais reecrit. Le stdlib suffit (sqlite pour valider en local,
pyspark en option pour valider en Spark).
"""
import argparse, csv, hashlib, json, re, sqlite3, sys
from collections import Counter
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

# ----------------------------------------------------------------- lecture --

@dataclass
class Cte:
    name: str
    raw: str          # texte exact "nom AS ( ... )"
    body: str         # contenu entre parentheses


@dataclass
class Blk:
    cte: Cte
    kind: str = "unknown"   # base | scalar | row | group | unknown
    col: str = ""
    expr: str = ""
    key: str = ""
    prev: str = ""
    qlik: str = ""
    reason: str = ""
    base_cols: list = field(default_factory=list)
    table: str = ""


def parse_statement(sql):
    s = sql.strip().rstrip(";")
    m = re.match(r"(?is)\s*WITH\s+", s)
    if not m:
        raise ValueError("une chaine 'WITH nom AS ( ... ), ...' est attendue")
    i, ctes = m.end(), []
    head = re.compile(r"\s*(\w+)\s+AS\s*\(", re.I)
    while True:
        h = head.match(s, i)
        if not h:
            break
        start, k, depth = h.start(1), h.end(), 1
        while depth:
            if s.startswith("--", k):
                k = s.find("\n", k)
                k = len(s) if k < 0 else k
                continue
            c = s[k]
            if c == "'":
                k = s.index("'", k + 1)
            elif c == "(":
                depth += 1
            elif c == ")":
                depth -= 1
            k += 1
        ctes.append(Cte(h.group(1), s[start:k], s[h.end():k - 1]))
        i = k
        c = re.compile(r"\s*,").match(s, i)
        if not c:
            break
        i = c.end()
    return ctes, s[i:].strip()


def norm(body):
    return " ".join(re.sub(r"--[^\n]*", "", body).split())


SCALAR = re.compile(r"^SELECT (\w+)\.\*, r\.(\w+) FROM \1 CROSS JOIN \(SELECT (.+) AS \2 FROM \1\) r$", re.I)
GROUP = re.compile(r"^SELECT (\w+)\.\*, r\.(\w+) FROM \1 LEFT JOIN \(SELECT (\w+), (.+) AS \2 FROM \1 GROUP BY \3\) r ON \1\.\3 = r\.\3$", re.I)
GROUPX = re.compile(r"^SELECT (\w+)\.\*, r\.(\w+) FROM \1 LEFT JOIN \(SELECT (\w+), (.+) AS \2 FROM (\w+) GROUP BY \3\) r ON \1\.\3 = r\.\3$", re.I)
ROW = re.compile(r"^SELECT (\w+)\.\*, r\.(\w+) FROM \1 LEFT JOIN \(SELECT (\w+), (.+) AS \2 FROM \1\) r ON \1\.\3 = r\.\3$", re.I)
BASE = re.compile(r"^SELECT ([^*]+) FROM (\w+)$", re.I)


def tokens(expr):
    return set(re.findall(r"[A-Za-z_]\w*", re.sub(r"'[^']*'", "''", expr)))


def classify(ctes, unique):
    blks, unique, prev = [], set(unique), None
    for n, c in enumerate(ctes):
        b = Blk(c)
        q = re.search(r"--\s*@qlik\s*(.*)", c.body)
        b.qlik = q.group(1).strip() if q else ""
        t = norm(c.body)
        if n == 0 and BASE.match(t):
            m = BASE.match(t)
            b.kind, b.base_cols, b.table = "base", [x.strip() for x in m.group(1).split(",")], m.group(2)
        elif prev is None:
            b.reason = "la 1re CTE doit etre 'SELECT col1, col2, ... FROM table'"
        elif (m := SCALAR.match(t)) and m.group(1) == prev:
            b.kind, b.col, b.expr = "scalar", m.group(2), m.group(3)
        elif (m := GROUP.match(t)) and m.group(1) == prev:
            b.kind, b.col, b.key, b.expr = "group", m.group(2), m.group(3), m.group(4)
        elif (m := GROUPX.match(t)) and m.group(1) == prev and m.group(5) != prev:
            b.kind, b.col, b.key, b.expr, b.table = "extgroup", m.group(2), m.group(3), m.group(4), m.group(5)
        elif (m := ROW.match(t)) and m.group(1) == prev:
            b.kind, b.col, b.key, b.expr = "row", m.group(2), m.group(3), m.group(4)
            if b.key not in unique:
                b.kind = "unknown"
                b.reason = f"cle '{b.key}' non prouvee unique a ce stade (declarer --unique ou la prouver)"
        else:
            b.reason = "forme non reconnue : conservee telle quelle (barriere)"
        b.prev = prev or ""
        if b.kind == "unknown":
            unique = set()          # un bloc inconnu peut dupliquer des lignes
        blks.append(b)
        prev = c.name
    return blks


# ------------------------------------------------------------ compaction ----

@dataclass
class Segment:
    blocks: list
    start: int
    src: str
    schema_before: object        # liste de colonnes ou None
    levels: dict = field(default_factory=dict)


def detect(b):
    """Constats legers sur un bloc non reconnu (pas de parseur SQL : motifs textuels)."""
    t = norm(b.cte.body)
    out = []
    if b.prev and len(re.findall(r"\bFROM\s+" + re.escape(b.prev) + r"\b", t, re.I)) >= 2 and re.search(r"\bJOIN\b", t, re.I):
        out.append("SELF_JOIN : relit la couche precedente (" + b.prev + ") plusieurs fois")
    if re.search(r"\bON\s+(1\s*=\s*1|true)\b", t, re.I) or re.search(r"\bCROSS\s+JOIN\b", t, re.I):
        out.append("CARTESIEN possible : CROSS JOIN ou ON 1=1 (la droite a-t-elle une seule ligne ?)")
    for m in re.finditer(r"\bJOIN\b(?![^()]*\bON\b)", t, re.I):
        pass
    if re.search(r"OVER\s*\(\s*(ORDER\s+BY[^)]*)?\)", t, re.I):
        out.append("FENETRE_SANS_PARTITION : une seule partition (risque d'OOM sur gros volume)")
    if re.search(r"\bON\b[^()]*=[^()]*\bAND\b[^()]*=", t, re.I):
        out.append("CLE_COMPOSITE : non traitee par ce harnais")
    for m in re.finditer(r"JOIN \(\s*SELECT (.+?)\) (\w+) ON", t, re.I):
        if not re.search(r"GROUP BY|DISTINCT", m.group(1), re.I):
            out.append("JOIN_DROITE_NON_PROUVEE_UNIQUE : la droite n'est ni agregee ni dedoublonnee ;"
                       " une cle en double multiplie les lignes")
            break
    if re.search(r"\bUNION\b", t, re.I):
        out.append("UNION : colonnes alignees par position, verifier l'ordre")
    return out


def segments(blks):
    segs, cur, schema = [], [], None
    schema = list(blks[0].base_cols) if blks and blks[0].kind == "base" else None

    def close():
        nonlocal cur
        if cur:
            segs.append(cur)
        cur = []

    sch_at = {}
    for i, b in enumerate(blks):
        if i == 0:
            continue
        if b.kind in ("scalar", "row", "group"):
            created = {x.col for _, x in cur}
            if b.kind == "scalar" and tokens(b.expr) & created:
                b.kind, b.reason = "unknown", "valeur globale qui lit une colonne calculee juste avant"
                close(); schema = None
                continue
            if not cur:
                sch_at[i] = (list(schema) if schema is not None else None)
            cur.append((i, b))
            if schema is not None:
                schema = schema + [b.col]
        elif b.kind == "extgroup":
            close()
            if schema is not None:
                schema = schema + [b.col]
        else:
            close(); schema = None
    close()
    out = []
    for run in segs:
        i0 = run[0][0]
        s = Segment([b for _, b in run], i0, blks[i0 - 1].cte.name, sch_at.get(i0))
        created = {}
        for b in s.blocks:
            deps = (tokens(b.expr) | ({b.key} if b.kind == "group" else set())) & set(created)
            created[b.col] = 1 + max((created[d] for d in deps), default=0)
        s.levels = created
        out.append(s)
    return out


def select_expr(b, mname):
    if b.kind == "scalar":
        return f"{mname}.{b.col}"
    if b.kind == "group":
        return f"CASE WHEN {b.key} IS NOT NULL THEN {b.expr} OVER (PARTITION BY {b.key}) END"
    return b.expr


def emit(seg):
    """CTE de remplacement (liste de textes) pour un segment."""
    last = seg.blocks[-1].cte.name
    nmax = max(seg.levels.values())
    mn = {b.col: f"{last}_m_{b.col}" for b in seg.blocks if b.kind == "scalar"}
    out = []
    spans = [m.group(0) for b in seg.blocks if (m := re.match(r"L\d+(?:-\d+)?", b.qlik))]
    for b in seg.blocks:
        if b.kind == "scalar":
            out.append(f"{mn[b.col]} AS (\n  SELECT {b.expr} AS {b.col} FROM {seg.src}\n)")
    prev = seg.src
    for n in range(1, nmax + 1):
        here = [b for b in seg.blocks if seg.levels[b.col] == n]
        name = last if n == nmax else f"{last}_n{n}"
        items = [f"{select_expr(b, mn.get(b.col))} AS {b.col}" for b in here]
        if n == nmax and seg.schema_before is not None:
            order = list(seg.schema_before) + [b.col for b in seg.blocks]
            todo = {b.col: it for b, it in zip(here, items)}
            proj = [todo.get(c, c) for c in order]
            sel = "SELECT " + ",\n         ".join(proj)
        else:
            sel = "SELECT t.*,\n         " + ",\n         ".join(items)
        join = "".join(f" CROSS JOIN {mn[b.col]}" for b in here if b.kind == "scalar")
        note = ""
        if n == 1 and spans:
            note = "  -- compacte depuis Qlik : " + ", ".join(spans) + "\n"
        out.append(f"{name} AS (\n{note}  {sel}\n  FROM {prev} t{join}\n)")
        prev = name
    return out


def assemble(ctes, final, chosen):
    """chosen : liste de Segment a remplacer ; les autres CTE restent intactes."""
    start = {s.start: s for s in chosen}
    skip, parts, i = set(), [], 0
    while i < len(ctes):
        if i in start:
            s = start[i]
            parts += emit(s)
            i += len(s.blocks)
        else:
            parts.append(ctes[i].raw)
            i += 1
    return "WITH\n" + ",\n".join(parts) + "\n" + final + "\n"


# --------------------------------------------------------------- constats ---

def rid(code, names, exprs):
    return "R" + hashlib.sha1((code + "|" + ",".join(names) + "|" + "|".join(exprs)).encode()).hexdigest()[:4]


def refs(sql):
    return len(re.findall(r"\b(?:FROM|JOIN)\s+\w+", sql, re.I))


def analyse(text, unique):
    ctes, final = parse_statement(text)
    blks = classify(ctes, unique)
    segs = segments(blks)
    props = []
    for s in segs:
        names = [b.cte.name for b in s.blocks]
        p = {
            "id": rid("COMPACT", names, [b.expr for b in s.blocks]),
            "code": "COMPACTION", "blocs": names, "start": s.start,
            "niveaux": s.levels, "nb_niveaux": max(s.levels.values()),
            "equivalence": "exacte (a valider)",
            "ordre_colonnes_restaure": s.schema_before is not None,
            "groupes": [b.col for b in s.blocks if b.kind == "group"],
        }
        p["sql"] = assemble(ctes, final, [s])
        p["_seg"] = s
        props.append(p)
    infos = []
    for i, b in enumerate(blks):
        if b.kind == "extgroup":
            infos.append({"id": rid("OK_GROUPE_AUTRE_TABLE", [b.cte.name], [b.expr]), "code": "OK_GROUPE_AUTRE_TABLE",
                          "bloc": b.cte.name, "index": i,
                          "raison": f"agregat par '{b.key}' sur la table {b.table} : cle unique a droite par construction, nombre de lignes preserve",
                          "constats": [], "ok": True})
        if b.kind == "unknown":
            infos.append({"id": rid("BARRIERE", [b.cte.name], [norm(b.cte.body)]),
                          "code": "BLOC_CONSERVE", "bloc": b.cte.name, "index": i, "raison": b.reason,
                          "constats": detect(b)})
    return ctes, final, blks, props, infos


# ------------------------------------------------------------------ rendu ---

DEC = re.compile(r"REVIEW\[(R\w+)\][^\n]*\n((?:\s*--[^\n]*\n)*)")


def read_decisions(path):
    d = {}
    if Path(path).exists():
        for m in DEC.finditer(Path(path).read_text(encoding="utf-8") + "\n"):
            x = re.search(r"decision\s*:\s*([\w-]+|\?)", m.group(2))
            if x:
                d[m.group(1)] = x.group(1)
    return d


def comment(lines):
    return "".join("-- " + l + "\n" for l in lines)


def render(text, ctes, final, blks, props, infos, dec):
    before = {}
    for p in props:
        s = p["_seg"]
        v = p.get("validation")
        lv = ", ".join(f"{c}:{n}" for c, n in s.levels.items())
        L = [f"REVIEW[{p['id']}] COMPACTION   blocs: {', '.join(p['blocs'])}",
             f"  constat    : {len(p['blocs'])} blocs, chacun relit la couche precedente (self-join ou valeur globale)",
             f"  proposition: {len(p['blocs'])} CTE -> {p['nb_niveaux']} niveau(x) (niveaux : {lv})",
             f"  equivalence: {p['equivalence']}"]
        if p["groupes"]:
            L.append(f"  NULL       : fenetre protegee (CASE WHEN cle IS NOT NULL) pour rester identique au GROUP BY + join"
                     f" ({', '.join(p['groupes'])}) : une cle nulle ne s'apparie pas. A confirmer cote Qlik (cle vide).")
        if not p["ordre_colonnes_restaure"]:
            L.append("  ATTENTION  : schema en entree inconnu, ordre des colonnes non restaure")
        if v:
            L.append("  validation : " + v)
        L.append(f"  decision   : {dec.get(p['id'], '?')}        # accept | reject | keep-literal")
        before.setdefault(p["start"], []).append(comment(L))
    for f in infos:
        L = [f"REVIEW[{f['id']}] {f['code']}   bloc: {f['bloc']}", f"  raison     : {f['raison']}"]
        for c in f.get("constats", []):
            L.append(f"  constat    : {c}")
        L.append("  decision   : -        # " + ("rien a faire" if f.get("ok") else "information : a traiter a la main ou par l'agent (commande check)"))
        before.setdefault(f["index"], []).append(comment(L))
    parts = []
    for i, c in enumerate(ctes):
        parts.append("".join(before.get(i, [])) + c.raw)
    return "WITH\n" + ",\n".join(parts) + "\n" + final + "\n"


# --------------------------------------------------------------- validation --

def add_months(d, n):
    y, m, day = map(int, d[:10].split("-"))
    t = y * 12 + (m - 1) + int(n)
    y, m = divmod(t, 12)
    m += 1
    for dd in (day, 30, 29, 28):
        try:
            return date(y, m, dd).isoformat()
        except ValueError:
            continue


def load_csv(con, table, path):
    with open(path, newline="", encoding="utf-8") as fh:
        rd = csv.reader(fh)
        cols = next(rd)
        rows = []
        for r in rd:
            out = []
            for v in r:
                try:
                    out.append(int(v))
                except ValueError:
                    try:
                        out.append(float(v))
                    except ValueError:
                        out.append(v if v != "" else None)
            rows.append(out)
    con.execute(f"CREATE TABLE {table}({','.join(cols)})")
    con.executemany(f"INSERT INTO {table} VALUES({','.join('?' * len(cols))})", rows)


def table_args(items, default_table):
    out = {}
    for it in items:
        if "=" in it:
            n, pth = it.split("=", 1)
        else:
            n, pth = default_table, it
        out[n] = pth
    return out


def run_sqlite(sqls, tables):
    con = sqlite3.connect(":memory:")
    con.create_function("add_months", 2, add_months)
    for n, pth in tables.items():
        load_csv(con, n, pth)
    res = []
    for q in sqls:
        cur = con.execute(q)
        cols = [d[0] for d in cur.description]
        res.append((cols, cur.fetchall()))
    return res


def run_spark(sqls, tables):
    from pyspark.sql import SparkSession
    sp = SparkSession.builder.master("local[2]").appName("qlik-review").getOrCreate()
    for n, pth in tables.items():
        sp.read.csv(pth, header=True, inferSchema=True).createOrReplaceTempView(n)
    res = []
    for q in sqls:
        df = sp.sql(q)
        res.append((df.columns, [tuple(r) for r in df.collect()]))
    return res


def canon(cols, rows):
    idx = sorted(range(len(cols)), key=lambda i: cols[i])
    f = lambda v: round(v, 6) if isinstance(v, float) else v
    return Counter(tuple(f(r[i]) for i in idx) for r in rows)


def compare(a, b):
    (ca, ra), (cb, rb) = a, b
    same_cols = ca == cb
    same_set = sorted(ca) == sorted(cb)
    same_rows = same_set and canon(ca, ra) == canon(cb, rb)
    return same_rows, same_cols, len(ra), len(rb)


# -------------------------------------------------------------------- CLI ---

def paths(sql_path):
    p = Path(sql_path)
    return p, p.with_suffix(".review.sql"), p.with_suffix(".review.json"), p.with_suffix(".proposed.sql")


def cmd_scan(a):
    src, rsql, rjson, _ = paths(a.sql)
    text = src.read_text(encoding="utf-8")
    unique = a.unique or []
    ctes, final, blks, props, infos = analyse(text, unique)
    dec = read_decisions(rsql)
    rsql.write_text(render(text, ctes, final, blks, props, infos, dec), encoding="utf-8")
    meta = {"unique": unique, "table": blks[0].table if blks else "",
            "proposals": [{k: v for k, v in p.items() if k != "_seg"} for p in props], "infos": infos}
    rjson.write_text(json.dumps(meta, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"{len(ctes)} blocs, {len(props)} proposition(s), {len(infos)} bloc(s) conserve(s) tel quel")
    for p in props:
        print(f"  {p['id']}  COMPACTION  {', '.join(p['blocs'])}  : {len(p['blocs'])} CTE -> {p['nb_niveaux']} niveau(x)")
    for f in infos:
        print(f"  {f['id']}  {f['code']}  {f['bloc']}  : {f['raison']}")
    print(f"-> {rsql}  {rjson}")


def load_meta(a):
    src, rsql, rjson, _ = paths(a.sql)
    meta = json.loads(rjson.read_text(encoding="utf-8"))
    text = src.read_text(encoding="utf-8")
    return src, rsql, rjson, meta, text


def cmd_validate(a):
    src, rsql, rjson, meta, text = load_meta(a)
    ctes, final, blks, props, infos = analyse(text, meta["unique"])
    runner = run_spark if a.spark else run_sqlite
    res = runner([text] + [p["sql"] for p in props], table_args(a.data, meta["table"]))
    base = res[0]
    for p, r in zip(props, res[1:]):
        same_rows, same_cols, na, nb = compare(base, r)
        p["validation"] = (f"{'IDENTIQUE' if same_rows else 'DIFFERENT'} (lignes : original {na}, propose {nb} ; "
                           f"colonnes dans le meme ordre : {'oui' if same_cols else 'non'} ; "
                           f"CTE : {len(ctes)} -> {len(parse_statement(p['sql'])[0])} ; "
                           f"FROM/JOIN : {refs(text)} -> {refs(p['sql'])} ; moteur : {'spark' if a.spark else 'sqlite'})")
        p["equivalence"] = "exacte (validee)" if same_rows else "NON equivalente : ne pas accepter"
        print(p["id"], p["validation"])
    dec = read_decisions(rsql)
    rsql.write_text(render(text, ctes, final, blks, props, infos, dec), encoding="utf-8")
    meta["proposals"] = [{k: v for k, v in p.items() if k != "_seg"} for p in props]
    rjson.write_text(json.dumps(meta, indent=2, ensure_ascii=False), encoding="utf-8")


def cmd_check(a):
    o = Path(a.original).read_text(encoding="utf-8")
    c = Path(a.candidate).read_text(encoding="utf-8")
    ctes, final = parse_statement(o)
    table = a.table or classify(ctes, [])[0].table
    runner = run_spark if a.spark else run_sqlite
    (ca, ra), (cb, rb) = runner([o, c], table_args(a.data, table))
    same_rows, same_cols, na, nb = compare((ca, ra), (cb, rb))
    print(f"original : {na} lignes, {len(ca)} colonnes")
    print(f"candidat : {nb} lignes, {len(cb)} colonnes")
    if sorted(ca) != sorted(cb):
        print("VERDICT : COLONNES DIFFERENTES")
        print("  seulement dans l'original :", sorted(set(ca) - set(cb)))
        print("  seulement dans le candidat:", sorted(set(cb) - set(ca)))
        sys.exit(2)
    if same_rows:
        print("VERDICT : IDENTIQUE" + ("" if same_cols else " (mais colonnes dans un autre ordre)"))
        return
    A, B = canon(ca, ra), canon(cb, rb)
    only_a, only_b = A - B, B - A
    names = sorted(ca)
    print(f"VERDICT : DIFFERENT ({sum(only_a.values())} ligne(s) en trop dans l'original, "
          f"{sum(only_b.values())} dans le candidat)")
    for label, d in (("original seulement", only_a), ("candidat seulement", only_b)):
        for row, k in list(d.items())[:3]:
            print(f"  {label} (x{k}) :", dict(zip(names, row)))
    if na > nb and not only_b:
        print("  -> toutes les lignes du candidat existent dans l'original, qui en a davantage :"
              " l'ecart vient de lignes en plus (doublons ou produit cartesien)")
    sys.exit(1)


def cmd_synth(a):
    import random
    schema = json.loads(Path(a.schema).read_text(encoding="utf-8"))
    rnd = random.Random(a.seed)
    out = Path(a.out); out.mkdir(parents=True, exist_ok=True)
    for tname, cols in schema.items():
        rows = []
        for i in range(a.rows):
            row = []
            for c, ty in cols.items():
                if ty == "id":
                    row.append(f"{c}-{i + 1:03d}")
                elif ty == "key":
                    row.append("" if rnd.random() < a.nulls else f"{c}_{rnd.randint(1, a.keys)}")
                elif ty == "int":
                    row.append(rnd.randint(0, 500))
                elif ty == "double":
                    row.append(round(rnd.uniform(0, 500), 2))
                elif ty == "date":
                    row.append(date.fromordinal(date(2021, 1, 1).toordinal() + rnd.randint(0, 1400)).isoformat())
                else:
                    row.append(f"{c}_{rnd.randint(1, 30)}")
            rows.append(row)
        with open(out / f"{tname}.csv", "w", newline="", encoding="utf-8") as fh:
            w = csv.writer(fh); w.writerow(list(cols)); w.writerows(rows)
        print(f"{out / (tname + '.csv')} : {a.rows} lignes, {len(cols)} colonnes")
    print(f"types : id = unique ; key = {a.keys} valeurs seulement (doublons voulus) + {int(a.nulls*100)}% de NULL ;"
          " les colonnes 'key' de meme nom partagent les memes valeurs entre tables")


def cmd_apply(a):
    src, rsql, rjson, meta, text = load_meta(a)
    ctes, final, blks, props, infos = analyse(text, meta["unique"])
    dec = read_decisions(rsql)
    chosen = [p["_seg"] for p in props if dec.get(p["id"]) == "accept"]
    for p in props:
        print(f"  {p['id']}  {dec.get(p['id'], '?')}")
    out = assemble(ctes, final, chosen)
    _, _, _, dst = paths(a.sql)
    dst.write_text(out, encoding="utf-8")
    print(f"{len(chosen)} proposition(s) appliquee(s) -> {dst}   (CTE : {len(ctes)} -> {len(parse_statement(out)[0])})")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("scan"); s.add_argument("sql"); s.add_argument("--unique", action="append",
                                                                       help="colonne unique dans la table de base (repeter)")
    v = sub.add_parser("validate"); v.add_argument("sql"); v.add_argument("--data", required=True, action="append", help="nom=chemin.csv (repeter pour chaque table lue) ; sans nom = table de base")
    v.add_argument("--spark", action="store_true", help="valider avec pyspark (local) au lieu de sqlite")
    y = sub.add_parser("synth", help="genere des CSV de test a partir d'un schema JSON")
    y.add_argument("schema"); y.add_argument("--out", default="data"); y.add_argument("--rows", type=int, default=40)
    y.add_argument("--keys", type=int, default=5); y.add_argument("--nulls", type=float, default=0.05)
    y.add_argument("--seed", type=int, default=1)
    p = sub.add_parser("apply"); p.add_argument("sql")
    k = sub.add_parser("check", help="compare un SQL candidat (ecrit a la main ou par un LLM) a l'original")
    k.add_argument("original"); k.add_argument("candidate"); k.add_argument("--data", required=True, action="append", help="nom=chemin.csv (repeter)")
    k.add_argument("--table"); k.add_argument("--spark", action="store_true")
    a = ap.parse_args()
    {"scan": cmd_scan, "validate": cmd_validate, "apply": cmd_apply, "check": cmd_check, "synth": cmd_synth}[a.cmd](a)


if __name__ == "__main__":
    main()
