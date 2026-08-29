"""
render_diagrams.py - renders both Session 1 diagrams to PNG (Northwind
adaptation).

Diagrams are generated with Graphviz, which is available offline and needs
no Java or jar download.

Outputs:
    docs/entity-model-session1.png
    architecture/architecture-session1.png

Run:
    python render_diagrams.py
"""
import subprocess
import sys
import os
import shutil
from pathlib import Path

DOCS = Path(__file__).resolve().parent / "docs"
ROOT = Path(__file__).resolve().parent
ARCH = ROOT / "architecture"
DOCS.mkdir(exist_ok=True)
ARCH.mkdir(exist_ok=True)

NAVY = "#1F3864"
BLUE = "#2E74B5"
LIGHT = "#D9EAF7"
AMBER = "#C55A11"
GREY = "#767171"

# ---------------------------------------------------------------------------
# 1. Entity model
# ---------------------------------------------------------------------------
ENTITY = f"""
digraph EntityModel {{
  rankdir=TB;
  bgcolor="white";
  splines=polyline;
  nodesep=0.9;
  ranksep=1.0;
  fontname="Helvetica";
  labelloc="t";
  fontsize=17;
  label=<<b>CMA-Flow (Northwind) — Session 1 Entity Model</b><br/>
    <font point-size="11">order_details / orders / customers / shippers ·
    multiplicity shown at both ends</font><br/> >;
  node [shape=plaintext fontname="Helvetica"];
  edge [color="{BLUE}" fontname="Helvetica" fontsize=10 penwidth=1.6];

  Customer [label=<
    <table border="0" cellborder="1" cellspacing="0" cellpadding="5">
      <tr><td bgcolor="{LIGHT}"><b>Customer</b><br/>
          <font point-size="9">Entity · 93 rows</font></td></tr>
      <tr><td align="left"><b>CustomerID : String «PK»</b></td></tr>
      <tr><td align="left">CompanyName : String</td></tr>
      <tr><td align="left">Country : String</td></tr>
      <tr><td align="left">City : String</td></tr>
    </table>>];

  Order [label=<
    <table border="0" cellborder="1" cellspacing="0" cellpadding="5">
      <tr><td bgcolor="{LIGHT}"><b>Order</b><br/>
          <font point-size="9">Entity · 830 rows</font></td></tr>
      <tr><td align="left"><b>OrderID : Int «PK»</b></td></tr>
      <tr><td align="left">CustomerID : String «FK»</td></tr>
      <tr><td align="left">ShipVia : Int «FK»</td></tr>
      <tr><td align="left" bgcolor="#FFF2CC">
          OrderDate : Timestamp <b>«eventTime»</b></td></tr>
      <tr><td align="left" bgcolor="#FFF2CC">
          ShipCountry : String <b>«partitionKey»</b></td></tr>
    </table>>];

  OrderDetail [label=<
    <table border="0" cellborder="1" cellspacing="0" cellpadding="5">
      <tr><td bgcolor="{LIGHT}"><b>OrderDetail</b><br/>
          <font point-size="9">Event · 2,155 rows</font></td></tr>
      <tr><td align="left"><b>OrderID : Int «PK,FK»</b></td></tr>
      <tr><td align="left"><b>ProductID : Int «PK»</b></td></tr>
      <tr><td align="left">UnitPrice : Decimal</td></tr>
      <tr><td align="left">Quantity : Int</td></tr>
      <tr><td align="left">Discount : Decimal</td></tr>
      <tr><td align="left" bgcolor="#FFF2CC">
          line_total : Decimal <b>«computed metric»</b></td></tr>
    </table>>];

  Shipper [label=<
    <table border="0" cellborder="1" cellspacing="0" cellpadding="5">
      <tr><td bgcolor="#F2F2F2"><b>Shipper</b><br/>
          <font point-size="9">Lookup · 3 rows</font></td></tr>
      <tr><td align="left"><b>ShipperID : Int «PK»</b></td></tr>
      <tr><td align="left">CompanyName : String</td></tr>
    </table>>];

  // The primary 1..* association - the partitioning basis for line_total.
  Order -> OrderDetail [taillabel="1" headlabel="1..*"
    label="contains" penwidth=2.4 color="{AMBER}" labeldistance=2.2
    labelangle=18 arrowhead=none];

  Customer -> Order [taillabel="1" headlabel="0..*"
    label="places" labeldistance=2.2 labelangle=18 arrowhead=none];

  Shipper -> Order [taillabel="1" headlabel="0..*"
    label="ships" labeldistance=2.2 labelangle=18 arrowhead=none];

  note1 [shape=note style=filled fillcolor="#FFF9E6"
    color="{AMBER}" fontsize=10 align=left label=<
    <b>Partition key: ShipCountry</b><br align="left"/>
    21 distinct values<br align="left"/>
    16 / 56 / 352 records<br align="left"/>
    skew ratio 22.00 : 1<br align="left"/>
    <br align="left"/>
    <b>CustomerID considered:</b><br align="left"/>
    89 values, skew 58:1 - higher skew<br align="left"/>
    but less business-meaningful and<br align="left"/>
    closer to a scheduling-overhead<br align="left"/>
    regime than 21 countries.<br align="left"/> >];

  note2 [shape=note style=filled fillcolor="#F2F2F2"
    color="{GREY}" fontsize=10 align=left label=<
    <b>Lookup (3 rows)</b><br align="left"/>
    Does not count towards the<br align="left"/>
    three-file minimum.<br align="left"/>
    Broadcast at join time.<br align="left"/> >];

  note1 -> Order [style=invis];
  note2 -> Shipper [style=invis];
  {{ rank=same; note1; Order; }}
  {{ rank=same; note2; Shipper; }}
}}
"""

# ---------------------------------------------------------------------------
# 2. Session 1 architecture
# ---------------------------------------------------------------------------
ARCHITECTURE = f"""
digraph Architecture {{
  rankdir=LR;
  bgcolor="white";
  compound=true;
  nodesep=0.4;
  ranksep=0.9;
  fontname="Helvetica";
  labelloc="t";
  fontsize=17;
  label=<<b>CMA-Flow (Northwind) — Session 1 Ingestion and Parallel-Compute Layer</b><br/>
    <font point-size="11">actual repository file names ·
    PySpark local mode · bounded parallelism = 4</font><br/> >;
  node [shape=box style="rounded,filled" fontname="Helvetica"
        fontsize=10 penwidth=1.3 margin="0.16,0.10"];
  edge [color="{BLUE}" penwidth=1.4 fontname="Helvetica" fontsize=9];

  subgraph cluster_source {{
    label=<<b>Source Files</b><br/><font point-size="9">Datasets/</font>>;
    fontsize=11; color="{GREY}"; style=dashed; fontname="Helvetica";
    od   [label="order_details.csv\\n2,155 rows · Event"
          fillcolor="{LIGHT}" color="{BLUE}"];
    ord  [label="orders.csv\\n830 rows · Entity"
          fillcolor="{LIGHT}" color="{BLUE}"];
    cust [label="customers.csv\\n93 rows · Entity"
          fillcolor="{LIGHT}" color="{BLUE}"];
    ship [label="shippers.csv\\n3 rows · Lookup"
          fillcolor="#F2F2F2" color="{GREY}"];
  }}

  subgraph cluster_ingest {{
    label=<<b>Ingestion</b><br/>
      <font point-size="9">session1_parallel_compute/</font>>;
    fontsize=11; color="{GREY}"; style=dashed; fontname="Helvetica";
    profile [label="profile_files.py\\neligibility + inventory"
             fillcolor="#FFF2CC" color="{AMBER}"];
    join    [label="load_and_join.py\\nbroadcast joins + line_total\\n2,155 -> 2,155"
             fillcolor="#FFF2CC" color="{AMBER}"];
  }}

  subgraph cluster_compute {{
    label=<<b>Parallel Compute</b><br/>
      <font point-size="9">PySpark local mode</font>>;
    fontsize=11; color="{GREY}"; style=dashed; fontname="Helvetica";
    repart [label="repartition(4, 'ShipCountry')\\nbounded parallelism"
            fillcolor="#E2EFDA" color="#548235"];
    agg    [label="parallel_compute.py\\ngroupBy(ShipCountry)\\ncount · sum · avg"
            fillcolor="#E2EFDA" color="#548235"];
    base   [label="sequential_baseline.py\\npandas reference"
            fillcolor="#FCE4D6" color="{AMBER}"];
    valid  [label="validate()\\n21 groups · Δ < 1e-6"
            fillcolor="#FCE4D6" color="{AMBER}"];
  }}

  subgraph cluster_out {{
    label=<<b>Session 1 Output</b><br/>
      <font point-size="9">results/</font>>;
    fontsize=11; color="{GREY}"; style=dashed; fontname="Helvetica";
    parquet [label="country_revenue.parquet\\n21 rows · ShipCountry,
      line_count,\\nrevenue_total, revenue_mean"
      fillcolor="{LIGHT}" color="{NAVY}" penwidth=2.2];
    bench [label="session1_benchmark.csv"
      fillcolor="white" color="{GREY}"];
    parts [label="partition_sizes.csv"
      fillcolor="white" color="{GREY}"];
  }}

  od   -> profile;
  ord  -> profile [style=dotted];
  cust -> profile [style=dotted];
  ship -> profile [style=dotted];
  profile -> join [label="eligible"];
  join -> repart;
  join -> base [label="same joined data"];
  repart -> agg;
  agg -> valid;
  base -> valid [label="reference"];
  valid -> parquet [label="passed" color="#548235" penwidth=2.0];
  agg -> bench [style=dotted];
  repart -> parts [style=dotted];
}}
"""


def render(dot_source: str, out_png: Path) -> None:
    dot_file = out_png.with_suffix(".dot")
    dot_file.write_text(dot_source, encoding="utf-8")
    dot_executable = os.environ.get("GRAPHVIZ_DOT") or shutil.which("dot")
    if not dot_executable and os.name == "nt":
        for install_root in (os.environ.get("ProgramFiles"), os.environ.get("ProgramFiles(x86)")):
            if install_root:
                candidate = Path(install_root) / "Graphviz" / "bin" / "dot.exe"
                if candidate.is_file():
                    dot_executable = str(candidate)
                    break
    if not dot_executable:
        raise RuntimeError(
            "Graphviz was not found. Install Graphviz and add its bin directory "
            "to PATH, or set GRAPHVIZ_DOT to the full path of dot.exe."
        )

    subprocess.run(
        [dot_executable, "-Tpng", "-Gdpi=150", str(dot_file), "-o", str(out_png)],
        check=True,
    )
    dot_file.unlink()
    print(f"Wrote {out_png}")


def main() -> int:
    render(ENTITY, DOCS / "entity-model-session1.png")
    render(ARCHITECTURE, ARCH / "architecture-session1.png")
    return 0


if __name__ == "__main__":
    sys.exit(main())
