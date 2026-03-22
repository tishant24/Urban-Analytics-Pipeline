"""
Create Urban Analytics Pipeline Presentation
"""

from pptx import Presentation
from pptx.util import Inches, Pt, Emu
from pptx.dml.color import RGBColor
from pptx.enum.text import PP_ALIGN, MSO_ANCHOR
from pptx.enum.shapes import MSO_SHAPE
import os

# ─── Color Palette ───
NAVY = RGBColor(0x0F, 0x17, 0x2A)       # Dark navy background
DARK_BLUE = RGBColor(0x1E, 0x27, 0x61)   # Secondary dark
CYAN = RGBColor(0x00, 0xBC, 0xD4)        # Accent cyan
ORANGE = RGBColor(0xFF, 0x6B, 0x35)       # Accent orange
WHITE = RGBColor(0xFF, 0xFF, 0xFF)
LIGHT_GRAY = RGBColor(0xCA, 0xDC, 0xFC)  # Ice blue text
MUTED = RGBColor(0x8B, 0x9D, 0xC3)       # Muted text
CARD_BG = RGBColor(0x16, 0x1F, 0x3D)     # Card background
GREEN = RGBColor(0x00, 0xE6, 0x76)       # Success green
YELLOW = RGBColor(0xFF, 0xD9, 0x3D)      # Warning yellow

prs = Presentation()
prs.slide_width = Inches(13.333)
prs.slide_height = Inches(7.5)

def add_bg(slide, color=NAVY):
    bg = slide.background
    fill = bg.fill
    fill.solid()
    fill.fore_color.rgb = color

def add_shape(slide, left, top, width, height, fill_color, opacity=None):
    shape = slide.shapes.add_shape(MSO_SHAPE.RECTANGLE, left, top, width, height)
    shape.fill.solid()
    shape.fill.fore_color.rgb = fill_color
    shape.line.fill.background()
    if opacity is not None:
        shape.fill.fore_color.brightness = opacity
    return shape

def add_text_box(slide, left, top, width, height, text, font_size=14,
                 color=WHITE, bold=False, alignment=PP_ALIGN.LEFT,
                 font_name="Calibri", valign=MSO_ANCHOR.TOP):
    txBox = slide.shapes.add_textbox(left, top, width, height)
    tf = txBox.text_frame
    tf.word_wrap = True
    p = tf.paragraphs[0]
    p.text = text
    p.font.size = Pt(font_size)
    p.font.color.rgb = color
    p.font.bold = bold
    p.font.name = font_name
    p.alignment = alignment
    tf.auto_size = None
    return txBox

def add_bullet_list(slide, left, top, width, height, items, font_size=14,
                    color=LIGHT_GRAY, bullet_color=CYAN, spacing=Pt(6)):
    txBox = slide.shapes.add_textbox(left, top, width, height)
    tf = txBox.text_frame
    tf.word_wrap = True
    for i, item in enumerate(items):
        if i == 0:
            p = tf.paragraphs[0]
        else:
            p = tf.add_paragraph()
        p.space_after = spacing
        # Add colored bullet marker
        run_bullet = p.add_run()
        run_bullet.text = "\u25CF  "
        run_bullet.font.size = Pt(font_size - 2)
        run_bullet.font.color.rgb = bullet_color
        run_bullet.font.name = "Calibri"
        # Add text
        run = p.add_run()
        run.text = item
        run.font.size = Pt(font_size)
        run.font.color.rgb = color
        run.font.name = "Calibri"
    return txBox

def add_card(slide, left, top, width, height, title, items,
             accent_color=CYAN, title_size=16, item_size=13):
    """Add a card with accent bar, title, and bullet items."""
    # Card background
    add_shape(slide, left, top, width, height, CARD_BG)
    # Accent bar on left
    add_shape(slide, left, top, Inches(0.06), height, accent_color)
    # Title
    add_text_box(slide, left + Inches(0.25), top + Inches(0.15),
                 width - Inches(0.35), Inches(0.4),
                 title, title_size, accent_color, bold=True)
    # Items
    y = top + Inches(0.55)
    for item in items:
        add_text_box(slide, left + Inches(0.35), y,
                     width - Inches(0.5), Inches(0.28),
                     f"\u2022  {item}", item_size, LIGHT_GRAY)
        y += Inches(0.28)

def add_stat_box(slide, left, top, width, height, number, label, accent=CYAN):
    """Add a big number stat box."""
    add_shape(slide, left, top, width, height, CARD_BG)
    add_shape(slide, left, top + height - Inches(0.05), width, Inches(0.05), accent)
    add_text_box(slide, left, top + Inches(0.15), width, Inches(0.7),
                 number, 36, accent, bold=True, alignment=PP_ALIGN.CENTER)
    add_text_box(slide, left, top + Inches(0.85), width, Inches(0.4),
                 label, 12, MUTED, alignment=PP_ALIGN.CENTER)

def add_slide_number(slide, num, total):
    add_text_box(slide, Inches(12.4), Inches(7.05), Inches(0.8), Inches(0.35),
                 f"{num}/{total}", 10, MUTED, alignment=PP_ALIGN.RIGHT)

TOTAL_SLIDES = 14

# ═══════════════════════════════════════════════════════════════
# SLIDE 1: Title
# ═══════════════════════════════════════════════════════════════
slide = prs.slides.add_slide(prs.slide_layouts[6])  # Blank
add_bg(slide)

# Top accent bar
add_shape(slide, Inches(0), Inches(0), Inches(13.333), Inches(0.06), CYAN)

# Title
add_text_box(slide, Inches(1), Inches(1.8), Inches(11), Inches(1.2),
             "Urban Transportation &\nSafety Analytics Pipeline",
             44, WHITE, bold=True, font_name="Calibri", alignment=PP_ALIGN.LEFT)

# Subtitle
add_text_box(slide, Inches(1), Inches(3.2), Inches(9), Inches(0.5),
             "End-to-End Data Engineering with Apache Airflow & Databricks",
             20, LIGHT_GRAY, font_name="Calibri")

# Accent line
add_shape(slide, Inches(1), Inches(3.85), Inches(3), Inches(0.05), CYAN)

# Tech tags
tags = ["Apache Airflow", "Databricks", "Delta Lake", "PySpark", "MLflow", "Docker"]
x = Inches(1)
for tag in tags:
    tw = Inches(1.6) if len(tag) > 8 else Inches(1.3)
    add_shape(slide, x, Inches(4.3), tw, Inches(0.4), CARD_BG)
    add_text_box(slide, x, Inches(4.33), tw, Inches(0.35),
                 tag, 11, CYAN, alignment=PP_ALIGN.CENTER)
    x += tw + Inches(0.15)

# Bottom info
add_text_box(slide, Inches(1), Inches(5.8), Inches(5), Inches(0.4),
             "10M+ Records  |  4 Data Sources  |  Medallion Architecture",
             14, MUTED)

add_text_box(slide, Inches(1), Inches(6.3), Inches(5), Inches(0.3),
             "Data Engineering Portfolio Project", 12, MUTED)

add_slide_number(slide, 1, TOTAL_SLIDES)

# ═══════════════════════════════════════════════════════════════
# SLIDE 2: Problem Statement
# ═══════════════════════════════════════════════════════════════
slide = prs.slides.add_slide(prs.slide_layouts[6])
add_bg(slide)

add_text_box(slide, Inches(0.8), Inches(0.5), Inches(6), Inches(0.6),
             "THE CHALLENGE", 14, CYAN, bold=True)
add_text_box(slide, Inches(0.8), Inches(0.95), Inches(10), Inches(0.7),
             "Why Urban Analytics Matters", 36, WHITE, bold=True)

# Three problem cards
problems = [
    ("Transportation Data", "NYC generates 3M+ taxi trips/month with fare, distance, and location data scattered across systems",
     CYAN),
    ("Public Safety Data", "Chicago records 8M+ crime incidents across 30+ categories requiring pattern analysis",
     ORANGE),
    ("Weather Impact", "Weather directly impacts transportation demand and crime patterns — cross-dataset analysis needed",
     GREEN),
]

x = Inches(0.8)
for title, desc, color in problems:
    add_shape(slide, x, Inches(2.2), Inches(3.7), Inches(2.5), CARD_BG)
    add_shape(slide, x, Inches(2.2), Inches(3.7), Inches(0.06), color)
    add_text_box(slide, x + Inches(0.3), Inches(2.5), Inches(3.1), Inches(0.4),
                 title, 18, color, bold=True)
    add_text_box(slide, x + Inches(0.3), Inches(3.0), Inches(3.1), Inches(1.5),
                 desc, 13, LIGHT_GRAY)
    x += Inches(3.95)

# Solution box
add_shape(slide, Inches(0.8), Inches(5.2), Inches(11.7), Inches(1.5), DARK_BLUE)
add_shape(slide, Inches(0.8), Inches(5.2), Inches(0.06), Inches(1.5), YELLOW)
add_text_box(slide, Inches(1.2), Inches(5.4), Inches(3), Inches(0.4),
             "THE SOLUTION", 16, YELLOW, bold=True)
add_text_box(slide, Inches(1.2), Inches(5.85), Inches(10.5), Inches(0.7),
             "A unified data platform using Medallion Architecture on Databricks, orchestrated by Apache Airflow, "
             "that ingests, cleans, enriches, and analyzes 10M+ records from multiple sources to deliver actionable insights.",
             14, LIGHT_GRAY)

add_slide_number(slide, 2, TOTAL_SLIDES)

# ═══════════════════════════════════════════════════════════════
# SLIDE 3: Project Overview / Architecture Overview
# ═══════════════════════════════════════════════════════════════
slide = prs.slides.add_slide(prs.slide_layouts[6])
add_bg(slide)

add_text_box(slide, Inches(0.8), Inches(0.5), Inches(6), Inches(0.6),
             "ARCHITECTURE", 14, CYAN, bold=True)
add_text_box(slide, Inches(0.8), Inches(0.95), Inches(10), Inches(0.7),
             "Medallion Architecture Overview", 36, WHITE, bold=True)

# Flow diagram - horizontal boxes with arrows
layers = [
    ("Data Sources", "4 Sources\n10M+ Records", MUTED, Inches(0.5)),
    ("Airflow", "Orchestration\n4 DAGs", ORANGE, Inches(2.7)),
    ("Bronze", "Raw Ingestion\nDelta Tables", RGBColor(0xCD, 0x7F, 0x32), Inches(4.9)),
    ("Silver", "Clean & Enrich\nTransformations", RGBColor(0xC0, 0xC0, 0xC0), Inches(7.1)),
    ("Gold", "Aggregations\nBusiness KPIs", RGBColor(0xFF, 0xD7, 0x00), Inches(9.3)),
    ("ML / BI", "MLflow Models\nSQL Analytics", CYAN, Inches(11.3)),
]

for label, desc, color, x in layers:
    add_shape(slide, x, Inches(2.3), Inches(1.8), Inches(1.8), CARD_BG)
    add_shape(slide, x, Inches(2.3), Inches(1.8), Inches(0.06), color)
    add_text_box(slide, x, Inches(2.55), Inches(1.8), Inches(0.35),
                 label, 15, color, bold=True, alignment=PP_ALIGN.CENTER)
    add_text_box(slide, x, Inches(3.0), Inches(1.8), Inches(0.8),
                 desc, 11, LIGHT_GRAY, alignment=PP_ALIGN.CENTER)

# Arrows between boxes
for i in range(5):
    x_start = layers[i][3] + Inches(1.85)
    add_text_box(slide, x_start, Inches(2.95), Inches(0.6), Inches(0.4),
                 "\u25B6", 20, MUTED, alignment=PP_ALIGN.CENTER)

# Key highlights below
highlights = [
    "ACID Transactions with Delta Lake",
    "Incremental Processing & Schema Evolution",
    "MLflow Model Registry & Tracking",
    "Automated Quality Gates",
]
x = Inches(0.5)
for h in highlights:
    w = Inches(3.0)
    add_shape(slide, x, Inches(5.0), w, Inches(0.45), CARD_BG)
    add_text_box(slide, x + Inches(0.1), Inches(5.03), w - Inches(0.2), Inches(0.4),
                 f"\u2713  {h}", 12, GREEN, alignment=PP_ALIGN.LEFT)
    x += w + Inches(0.15)

add_slide_number(slide, 3, TOTAL_SLIDES)

# ═══════════════════════════════════════════════════════════════
# SLIDE 4: Data Sources
# ═══════════════════════════════════════════════════════════════
slide = prs.slides.add_slide(prs.slide_layouts[6])
add_bg(slide)

add_text_box(slide, Inches(0.8), Inches(0.5), Inches(6), Inches(0.6),
             "DATA SOURCES", 14, CYAN, bold=True)
add_text_box(slide, Inches(0.8), Inches(0.95), Inches(10), Inches(0.7),
             "Multi-Format Ingestion Pipeline", 36, WHITE, bold=True)

# Data source table
headers = ["Source", "Format", "Records", "Description"]
rows = [
    ["NYC Yellow Taxi Trips", "Parquet", "3M+ / month", "Trip records with fares, distances, GPS"],
    ["Chicago Crime Data", "CSV", "8M+ total", "Crime incidents with type, arrest, coordinates"],
    ["NOAA Weather Data", "JSON / CSV", "30K+ daily", "Temperature, precipitation, wind, snow"],
    ["NYC Taxi Zone Lookup", "CSV", "265 zones", "Borough and zone geographic reference"],
]

# Table header
y = Inches(2.0)
col_widths = [Inches(2.8), Inches(1.5), Inches(1.8), Inches(5.1)]
col_x = [Inches(0.8)]
for w in col_widths[:-1]:
    col_x.append(col_x[-1] + w)

add_shape(slide, Inches(0.8), y, Inches(11.2), Inches(0.55), DARK_BLUE)
for i, h in enumerate(headers):
    add_text_box(slide, col_x[i] + Inches(0.15), y + Inches(0.08),
                 col_widths[i], Inches(0.4), h, 14, CYAN, bold=True)

# Table rows
for row_idx, row in enumerate(rows):
    y += Inches(0.6)
    bg_color = CARD_BG if row_idx % 2 == 0 else NAVY
    add_shape(slide, Inches(0.8), y, Inches(11.2), Inches(0.55), bg_color)
    for i, cell in enumerate(row):
        c = WHITE if i == 0 else LIGHT_GRAY
        b = i == 0
        add_text_box(slide, col_x[i] + Inches(0.15), y + Inches(0.08),
                     col_widths[i], Inches(0.4), cell, 13, c, bold=b)

# Total stats row
y += Inches(0.9)
stats = [
    ("10M+", "Total Records"),
    ("4", "File Formats"),
    ("3", "Data Domains"),
    ("Public", "Open Data Sources"),
]
x = Inches(0.8)
for num, label in stats:
    add_stat_box(slide, x, y, Inches(2.6), Inches(1.3), num, label)
    x += Inches(2.85)

add_slide_number(slide, 4, TOTAL_SLIDES)

# ═══════════════════════════════════════════════════════════════
# SLIDE 5: Architecture Diagram
# ═══════════════════════════════════════════════════════════════
slide = prs.slides.add_slide(prs.slide_layouts[6])
add_bg(slide)

add_text_box(slide, Inches(0.8), Inches(0.5), Inches(6), Inches(0.6),
             "SYSTEM DESIGN", 14, CYAN, bold=True)
add_text_box(slide, Inches(0.8), Inches(0.95), Inches(10), Inches(0.7),
             "End-to-End Pipeline Architecture", 36, WHITE, bold=True)

# Orchestration layer
add_shape(slide, Inches(0.5), Inches(1.9), Inches(12.3), Inches(1.4), DARK_BLUE)
add_text_box(slide, Inches(0.7), Inches(2.0), Inches(3), Inches(0.35),
             "APACHE AIRFLOW — ORCHESTRATION LAYER", 12, ORANGE, bold=True)

dag_items = [
    ("Master DAG", "Full pipeline orchestration"),
    ("Ingestion DAG", "Data download & upload"),
    ("Quality DAG", "Validation checks"),
    ("ML DAG", "Model training & deploy"),
]
x = Inches(0.7)
for name, desc in dag_items:
    add_shape(slide, x, Inches(2.45), Inches(2.8), Inches(0.7), CARD_BG)
    add_text_box(slide, x + Inches(0.15), Inches(2.48), Inches(2.5), Inches(0.3),
                 name, 12, ORANGE, bold=True)
    add_text_box(slide, x + Inches(0.15), Inches(2.75), Inches(2.5), Inches(0.3),
                 desc, 10, MUTED)
    x += Inches(3.05)

# Processing layer
add_shape(slide, Inches(0.5), Inches(3.6), Inches(12.3), Inches(3.3), RGBColor(0x12, 0x1A, 0x32))
add_text_box(slide, Inches(0.7), Inches(3.7), Inches(5), Inches(0.35),
             "DATABRICKS — PROCESSING ENGINE", 12, CYAN, bold=True)

# Medallion layers
medal_data = [
    ("BRONZE", "Raw Ingestion", ["Auto Loader pattern", "Schema inference", "Metadata columns", "4 Delta tables"],
     RGBColor(0xCD, 0x7F, 0x32)),
    ("SILVER", "Clean & Enrich", ["Null/outlier removal", "Deduplication", "Feature engineering", "Zone enrichment"],
     RGBColor(0xC0, 0xC0, 0xC0)),
    ("GOLD", "Business Analytics", ["Daily KPI metrics", "Crime analytics", "Weather impact", "Window functions"],
     RGBColor(0xFF, 0xD7, 0x00)),
]
x = Inches(0.7)
for name, subtitle, items, color in medal_data:
    add_shape(slide, x, Inches(4.2), Inches(3.6), Inches(2.5), CARD_BG)
    add_shape(slide, x, Inches(4.2), Inches(3.6), Inches(0.06), color)
    add_text_box(slide, x + Inches(0.2), Inches(4.35), Inches(3.2), Inches(0.3),
                 f"{name} LAYER", 14, color, bold=True)
    add_text_box(slide, x + Inches(0.2), Inches(4.65), Inches(3.2), Inches(0.3),
                 subtitle, 11, MUTED)
    y = Inches(5.05)
    for item in items:
        add_text_box(slide, x + Inches(0.3), y, Inches(3.0), Inches(0.25),
                     f"\u2022  {item}", 11, LIGHT_GRAY)
        y += Inches(0.25)
    x += Inches(3.85)

# Arrow between layers
add_text_box(slide, Inches(4.3), Inches(5.0), Inches(0.5), Inches(0.4),
             "\u25B6", 18, MUTED, alignment=PP_ALIGN.CENTER)
add_text_box(slide, Inches(8.15), Inches(5.0), Inches(0.5), Inches(0.4),
             "\u25B6", 18, MUTED, alignment=PP_ALIGN.CENTER)

add_slide_number(slide, 5, TOTAL_SLIDES)

# ═══════════════════════════════════════════════════════════════
# SLIDE 6: Apache Airflow Features
# ═══════════════════════════════════════════════════════════════
slide = prs.slides.add_slide(prs.slide_layouts[6])
add_bg(slide)

add_text_box(slide, Inches(0.8), Inches(0.5), Inches(6), Inches(0.6),
             "ORCHESTRATION", 14, ORANGE, bold=True)
add_text_box(slide, Inches(0.8), Inches(0.95), Inches(10), Inches(0.7),
             "Apache Airflow — Features Implemented", 36, WHITE, bold=True)

# Left column cards
left_cards = [
    ("DAG Architecture", [
        "4 Production DAGs with dependencies",
        "Task Groups for logical organization",
        "TriggerDagRunOperator (DAG-to-DAG)",
        "Dynamic task generation from config",
    ]),
    ("Flow Control", [
        "BranchPythonOperator (conditional)",
        "XCom for inter-task data passing",
        "Trigger Rules (ALL_DONE, NONE_FAILED)",
        "Pools & Priority Weights",
    ]),
]

right_cards = [
    ("Custom Components", [
        "Custom Operators (DataQualityCheck)",
        "Custom Hooks (DatabricksCustomHook)",
        "Custom Sensors (DBFSFileSensor)",
        "Jinja template rendering",
    ]),
    ("Reliability & Monitoring", [
        "Retries with exponential backoff",
        "SLA monitoring with callbacks",
        "Email notifications on failure",
        "DAG Params for manual triggers",
    ]),
]

y = Inches(2.0)
for title, items in left_cards:
    add_card(slide, Inches(0.5), y, Inches(5.9), Inches(1.8), title, items, ORANGE)
    y += Inches(2.0)

y = Inches(2.0)
for title, items in right_cards:
    add_card(slide, Inches(6.8), y, Inches(5.9), Inches(1.8), title, items, ORANGE)
    y += Inches(2.0)

# Bottom highlight
add_shape(slide, Inches(0.5), Inches(6.2), Inches(12.3), Inches(0.7), DARK_BLUE)
add_text_box(slide, Inches(1), Inches(6.3), Inches(11), Inches(0.5),
             "15+ Airflow concepts demonstrated  |  Production-grade error handling  |  Fully containerized with Docker Compose",
             13, ORANGE, alignment=PP_ALIGN.CENTER)

add_slide_number(slide, 6, TOTAL_SLIDES)

# ═══════════════════════════════════════════════════════════════
# SLIDE 7: Databricks & Delta Lake Features
# ═══════════════════════════════════════════════════════════════
slide = prs.slides.add_slide(prs.slide_layouts[6])
add_bg(slide)

add_text_box(slide, Inches(0.8), Inches(0.5), Inches(6), Inches(0.6),
             "LAKEHOUSE", 14, CYAN, bold=True)
add_text_box(slide, Inches(0.8), Inches(0.95), Inches(10), Inches(0.7),
             "Databricks & Delta Lake — Features Implemented", 36, WHITE, bold=True)

# 3x3 grid of feature cards
features = [
    ("Time Travel", "Query historical versions\nRestore to any point", CYAN),
    ("MERGE (Upsert)", "Incremental updates\nSCD Type 1 pattern", CYAN),
    ("Schema Evolution", "mergeSchema option\nAutomatic column adds", CYAN),
    ("OPTIMIZE + Z-ORDER", "File compaction\nQuery performance tuning", GREEN),
    ("VACUUM", "Storage cleanup\nRetention policies", GREEN),
    ("Change Data Feed", "Track row-level changes\nCDC pipeline support", GREEN),
    ("Table Constraints", "CHECK constraints\nData integrity rules", ORANGE),
    ("CLONE (Deep/Shallow)", "Table duplication\nBackup & staging", ORANGE),
    ("Auto Loader", "Incremental ingestion\ncloudFiles format", ORANGE),
]

x_start = Inches(0.5)
y_start = Inches(2.0)
card_w = Inches(3.9)
card_h = Inches(1.5)

for i, (title, desc, color) in enumerate(features):
    col = i % 3
    row = i // 3
    x = x_start + col * (card_w + Inches(0.25))
    y = y_start + row * (card_h + Inches(0.2))

    add_shape(slide, x, y, card_w, card_h, CARD_BG)
    add_shape(slide, x, y, Inches(0.06), card_h, color)
    add_text_box(slide, x + Inches(0.25), y + Inches(0.15), card_w - Inches(0.4), Inches(0.35),
                 title, 15, color, bold=True)
    add_text_box(slide, x + Inches(0.25), y + Inches(0.55), card_w - Inches(0.4), Inches(0.8),
                 desc, 12, LIGHT_GRAY)

add_slide_number(slide, 7, TOTAL_SLIDES)

# ═══════════════════════════════════════════════════════════════
# SLIDE 8: Data Pipeline Flow (Bronze → Silver → Gold)
# ═══════════════════════════════════════════════════════════════
slide = prs.slides.add_slide(prs.slide_layouts[6])
add_bg(slide)

add_text_box(slide, Inches(0.8), Inches(0.5), Inches(6), Inches(0.6),
             "DATA FLOW", 14, CYAN, bold=True)
add_text_box(slide, Inches(0.8), Inches(0.95), Inches(10), Inches(0.7),
             "Medallion Architecture — Layer Details", 36, WHITE, bold=True)

# Bronze
add_card(slide, Inches(0.5), Inches(2.0), Inches(3.8), Inches(4.5),
         "BRONZE — Raw Ingestion",
         ["Read from DBFS (Parquet, CSV, JSON)",
          "Add metadata: _ingestion_timestamp",
          "Add _source_file, _source_name",
          "SHA-256 row hash for lineage",
          "Schema inference & validation",
          "Delta table with APPEND mode",
          "Auto Loader pattern (streaming)",
          "4 source tables created"],
         RGBColor(0xCD, 0x7F, 0x32), 16, 12)

# Silver
add_card(slide, Inches(4.6), Inches(2.0), Inches(3.8), Inches(4.5),
         "SILVER — Clean & Enrich",
         ["Remove nulls & invalid records",
          "Cap outliers (fare, distance)",
          "Deduplication (window functions)",
          "Time features (hour, day, weekend)",
          "fare_per_mile, tip_percentage",
          "Join with Taxi Zone lookup",
          "Crime severity categorization",
          "Partitioned by year/month"],
         RGBColor(0xC0, 0xC0, 0xC0), 16, 12)

# Gold
add_card(slide, Inches(8.7), Inches(2.0), Inches(3.8), Inches(4.5),
         "GOLD — Business Analytics",
         ["Daily trip KPI aggregations",
          "7-day & 30-day rolling averages",
          "Day-over-day change tracking",
          "Crime trend year-over-year",
          "Weather impact on demand",
          "Cross-dataset correlation",
          "Z-ORDER for query performance",
          "Revenue ranking & percentiles"],
         RGBColor(0xFF, 0xD7, 0x00), 16, 12)

# Arrows
add_text_box(slide, Inches(4.35), Inches(3.8), Inches(0.3), Inches(0.5),
             "\u25B6", 22, MUTED, alignment=PP_ALIGN.CENTER)
add_text_box(slide, Inches(8.45), Inches(3.8), Inches(0.3), Inches(0.5),
             "\u25B6", 22, MUTED, alignment=PP_ALIGN.CENTER)

add_slide_number(slide, 8, TOTAL_SLIDES)

# ═══════════════════════════════════════════════════════════════
# SLIDE 9: ML Pipeline
# ═══════════════════════════════════════════════════════════════
slide = prs.slides.add_slide(prs.slide_layouts[6])
add_bg(slide)

add_text_box(slide, Inches(0.8), Inches(0.5), Inches(6), Inches(0.6),
             "MACHINE LEARNING", 14, GREEN, bold=True)
add_text_box(slide, Inches(0.8), Inches(0.95), Inches(10), Inches(0.7),
             "Taxi Demand Forecasting Pipeline", 36, WHITE, bold=True)

# ML pipeline flow
steps = [
    ("1", "Feature Engineering", "24 features from taxi,\nweather, temporal data", GREEN),
    ("2", "Model Training", "GBT & Random Forest\nvia Spark MLlib Pipeline", CYAN),
    ("3", "Cross-Validation", "3-fold CV with\nhyperparameter grid", ORANGE),
    ("4", "Evaluation", "RMSE, MAE, R\u00B2\nthreshold gates", YELLOW),
    ("5", "MLflow Registry", "Model versioning\n& promotion", GREEN),
]

x = Inches(0.3)
for num, title, desc, color in steps:
    add_shape(slide, x, Inches(2.1), Inches(2.4), Inches(2.0), CARD_BG)
    # Number circle
    add_shape(slide, x + Inches(0.9), Inches(2.25), Inches(0.5), Inches(0.5), color)
    add_text_box(slide, x + Inches(0.9), Inches(2.28), Inches(0.5), Inches(0.45),
                 num, 20, NAVY, bold=True, alignment=PP_ALIGN.CENTER)
    add_text_box(slide, x, Inches(2.85), Inches(2.4), Inches(0.35),
                 title, 14, WHITE, bold=True, alignment=PP_ALIGN.CENTER)
    add_text_box(slide, x + Inches(0.15), Inches(3.25), Inches(2.1), Inches(0.7),
                 desc, 11, LIGHT_GRAY, alignment=PP_ALIGN.CENTER)
    x += Inches(2.55)

# MLflow details section
add_shape(slide, Inches(0.5), Inches(4.5), Inches(5.9), Inches(2.5), CARD_BG)
add_shape(slide, Inches(0.5), Inches(4.5), Inches(5.9), Inches(0.06), GREEN)
add_text_box(slide, Inches(0.8), Inches(4.7), Inches(5), Inches(0.35),
             "MLflow Integration", 18, GREEN, bold=True)
add_bullet_list(slide, Inches(0.8), Inches(5.15), Inches(5.2), Inches(1.6),
                ["Experiment tracking with parameters & metrics",
                 "Model registry with version control",
                 "Automatic logging of Spark ML pipelines",
                 "Conditional deployment based on RMSE/R\u00B2 thresholds"],
                12, LIGHT_GRAY, GREEN)

# Spark MLlib details
add_shape(slide, Inches(6.7), Inches(4.5), Inches(5.9), Inches(2.5), CARD_BG)
add_shape(slide, Inches(6.7), Inches(4.5), Inches(5.9), Inches(0.06), CYAN)
add_text_box(slide, Inches(7.0), Inches(4.7), Inches(5), Inches(0.35),
             "Spark MLlib Pipeline", 18, CYAN, bold=True)
add_bullet_list(slide, Inches(7.0), Inches(5.15), Inches(5.2), Inches(1.6),
                ["VectorAssembler, StringIndexer, OneHotEncoder",
                 "StandardScaler for feature normalization",
                 "GBTRegressor & RandomForestRegressor",
                 "ParamGridBuilder + CrossValidator (3-fold)"],
                12, LIGHT_GRAY, CYAN)

add_slide_number(slide, 9, TOTAL_SLIDES)

# ═══════════════════════════════════════════════════════════════
# SLIDE 10: Data Quality
# ═══════════════════════════════════════════════════════════════
slide = prs.slides.add_slide(prs.slide_layouts[6])
add_bg(slide)

add_text_box(slide, Inches(0.8), Inches(0.5), Inches(6), Inches(0.6),
             "DATA QUALITY", 14, YELLOW, bold=True)
add_text_box(slide, Inches(0.8), Inches(0.95), Inches(10), Inches(0.7),
             "Automated Quality Validation Framework", 36, WHITE, bold=True)

# Quality checks by layer
layers_data = [
    ("Bronze Checks", ORANGE,
     ["Row count thresholds (> 1M rows)",
      "Null percentage validation (< 5%)",
      "Schema consistency verification"]),
    ("Silver Checks", RGBColor(0xC0, 0xC0, 0xC0),
     ["No negative fare amounts",
      "Date range validation",
      "Duplicate detection on key columns",
      "Referential integrity with zones"]),
    ("Gold Checks", RGBColor(0xFF, 0xD7, 0x00),
     ["Date completeness (no gaps)",
      "Data freshness (< 48h)",
      "Metric consistency checks"]),
]

x = Inches(0.5)
for title, color, items in layers_data:
    add_card(slide, x, Inches(2.0), Inches(3.9), Inches(2.6), title, items, color, 16, 12)
    x += Inches(4.1)

# Custom operator section
add_shape(slide, Inches(0.5), Inches(5.0), Inches(12.3), Inches(2.0), DARK_BLUE)
add_text_box(slide, Inches(0.8), Inches(5.2), Inches(5), Inches(0.35),
             "Custom Airflow Components", 18, YELLOW, bold=True)

comp_items = [
    ("DataQualityCheckOperator", "Custom operator with 8 check types, template fields, XCom result pushing"),
    ("Branching on Quality", "BranchPythonOperator routes to alert path if failure rate > 20%"),
    ("Aggregated Reporting", "Quality results collected via XCom and summarized in pipeline metrics"),
]
y = Inches(5.65)
for name, desc in comp_items:
    add_text_box(slide, Inches(1.0), y, Inches(3.5), Inches(0.3), name, 13, YELLOW, bold=True)
    add_text_box(slide, Inches(4.6), y, Inches(7.5), Inches(0.3), desc, 12, LIGHT_GRAY)
    y += Inches(0.35)

add_slide_number(slide, 10, TOTAL_SLIDES)

# ═══════════════════════════════════════════════════════════════
# SLIDE 11: SQL Analytics
# ═══════════════════════════════════════════════════════════════
slide = prs.slides.add_slide(prs.slide_layouts[6])
add_bg(slide)

add_text_box(slide, Inches(0.8), Inches(0.5), Inches(6), Inches(0.6),
             "ANALYTICS", 14, CYAN, bold=True)
add_text_box(slide, Inches(0.8), Inches(0.95), Inches(10), Inches(0.7),
             "SQL Analytics & Business Intelligence", 36, WHITE, bold=True)

# SQL features in two columns
left_items = [
    ("Executive Dashboard KPIs", [
        "Daily trip count with 7-day & 30-day rolling averages",
        "Revenue ranking using DENSE_RANK window function",
        "Day-over-day change percentage tracking",
    ]),
    ("Revenue Analysis", [
        "Top-performing zones by revenue per trip",
        "Borough-level aggregation with HAVING filters",
        "Hourly demand heatmap (day x hour matrix)",
    ]),
    ("Cross-Dataset Correlation", [
        "Crime rate vs taxi demand by day",
        "Trips-per-crime ratio analysis",
        "Weather impact on revenue per trip",
    ]),
]

right_items = [
    ("Advanced SQL Patterns", [
        "Common Table Expressions (CTEs)",
        "Multiple window functions (LAG, LEAD, RANK)",
        "UNION ALL for cross-table summaries",
    ]),
    ("Crime Trend Analytics", [
        "Year-over-year comparison by crime type",
        "Severity-weighted scoring system",
        "Arrest rate and night incident patterns",
    ]),
    ("Data Quality Summary", [
        "Row counts across all 9 tables",
        "Bronze → Silver → Gold lineage",
        "Freshness and completeness metrics",
    ]),
]

y = Inches(2.0)
for title, items in left_items:
    add_card(slide, Inches(0.5), y, Inches(5.9), Inches(1.55), title, items, CYAN, 15, 11)
    y += Inches(1.7)

y = Inches(2.0)
for title, items in right_items:
    add_card(slide, Inches(6.8), y, Inches(5.9), Inches(1.55), title, items, CYAN, 15, 11)
    y += Inches(1.7)

add_slide_number(slide, 11, TOTAL_SLIDES)

# ═══════════════════════════════════════════════════════════════
# SLIDE 12: Tech Stack
# ═══════════════════════════════════════════════════════════════
slide = prs.slides.add_slide(prs.slide_layouts[6])
add_bg(slide)

add_text_box(slide, Inches(0.8), Inches(0.5), Inches(6), Inches(0.6),
             "TECHNOLOGY", 14, CYAN, bold=True)
add_text_box(slide, Inches(0.8), Inches(0.95), Inches(10), Inches(0.7),
             "Tech Stack & Tools", 36, WHITE, bold=True)

tech_categories = [
    ("Orchestration", [("Apache Airflow 2.8", "Workflow scheduling & monitoring"),
                        ("Docker Compose", "Containerized infrastructure"),
                        ("PostgreSQL 14", "Airflow metadata database")],
     ORANGE),
    ("Processing", [("Databricks Community", "Unified analytics platform"),
                     ("Apache Spark / PySpark", "Distributed data processing"),
                     ("Delta Lake 3.0", "ACID lakehouse storage")],
     CYAN),
    ("ML & Analytics", [("Spark MLlib", "Distributed machine learning"),
                         ("MLflow", "Experiment tracking & model registry"),
                         ("Spark SQL", "Analytics & BI queries")],
     GREEN),
    ("Data Quality", [("Custom Operators", "8 check types implemented"),
                       ("Great Expectations", "Data validation framework"),
                       ("Python 3.10", "Scripting & automation")],
     YELLOW),
]

x = Inches(0.5)
for cat_name, tools, color in tech_categories:
    add_shape(slide, x, Inches(2.0), Inches(2.95), Inches(4.5), CARD_BG)
    add_shape(slide, x, Inches(2.0), Inches(2.95), Inches(0.06), color)
    add_text_box(slide, x + Inches(0.2), Inches(2.2), Inches(2.55), Inches(0.35),
                 cat_name, 16, color, bold=True)

    y = Inches(2.65)
    for tool, desc in tools:
        add_text_box(slide, x + Inches(0.2), y, Inches(2.55), Inches(0.3),
                     tool, 13, WHITE, bold=True)
        add_text_box(slide, x + Inches(0.2), y + Inches(0.28), Inches(2.55), Inches(0.25),
                     desc, 10, MUTED)
        y += Inches(0.65)
    x += Inches(3.15)

add_slide_number(slide, 12, TOTAL_SLIDES)

# ═══════════════════════════════════════════════════════════════
# SLIDE 13: Key Metrics / Results
# ═══════════════════════════════════════════════════════════════
slide = prs.slides.add_slide(prs.slide_layouts[6])
add_bg(slide)

add_text_box(slide, Inches(0.8), Inches(0.5), Inches(6), Inches(0.6),
             "RESULTS", 14, GREEN, bold=True)
add_text_box(slide, Inches(0.8), Inches(0.95), Inches(10), Inches(0.7),
             "Key Metrics & Achievements", 36, WHITE, bold=True)

# Big stat boxes - 2 rows of 3
metrics = [
    ("10M+", "Records Processed", CYAN),
    ("4", "Data Formats Ingested", ORANGE),
    ("9", "Delta Lake Features", GREEN),
    ("4", "Airflow DAGs Built", ORANGE),
    ("7+", "Quality Check Types", YELLOW),
    ("< 4h", "Pipeline SLA", CYAN),
]

for i, (num, label, color) in enumerate(metrics):
    col = i % 3
    row = i // 3
    x = Inches(0.5) + col * Inches(4.15)
    y = Inches(2.0) + row * Inches(1.8)

    add_shape(slide, x, y, Inches(3.9), Inches(1.5), CARD_BG)
    add_shape(slide, x, y + Inches(1.45), Inches(3.9), Inches(0.05), color)
    add_text_box(slide, x, y + Inches(0.15), Inches(3.9), Inches(0.7),
                 num, 42, color, bold=True, alignment=PP_ALIGN.CENTER)
    add_text_box(slide, x, y + Inches(0.9), Inches(3.9), Inches(0.4),
                 label, 14, LIGHT_GRAY, alignment=PP_ALIGN.CENTER)

# Highlights
add_shape(slide, Inches(0.5), Inches(5.8), Inches(12.3), Inches(1.2), DARK_BLUE)
add_text_box(slide, Inches(0.8), Inches(5.95), Inches(4), Inches(0.35),
             "Project Highlights", 16, WHITE, bold=True)
highlights_text = [
    "\u2713  Production-grade pipeline with error handling, retries, and SLA monitoring",
    "\u2713  Comprehensive Delta Lake features: Time Travel, MERGE, CDC, Constraints, CLONE",
    "\u2713  End-to-end ML pipeline with MLflow tracking, cross-validation, and conditional deployment",
]
y = Inches(6.35)
for h in highlights_text:
    add_text_box(slide, Inches(1.0), y, Inches(11), Inches(0.25), h, 12, GREEN)
    y += Inches(0.27)

add_slide_number(slide, 13, TOTAL_SLIDES)

# ═══════════════════════════════════════════════════════════════
# SLIDE 14: Thank You
# ═══════════════════════════════════════════════════════════════
slide = prs.slides.add_slide(prs.slide_layouts[6])
add_bg(slide)

# Top accent bar
add_shape(slide, Inches(0), Inches(0), Inches(13.333), Inches(0.06), CYAN)

add_text_box(slide, Inches(1), Inches(2.0), Inches(11), Inches(1.0),
             "Thank You", 52, WHITE, bold=True, alignment=PP_ALIGN.CENTER)

add_shape(slide, Inches(5.5), Inches(3.1), Inches(2.3), Inches(0.05), CYAN)

add_text_box(slide, Inches(2), Inches(3.5), Inches(9), Inches(0.5),
             "Urban Transportation & Safety Analytics Pipeline",
             20, LIGHT_GRAY, alignment=PP_ALIGN.CENTER)

# Links
add_text_box(slide, Inches(2), Inches(4.5), Inches(9), Inches(0.4),
             "github.com/YOUR_USERNAME/urban-analytics-pipeline",
             16, CYAN, alignment=PP_ALIGN.CENTER)

# Tech tags at bottom
tags = ["Airflow", "Databricks", "Delta Lake", "PySpark", "MLlib", "MLflow", "Docker"]
x = Inches(2.2)
for tag in tags:
    tw = Inches(1.2)
    add_shape(slide, x, Inches(5.5), tw, Inches(0.38), CARD_BG)
    add_text_box(slide, x, Inches(5.53), tw, Inches(0.32),
                 tag, 10, MUTED, alignment=PP_ALIGN.CENTER)
    x += tw + Inches(0.12)

add_slide_number(slide, 14, TOTAL_SLIDES)

# ═══════════════════════════════════════════════════════════════
# SAVE
# ═══════════════════════════════════════════════════════════════
output_path = r"Z:\batchprocess\urban-analytics-pipeline\presentation\Urban_Analytics_Pipeline.pptx"
os.makedirs(os.path.dirname(output_path), exist_ok=True)
prs.save(output_path)
print(f"Presentation saved to: {output_path}")
print(f"Total slides: {len(prs.slides)}")
