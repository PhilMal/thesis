# Κώδικας — Πρόβλεψη Χρόνου Μετακίνησης Λεωφορείων Αθήνας

Κώδικας της διπλωματικής για την πρόβλεψη του χρόνου μετακίνησης (στάση-σε-στάση) των λεωφορείων του ΟΑΣΑ, με δύο εναλλακτικές πηγές δεδομένων κυκλοφορίας:

- **Σενάριο A — Taxi:** GPS δεδομένα από στόλο 819 ταξί (~476Μ εγγραφές, Νοε 2024 – Οκτ 2025)
- **Σενάριο B — HERE:** δεδομένα κυκλοφορίας HERE (~435Μ εγγραφές, Ιουν 2023 – Ιουν 2024)

Δεδομένα λεωφορείων: ~436Μ event-based εγγραφές ΟΑΣΑ (Μαϊ 2023 – Οκτ 2025). Συμπληρωματικές πηγές: GTFS shapes (γεωμετρίες διαδρομών), οδικό δίκτυο OSM/QGIS & HERE links, Open-Meteo API (καιρός).

> Πλήρης οπτικοποίηση του pipeline: `../pipeline_graph.html`

## Δομή φακέλων

```
codes/
├── mapmathing/          # Map-matching: αντιστοίχιση GPS → οδικά τμήματα
│   ├── shapes.ipynb                     # Επεξεργασία γεωμετριών GTFS
│   ├── taxi_road_segmentation_v3.ipynb  # Ταξί GPS → road segments (sjoin_nearest)
│   ├── bus_taxi_segm_v3.ipynb           # Λεωφορεία → road segments (σενάριο Taxi)
│   └── bus_here_segmentation_v3.ipynb   # Λεωφορεία → HERE links (σενάριο HERE)
│
├── pipeline/            # Καθαρισμός, παραγωγή χαρακτηριστικών, συγχώνευση
│   ├── taxi.ipynb                   # Καθαρισμός ταξί + χαρακτηριστικά κίνησης
│   ├── here.ipynb                   # Καθαρισμός δεδομένων HERE
│   ├── oasa_scenario_a_taxi.ipynb   # Επεξεργασία λεωφορείων + merge → Dataset A (Bus+Taxi)
│   ├── oasa_scenario_b_here.ipynb   # Επεξεργασία λεωφορείων + merge → Dataset B (Bus+HERE)
│   └── criteria_comparison_v2.ipynb # Σύγκριση κριτηρίων/σεναρίων
│
├── machine_learning/    # Εκπαίδευση & αξιολόγηση μοντέλων
│   ├── bus_taxi.ipynb   # ML στο Dataset A (Bus + Taxi)
│   └── bus_here.ipynb   # ML στο Dataset B (Bus + HERE)
│
└── criteria/            # Επιλογή διαδρομών & ανάλυση αποτελεσμάτων
    ├── extract_selected_routes.py   # Εξαγωγή επιλεγμένων διαδρομών
    ├── last_criteria.ipynb          # Τελικά κριτήρια επιλογής
    ├── criteria_comparison.ipynb    # Σύγκριση κριτηρίων (παλαιότερη έκδοση)
    └── fig_selected_*.png           # Feature importance & actual-vs-predicted
```

## Ροή εκτέλεσης (pipeline)

1. **Map-matching** (`mapmathing/`): αντιστοίχιση σημείων GPS ταξί και γεγονότων λεωφορείων στο οδικό δίκτυο (nearest-neighbor, `sjoin_nearest`) και επεξεργασία GTFS shapes.
2. **Καθαρισμός** (`pipeline/taxi.ipynb`, `pipeline/here.ipynb`): φίλτρα Αθήνας & ακραίων τιμών, διόρθωση συντεταγμένων/timezone (Europe/Athens), αντιστοίχιση road_id / link_id.
3. **Παραγωγή χαρακτηριστικών:**
   - *Ταξί:* speed lags, rolling mean/std, occupancy rate, Space Mean Speed, Congestion Index, shockwave κ.ά. ανά road_id × time bucket
   - *Χρονικά/καιρός/διαδρομή:* κυκλικά sin/cos, ώρες αιχμής, αργίες, temp_c, rain_mm, prev_travel_time, route_progress
   - *Time bucket:* κοινό παράθυρο 15' με μετατόπιση −10' για αποφυγή data leakage
4. **Συγχώνευση** (DuckDB, `oasa_scenario_*.ipynb`): stop-pairs × οδικά τμήματα, κατάσταση κυκλοφορίας 0/15/30/45' πριν, ιεραρχική συμπλήρωση μέσων τιμών.
   - Dataset A (Bus+Taxi): 22.705.068 × 56, 139 διαδρομές
   - Dataset B (Bus+HERE): 23.623.628 × 44, 164 διαδρομές
5. **ML** (`machine_learning/`): LightGBM, XGBoost, CatBoost ανά διαδρομή (route_code), χρονικός διαχωρισμός 80/20, μόνο διαδρομές με ≥4.000 εγγραφές. Στόχος: `time_between_stops` (sec).
6. **Αξιολόγηση** (`criteria/`): MAE, R² ανά ώρα/διαδρομή/αιχμή/καιρό — 136 κοινές διαδρομές για άμεση σύγκριση σεναρίων.

## Δεδομένα

Τα notebooks διαβάζουν από τον φάκελο `../data/`:

| Φάκελος | Περιεχόμενο |
|---|---|
| `data/raw_data/` | Ακατέργαστα δεδομένα ταξί, ΟΑΣΑ, HERE (parquet/csv) |
| `data/GTFS/` | GTFS (routes, stops, trips, shapes) |
| `data/streets/` | Οδικό δίκτυο Αθήνας (shapefile, gpkg) |
| `data/before_merge/` | Καθαρισμένα datasets πριν τη συγχώνευση |
| `data/after_merge/` | Τελικά datasets A & B |
| `data/joblib/` | Αποτελέσματα μοντέλων & προβλέψεις |

## Βασικές βιβλιοθήκες

pandas, geopandas (sjoin_nearest), DuckDB, LightGBM, XGBoost, CatBoost, shapely, joblib
