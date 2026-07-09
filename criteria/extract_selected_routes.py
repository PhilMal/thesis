"""
Τραβάει ΣΥΓΚΕΚΡΙΜΕΝΑ route_codes από το τεράστιο joblib με streaming,
χωρίς να φορτώσει ολόκληρα τα ~7GB στη RAM.

Δομή pack (από BUS-HERE.ipynb):
  pack = {
    'best_model_name', 'best_model', 'feature_cols', 'cat_cols',
    'cat_categories', 'metrics', 'y_test', 'y_pred', 'y_median', 'y_iqr'
  }

ΠΡΟΣΟΧΗ: το route_code (κλειδί του top-level dict) γράφεται στο ΤΕΛΟΣ του
pickle, οπότε το streaming διαβάζει σχεδόν όλο το αρχείο -> ~5-15 λεπτά.
Η RAM μένει χαμηλά γιατί πετάμε ό,τι δεν χρειαζόμαστε.
"""
import sys
import pickle
import numpy as np
from joblib.numpy_pickle import NumpyUnpickler, _validate_fileobject_and_memmap

# ---------- ΡΥΘΜΙΣΕΙΣ ----------
PATH = r"C:\Users\phili\Downloads\results_with_pred_here-001.joblib"
OUT  = r"C:\Users\phili\Desktop\RESULTS_code_fig\selected_here.npz"
# Τα route_codes που θες (float, γιατί το route_code σου είναι float64).
# Αν στο joblib είναι strings, το script τα βρίσκει ούτως ή άλλως (σύγκριση by str).
WANT = [2018.0, 2951.0, 3087.0, 3487.0, 5120.0]
# --------------------------------

# Κλειδιά σύγκρισης ανεξάρτητα από τύπο (float/int/str): κανονικοποίηση σε str
def norm_key(x):
    try:
        f = float(x)
        # 3494.0 -> "3494"  ώστε float και string να ταιριάζουν
        return str(int(f)) if f == int(f) else str(f)
    except (ValueError, TypeError):
        return str(x)

WANT_SET = {norm_key(w) for w in WANT}

class _Stop(Exception):
    pass

found = {}   # norm_key -> dict

def grab(rc, pack):
    key = norm_key(rc)
    if key not in WANT_SET or key in found or not isinstance(pack, dict):
        return
    # feature names
    names = pack.get('feature_cols')
    # best model + ονόματα μοντέλων
    best_name = pack.get('best_model_name')
    best_model = pack.get('best_model')
    fi = getattr(best_model, 'feature_importances_', None) if best_model is not None else None

    # importance ΑΝΑ μοντέλο (από το metrics), για να έχεις όλες τις επιλογές
    per_model_imp = {}
    metrics = pack.get('metrics', {})
    if isinstance(metrics, dict):
        for mname, mres in metrics.items():
            mdl = mres.get('model') if isinstance(mres, dict) else None
            imp = getattr(mdl, 'feature_importances_', None) if mdl is not None else None
            if imp is not None:
                per_model_imp[mname] = np.asarray(imp, float).ravel()

    found[key] = {
        'route_code':    key,
        'best_model_name': str(best_name),
        'names':         list(names) if names is not None else None,
        'best_importance': np.asarray(fi, float).ravel() if fi is not None else None,
        'per_model_imp': per_model_imp,
        'y_true':        np.asarray(pack.get('y_test'), float).ravel(),
        'y_pred':        np.asarray(pack.get('y_pred'), float).ravel(),
    }
    print(f"  ✓ route {key}  best={best_name}  "
          f"({len(found)}/{len(WANT_SET)})", flush=True)
    if len(found) >= len(WANT_SET):
        raise _Stop()

class Picker(NumpyUnpickler):
    def load_setitems(self):
        items = self.pop_mark()
        d = self.stack[-1]
        for i in range(0, len(items), 2):
            d[items[i]] = items[i + 1]
            grab(items[i], items[i + 1])
    def load_setitem(self):
        v = self.stack.pop(); k = self.stack.pop(); d = self.stack[-1]
        d[k] = v
        grab(k, v)

Picker.dispatch = NumpyUnpickler.dispatch.copy()
Picker.dispatch[pickle.SETITEMS[0]] = Picker.load_setitems
Picker.dispatch[pickle.SETITEM[0]]  = Picker.load_setitem

print(f"Ψάχνω τα routes {sorted(WANT_SET)} στο {PATH}")
print("(διαβάζει σχεδόν όλο το αρχείο — υπομονή, ~5-15 λεπτά)", flush=True)
import time; t0 = time.time()

with open(PATH, "rb") as f:
    with _validate_fileobject_and_memmap(f, PATH, mmap_mode=None) as (fobj, _mm):
        up = Picker(PATH, fobj, True, mmap_mode=None)
        try:
            up.load()
            print("(έφτασε στο τέλος)", flush=True)
        except _Stop:
            print("(βρέθηκαν όλα — σταμάτησε νωρίς)", flush=True)

print(f"Χρόνος: {time.time()-t0:.0f}s")

if found:
    keys = list(found.keys())
    np.savez(
        OUT,
        route_codes=np.array(keys),
        best_model_names=np.array([found[k]['best_model_name'] for k in keys]),
        names=np.array([found[k]['names'] for k in keys], dtype=object),
        best_importance=np.array([found[k]['best_importance'] for k in keys], dtype=object),
        per_model_imp=np.array([found[k]['per_model_imp'] for k in keys], dtype=object),
        y_true=np.array([found[k]['y_true'] for k in keys], dtype=object),
        y_pred=np.array([found[k]['y_pred'] for k in keys], dtype=object),
    )
    print(f"Αποθηκεύτηκε: {OUT}")
missing = WANT_SET - set(found)
if missing:
    print(f"⚠ ΔΕΝ βρέθηκαν: {missing}  (λάθος route_code ή δεν υπάρχει στο HERE)")
