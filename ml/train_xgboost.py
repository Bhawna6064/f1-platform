"""
ml/train_xgboost.py
XGBoost points predictor trained on Silver layer.

FIX: Season comes in as `category` dtype from Parquet partitioning — cast to int.
FIX: FullName/Constructor are strings — encode with LabelEncoder before passing to XGBoost.
"""

import os
import pandas as pd
import numpy as np
from sklearn.model_selection import train_test_split
from sklearn.metrics import mean_squared_error, r2_score
from sklearn.preprocessing import LabelEncoder
import xgboost as xgb
import mlflow
import mlflow.xgboost

SILVER_PATH = "data/parquet/silver"
os.makedirs("models", exist_ok=True)

mlflow.set_tracking_uri("mlruns")
mlflow.set_experiment("f1-lap-prediction")

# ── load ───────────────────────────────────────────────────────────────────────
df = pd.read_parquet(SILVER_PATH)
print(f"Loaded {len(df)} rows from Silver layer")

# FIX: cast Season from category to int
df["Season"] = df["Season"].astype(int)

# FIX: encode string columns
le_constructor = LabelEncoder()
le_driver      = LabelEncoder()
df["constructor_enc"] = le_constructor.fit_transform(df["Constructor"])
df["driver_enc"]      = le_driver.fit_transform(df["FullName"])

FEATURES = ["Season", "Races_Entered", "constructor_enc", "driver_enc"]
TARGET   = "Total_Points"

df = df.dropna(subset=FEATURES + [TARGET])
print(f"Training on {len(df)} rows")
print(df[FEATURES + [TARGET]].head())

X = df[FEATURES].astype(float)
y = df[TARGET].astype(float)

X_train, X_test, y_train, y_test = train_test_split(
    X, y, test_size=0.2, random_state=42
)

# ── train ──────────────────────────────────────────────────────────────────────
params = {
    "n_estimators":  200,
    "max_depth":     4,
    "learning_rate": 0.05,
    "subsample":     0.8,
    "random_state":  42,
}

with mlflow.start_run(run_name="xgboost-baseline"):
    mlflow.log_params(params)

    model = xgb.XGBRegressor(**params)
    model.fit(X_train, y_train, eval_set=[(X_test, y_test)], verbose=False)

    preds = model.predict(X_test)
    rmse  = float(np.sqrt(mean_squared_error(y_test, preds)))
    r2    = float(r2_score(y_test, preds))

    mlflow.log_metric("rmse", rmse)
    mlflow.log_metric("r2",   r2)
    mlflow.xgboost.log_model(model, "xgboost_model")

    print(f"\nRMSE : {rmse:.3f}")
    print(f"R²   : {r2:.3f}")

    imp = pd.Series(model.feature_importances_, index=FEATURES).sort_values(ascending=False)
    print("\nFeature importances:")
    print(imp.to_string())

model.save_model("models/xgboost_f1.json")
print("\nModel saved → models/xgboost_f1.json")
print("MLflow UI → run:  mlflow ui --backend-store-uri mlruns")
