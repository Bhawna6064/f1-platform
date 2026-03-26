"""
api/main.py
FastAPI prediction endpoint — serves the trained XGBoost model.

Run:  uvicorn api.main:app --reload
"""

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
import xgboost as xgb
import numpy as np
import os

app = FastAPI(title="F1 Points Predictor", version="1.0")

MODEL_PATH = "models/xgboost_f1.json"
model: xgb.XGBRegressor | None = None


@app.on_event("startup")
def load_model():
    global model
    if not os.path.exists(MODEL_PATH):
        print(f"WARNING: Model not found at {MODEL_PATH}. Train it first.")
        return
    model = xgb.XGBRegressor()
    model.load_model(MODEL_PATH)
    print("Model loaded.")


class PredictionRequest(BaseModel):
    season: int = 2023
    races_entered: int = 10
    constructor_enc: int = 0   # encoded index — see LabelEncoder in train script
    driver_enc: int = 0


class PredictionResponse(BaseModel):
    predicted_total_points: float


@app.get("/health")
def health():
    return {"status": "ok", "model_loaded": model is not None}


@app.post("/predict", response_model=PredictionResponse)
def predict(req: PredictionRequest):
    if model is None:
        raise HTTPException(status_code=503, detail="Model not loaded")
    X = np.array([[req.season, req.races_entered,
                   req.constructor_enc, req.driver_enc]])
    pred = float(model.predict(X)[0])
    return PredictionResponse(predicted_total_points=pred)
