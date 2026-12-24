"""Compare forecast methods on the monthly revenue mart (decision 15).

Reads a CSV export of gold.mart_monthly_revenue (month, net_product_revenue_cad,
is_partial_month) and prints one-month-ahead errors for three methods on the
same backtest months. Needs pandas and statsmodels:

    pip install pandas statsmodels
    python scripts/forecast_backtest.py monthly.csv
"""
import sys
import warnings

import numpy as np
import pandas as pd
from statsmodels.tsa.statespace.sarimax import SARIMAX

warnings.filterwarnings("ignore")


def seasonal_naive(train: pd.Series, h: int) -> np.ndarray:
    return np.array([train.iloc[-12 + i] for i in range(h)])


def seasonal_naive_with_drift(train: pd.Series, h: int) -> np.ndarray:
    yoy = (train.iloc[12:].values / train.iloc[:-12].values).mean()
    return seasonal_naive(train, h) * yoy


def sarima(train: pd.Series, h: int) -> np.ndarray:
    fit = SARIMAX(np.log(train.values), order=(1, 0, 0), seasonal_order=(0, 1, 0, 12)).fit(disp=False)
    return np.exp(fit.forecast(h))


def main(path: str) -> None:
    d = pd.read_csv(path, parse_dates=["month"])
    d = d[~d["is_partial_month"].astype(str).str.lower().eq("true")].set_index("month")
    y = d["net_product_revenue_cad"].astype(float)
    months = y.index[-6:]  # SARIMA needs about 18 months of history, so compare on the last 6
    for name, fn in [("seasonal naive", seasonal_naive), ("seasonal naive + drift", seasonal_naive_with_drift),
                     ("SARIMA (1,0,0)(0,1,0)12 on log", sarima)]:
        errs = [(fn(y[y.index < t], 1)[0] - y[t]) / y[t] for t in months]
        print(f"{name:32s} MAPE {np.mean(np.abs(errs)):.1%}  ({', '.join(f'{e:+.1%}' for e in errs)})")
    year = y.index[-11:]
    est = sum(y[t - pd.DateOffset(months=12)] for t in year)
    print(f"Seasonal naive, total of last 11 months: error {est / y[year].sum() - 1:+.1%}")


if __name__ == "__main__":
    main(sys.argv[1])
