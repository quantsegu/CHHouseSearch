# Bolt's Performance Journal

## 2025-01-31 - [Vectorization & Caching]
**Learning:** Replacing row-wise `.apply()` with vectorized Pandas operations (`pd.to_numeric`, Series arithmetic) yielded a ~3.8x speedup on synthetic data. Caching API calls and database loads with `@st.cache_data` significantly improved UI responsiveness during reruns.
**Action:** Always look for `.apply(axis=1)` in Pandas-heavy Streamlit apps and prioritize vectorization and surgical cache invalidation.

## 2025-01-31 - [Minimal Dependencies]
**Learning:** `numpy` is often not strictly necessary for NaN handling in Pandas Series; using `None` or `float('nan')` avoids adding a new top-level dependency if it's not already explicitly in `requirements.txt`.
**Action:** Use `None` for setting missing values in float-convertible Pandas columns to keep dependencies lean.
