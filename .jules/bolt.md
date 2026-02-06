# Bolt's Performance Journal

## 2026-02-06 - [Vectorization & Caching Boost]
**Learning:** Replacing row-wise `.apply(axis=1)` with vectorized Pandas operations for derived columns yielded a measurable ~2-4x speedup. Caching database and API calls with `@st.cache_data` is essential for Streamlit responsiveness to avoid network latency on every rerun.
**Action:** Always look for `.apply()` or loops over DataFrames and replace with vectorized operations using `pd.to_numeric` and Series arithmetic. Use surgical cache invalidation with `.clear()` instead of `st.cache_data.clear()` to preserve unrelated cached data.
