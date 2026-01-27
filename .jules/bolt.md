# Bolt's Performance Journal - Interesting Charts

## 2025-05-15 - Initial Performance Audit
**Learning:** Found that the application uses `.apply(axis=1)` for calculating derived columns on every rerun. While the dataset is currently small, this is a classic O(n) bottleneck that can be avoided with vectorized Pandas operations. Also identified un-cached external API calls for geocoding and routing which significantly slow down data entry.
**Action:** Replace `.apply(axis=1)` with vectorized operations. Add `@st.cache_data` to API-dependent functions.

## 2025-05-15 - Vectorization Speedup
**Learning:** Vectorizing the mortgage and price calculations yielded a 3.8x speedup on a 10,000 row sample. Using `pd.to_numeric` with string replacement is significantly more efficient than row-wise lambda functions for cleaning and converting data.
**Action:** Always prefer vectorized operations for cleaning and calculating derived columns in Pandas.
