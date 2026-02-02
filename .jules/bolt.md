## 2025-05-22 - [Vectorization & Caching in Streamlit]
**Learning:** In Streamlit apps that rerun frequently, row-wise `.apply(axis=1)` and redundant database calls are the primary bottlenecks. Vectorizing calculations and caching DB reads with surgical invalidation provide the most immediate performance gains.
**Action:** Always check for `.apply()` calls and uncached DB queries in Streamlit script main loops. Use `@st.cache_data` and `.clear()` for data that changes.
