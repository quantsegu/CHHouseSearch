## 2025-05-24 - Optimized calculations and added caching
**Learning:** Replacing row-wise `.apply(axis=1)` with vectorized Pandas operations for derived columns yielded a measurable ~3.88x speedup. Streamlit caching with surgical invalidation significantly improves UI responsiveness by avoiding redundant database and API calls.
**Action:** Use vectorized operations for any derived columns and implement `@st.cache_data` with explicit `.clear()` invalidation on data updates.
