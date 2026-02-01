## 2025-02-18 - [Vectorization and Caching in Streamlit]
**Learning:** Streamlit apps rerun the entire script on every user interaction. Expensive database queries and iterative Pandas operations (.apply(axis=1)) in the main execution path significantly degrade UI responsiveness as data grows.
**Action:** Always use @st.cache_data for database/API calls and prefer vectorized Pandas operations over .apply() for derived columns. Invalidate caches surgically using function.clear() when underlying data changes.
