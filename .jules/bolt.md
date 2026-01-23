## 2025-05-14 - [Surgical Cache Invalidation in Streamlit]
**Learning:** In Streamlit, using `st.cache_data.clear()` is a "sledgehammer" approach that wipes all cached data across the entire application. When dealing with mixed cached data (e.g., fast database queries vs. slow external API calls), it is better to use the `.clear()` method on specific decorated functions (e.g., `my_function.clear()`).
**Action:** Always prefer targeted cache invalidation for specific functions to preserve expensive cached data that hasn't changed.
