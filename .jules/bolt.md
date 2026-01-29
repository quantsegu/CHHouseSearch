# Bolt Journal - Critical Learnings

## 2026-01-29 - Initializing Performance Improvements
**Learning:** Initial assessment of the property manager application identified missing Streamlit caching on expensive database queries and external API calls (OpenRouteService), and inefficient Pandas .apply() operations.
**Action:** Implementing @st.cache_data for DB/API calls and vectorizing Pandas operations to significantly reduce latency and CPU usage.
