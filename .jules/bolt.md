# Bolt's Journal - Critical Learnings

## 2025-05-22 - Surgical Cache Invalidation in Streamlit
**Learning:** In Streamlit apps with mixed data sources (DB and external APIs), using global cache invalidation (`st.cache_data.clear()`) is a performance anti-pattern. It forces expensive API re-fetches (like geocoding) just because a DB row changed.
**Action:** Always use surgical invalidation (`function_name.clear()`) to target only the specific data that changed.

## 2025-05-22 - Streamlit Initialization Order
**Learning:** `st.set_page_config` must be the absolute first Streamlit command. Calling `st.title` or even accessing `st.session_state` before it can cause crashes or inconsistent UI state.
**Action:** Place `st.set_page_config` immediately after imports and environment loading.
