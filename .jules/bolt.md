## 2026-01-30 - Streamlit Rerun Optimization
**Learning:** In Streamlit applications, every rerun executes the entire script. Caching database and API results is critical for responsiveness, and vectorizing Pandas calculations is significantly faster than using .apply(axis=1) for derived columns, especially as the dataset grows.
**Action:** Always check for .apply(axis=1) and redundant I/O in Streamlit apps and prioritize vectorization and caching with surgical invalidation.
