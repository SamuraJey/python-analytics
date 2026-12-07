REPORTS_DIR ?= data/production/analytics

.PHONY: dashboard
dashboard:
	uv run --extra dashboard streamlit run src/analyzer/dashboard.py \
		--server.address=127.0.0.1 --server.headless=true \
		-- --reports-dir "$(REPORTS_DIR)"
