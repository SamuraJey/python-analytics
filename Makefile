REPORTS_DIR ?=

.PHONY: dashboard
dashboard:
	uv run --extra dashboard streamlit run src/analyzer/dashboard.py \
		--server.address=127.0.0.1 --server.headless=true \
		$(if $(REPORTS_DIR),-- --reports-dir "$(REPORTS_DIR)")
