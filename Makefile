.PHONY: install pipeline test dashboard mcp tf-check
install:
	pip install -r requirements-dev.txt
pipeline:
	python -m evsg.pipeline all
test:
	pytest -q
dashboard:
	streamlit run src/evsg/dashboard/app.py
mcp:
	python -m evsg.mcp_server.server
tf-check:
	terraform -chdir=infra/terraform fmt -check -recursive && terraform -chdir=infra/terraform init -backend=false && terraform -chdir=infra/terraform validate
