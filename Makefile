.PHONY: install synthetic pipeline test dashboard mcp tf-check tf-lint tf-sec compose-check shellcheck bundle deploy initial-load run-pipeline smoke
PY ?= python
TF  = terraform -chdir=infra/terraform

install:        ## exact tested versions
	pip install -r requirements-dev.lock.txt
synthetic:      ## regenerate the synthetic OEM demo data (deterministic, seed 42)
	PYTHONPATH=src $(PY) -m evsg.synthetic.generate --out data/synthetic
pipeline:       ## bronze -> silver -> validate -> gold (public + product tables)
	PYTHONPATH=src $(PY) -m evsg.pipeline all
test:
	$(PY) -m pytest -q
dashboard:
	PYTHONPATH=src streamlit run src/evsg/dashboard/app.py
mcp:
	PYTHONPATH=src $(PY) -m evsg.mcp_server.server
tf-check:       ## format + validate (no AWS calls)
	$(TF) fmt -check -recursive && $(TF) init -backend=false -input=false && $(TF) validate
tf-lint:
	cd infra/terraform && tflint
tf-sec:         ## security policy scan; every skip carries a written reason
	checkov -d infra/terraform --framework terraform --quiet --compact
compose-check:
	COMPOSE_PROFILES=streaming,mcp,jobs docker compose -f docker/docker-compose.yml config --quiet
shellcheck:
	shellcheck -S warning scripts/*.sh scripts/ec2/*.sh
bundle:
	scripts/bundle.sh dist/evsg-bundle.tgz
initial-load:   ## needs AWS credentials and a terraform apply
	scripts/initial_load.sh
deploy:
	scripts/deploy.sh
run-pipeline:
	scripts/run_pipeline.sh
smoke:
	scripts/smoke_test.sh
