PYTHON ?= python3

.PHONY: help generate test test-rq3 compare audit smoke clean-caches clean-output

help:
	@echo 'make generate     # build the retained five-workload matrix under data/output/'
	@echo 'make test         # main generator and calibration unit tests'
	@echo 'make test-rq3     # RQ3 trace perturbation tests'
	@echo 'make compare      # compare synthetic and trace-driven distributions'
	@echo 'make audit        # verify generated load bands after make generate'
	@echo 'make smoke        # optional external ns-3 smoke test (skip 77 if unset)'
	@echo 'make clean-caches # remove Python __pycache__ directories'
	@echo 'make clean-output # remove generated traces and reports'

generate:
	$(PYTHON) generators/run_all.py

test:
	$(PYTHON) -m unittest tests.test_gen_workload -v

test-rq3:
	$(PYTHON) -m unittest tests.test_rq3_perturb -v

compare:
	$(PYTHON) generators/compare_tracks.py

audit:
	$(PYTHON) audit_load_band.py --json data/output/manifests/load_audit.json

smoke:
	$(PYTHON) tests/ns3_smoke.py

clean-caches:
	$(PYTHON) -c "import pathlib, shutil; [shutil.rmtree(p) for p in pathlib.Path('.').rglob('__pycache__') if p.is_dir()]"

clean-output:
	$(PYTHON) -c "import pathlib, shutil; root=pathlib.Path('data/output'); shutil.rmtree(root) if root.exists() else None; root.mkdir(parents=True)"
